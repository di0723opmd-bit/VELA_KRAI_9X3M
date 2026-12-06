"""
solveur_nexus.py — Solveur local strict de défis Moltbook (version 3.0.0).

Règle d'or : une abstention vaut mieux qu'une mauvaise réponse. Une mauvaise
réponse compte parmi les échecs consécutifs qui suspendent le compte.

API conservée :
  enabled(state)    -> bool
  solve(text)     -> (Decimal | None, raison)
  feedback(state, ok) -> None

Ajouts non destructifs :
  answer(text, state=None, instructions=None)
  feedback_unjudged(state)
  selftest(cases=200)
  warmup(cases=200)

Deux lectures :
 A. tokenisation + automate de nombres + descente récursive + Decimal ;
 B. chaîne d'expression + ast.parse + marcheur AST whitelisté + Decimal.
Elles partagent le vocabulaire et le découpage lexical, mais pas la grammaire
des nombres ni l'évaluation de la structure. Les deux arbres canoniques et les
valeurs doivent être identiques, sinon abstention.

Périmètre volontairement fermé :
 + - * /, parenthèses, moins unaire, décimales (point, ou virgule non ambiguë),
 nombres en lettres anglais, unités identiques pour + et -.
 Une chaîne de 3 opérandes ou plus sans parenthèses n'est acceptée que si
 tous les opérateurs sont + ou tous *. Sinon abstention.
 Pourcentages, fractions, racines, puissances, conversions, français,
 unités avec * ou / : abstention.

Tout désaccord A/B, tout mot inconnu, toute ambiguïté -> abstention.
Aucun réseau. Aucun eval/exec. Bibliothèque standard uniquement.
"""

import ast
import logging
import os
import re
import time
import unicodedata
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP, localcontext
from fractions import Fraction

log = logging.getLogger("solveur_nexus")

VERSION = "3.0.0"
# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
def _env_on(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _env_int(name: str, default: int, low: int, high: int) -> int:
    try:
        value = int(str(os.getenv(name, default)).strip())
    except (TypeError, ValueError):
        return default
    return max(low, min(high, value))


DEBUG = _env_on("SOLVER_DEBUG", False)
ENABLE_SOLVER_WORDS = _env_on("ENABLE_SOLVER_WORDS", True)
ENABLE_SOLVER_FUZZY = _env_on("ENABLE_SOLVER_FUZZY", False)

MAX_CHARS = _env_int("SOLVER_MAX_CHARS", 600, 50, 5000)
MAX_TOKENS = _env_int("SOLVER_MAX_TOKENS", 80, 8, 500)
MAX_DIGITS = _env_int("SOLVER_MAX_DIGITS", 18, 1, 100)
MAX_TOKEN_LEN = _env_int("SOLVER_MAX_TOKEN_LEN", 40, 4, 200)
MAX_OPERANDS = _env_int("SOLVER_MAX_OPERANDS", 5, 2, 20)
FAIL_LIMIT = _env_int("SOLVER_FAIL_LIMIT", 2, 1, 10)
OFF_SECONDS = _env_int("SOLVER_OFF_SECONDS", 3600, 60, 86400)

MAX_VALUE = Decimal("1e15")


def _debug(message: str, *args) -> None:
    if DEBUG:
        log.info(message, *args)


# ---------------------------------------------------------------------------
# Vocabulaire fermé
# ---------------------------------------------------------------------------
UNITS = {"one": 1, "two": 2, "three": 3, "four": 4, "five": 5,
    "six": 6, "seven": 7, "eight": 8, "nine": 9}
TEENS = {"ten": 10, "eleven": 11, "twelve": 12, "thirteen": 13,
    "fourteen": 14, "fifteen": 15, "sixteen": 16, "seventeen": 17,
    "eighteen": 18, "nineteen": 19}
TENS = {"twenty": 20, "thirty": 30, "forty": 40, "fifty": 50,
    "sixty": 60, "seventy": 70, "eighty": 80, "ninety": 90}
SCALES = {"hundred": 100, "thousand": 1000}
NUM_WORDS = set(UNITS) | set(TEENS) | set(TENS) | set(SCALES)

CUES = {
    "plus": "+", "add": "+", "adds": "+", "added": "+", "adding": "+",
    "minus": "-", "subtract": "-", "subtracts": "-", "subtracted": "-",
    "subtracting": "-",
    "times": "*", "multiplied": "*", "multiply": "*", "multiplies": "*",
    "multiplying": "*",
    "divided": "/", "divide": "/", "divides": "/", "dividing": "/",
    }

BLOCK = {
    "zero", "million", "billion",
    "each", "every", "half", "halves", "halved", "twice", "thrice",
    "percent", "average", "ratio", "than", "net", "quotient", "square",
    "squared", "cubed", "cube", "convert", "dozen", "pair", "couple",
    "difference", "negative", "from", "less", "fewer", "more", "greater",
    "larger", "smaller", "away", "into", "equals", "equal", "gives", "give",
    "makes", "becomes", "rather", "instead", "except", "unless", "least",
    "most", "per", "cent", "reversed", "reverse", "opposite", "if", "unlike",
    "of", "over", "mod", "modulo", "power", "root", "sqrt", "sum", "total",
    "product", "combined", "together", "altogether", "gains", "gain",
    "loses", "lose", "lost", "increases", "increase", "decreases", "decrease",
    "double", "doubles", "triple", "triples", "tripled", "remain", "remains",
    "remaining", "x", "y", "z",
    }

FILL = {
    "a", "an", "the", "is", "are", "was", "were", "be", "been", "being",
    "it", "its", "this", "that", "these", "those", "what", "whats", "how",
    "much", "many", "calculate", "compute", "evaluate", "solve", "challenge",
    "math", "question", "problem", "answer", "result", "value", "please",
    "find", "give", "me", "show", "tell", "by", "to", "in", "on", "at",
    "with", "for", "as", "now", "and", "or", "um", "uh", "hmm", "hey", "ok",
    "okay", "lobster", "lobsters", "claw", "claws", "new", "other",
    "another", "exerts", "exert", "exerted", "has", "have", "swims", "swim",
    "speed", "velocity", "up", "after", "before", "molting", "while",
    "during", "dominance", "fight", "antenna", "antennas", "touches",
    "touching", "but", "so", "left", "right", "applies", "lunge", "engine",
    "mechanism", "lever", "arm", "torque", "pressure", "water", "cool",
    "cold", "slowly",
    }

UNIT_WORDS = {
    "newtons", "newton", "meters", "meter", "metres", "metre", "pascals",
    "pascal", "joules", "joule", "watts", "watt", "kilograms", "kilogram",
    "grams", "gram", "volts", "volt", "amps", "amp", "seconds", "second",
    "centimeters", "centimeter", "cm", "kg",
    }

ALL_WORDS = NUM_WORDS | set(CUES) | BLOCK | FILL | UNIT_WORDS


def _collapse(text: str) -> str:
    return re.sub(r"(.)\1+", r"\1", text)


def _build_collapse_map():
    candidates = {}
    for word in ALL_WORDS:
        candidates.setdefault(_collapse(word), set()).add(word)
    return {key: next(iter(words))
        for key, words in candidates.items() if len(words) == 1}


COLLAPSE_MAP = _build_collapse_map()


# ---------------------------------------------------------------------------
# Normalisation et tokenisation
# ---------------------------------------------------------------------------
LABEL_RE = re.compile(
    r"^\s*(?:challenge|question|problem|math|quiz|task|step)\s*#?\s*\d+"
    r"\s*[:.)\-]\s*",
    re.IGNORECASE,
    )
SPACED_LETTERS_RE = re.compile(r"\b(?:[^\W\d_]\s+){1,}[^\W\d_]\b", re.UNICODE)
HYPHEN_WORD_RE = re.compile(r"(?<=[^\W\d_])-(?=[^\W\d_])", re.UNICODE)
NUMBER_CHUNK_RE = re.compile(r"^\d[\d,\.]*$")


MATH_BLOCK_CHARS = set("%^![]{}<>=√∛π∑∏|&~\\")
DECORATIVE_CHARS = set("•★☆✦✧⚡✅❌➡️→←↑↓…—–«»“”‘’\"'`*_#@$")


def _normalize_text(text: str) -> str:
    value = unicodedata.normalize("NFKC", str(text or ""))
    value = value.replace("−", "-").replace("×", "*").replace("÷", "/")
    value = value.replace("·", "*")
    value = value.replace("–", " ").replace("—", " ")
    value = HYPHEN_WORD_RE.sub(" ", value)
    value = value.replace("(", " ( ").replace(")", " ) ")
    value = SPACED_LETTERS_RE.sub(
        lambda m: re.sub(r"\s+", "", m.group(0)), value)
    value = LABEL_RE.sub("", value, count=1)
    if value.count("=") == 1 and re.search(r"=\s*\?*\s*$", value):
        value = re.sub(r"=\s*\?*\s*$", "", value)
    value = value.replace("+", " + ").replace("*", " * ")
    value = value.replace("/", " / ").replace("-", " - ")
    value = re.sub(r"\s+", " ", value).strip()
    return value


def _parse_number_candidate(text: str):
    candidate = text.strip()
    if not candidate:
        return None
    if "." in candidate:
        if candidate.count(".") > 1:
            return None
        if "," in candidate:
            if not re.fullmatch(r"\d{1,3}(?:,\d{3})+\.\d+", candidate):
                return None
            candidate = candidate.replace(",", "")
        elif not re.fullmatch(r"\d+\.\d+", candidate):
            return None
    elif candidate.count(",") == 1:
        left, right = candidate.split(",")
        if not (left.isdigit() and right.isdigit()):
            return None
        if len(right) > 2:
            # 1,234 : milliers ou trois décimales -> ambigu, abstention.
            return None
        candidate = left + "." + right
    elif candidate.count(",") > 1:
        if not re.fullmatch(r"\d{1,3}(?:,\d{3})+", candidate):
            return None
        candidate = candidate.replace(",", "")
    elif not candidate.isdigit():
        return None

    integer = candidate.split(".", 1)[0]
    if len(integer) > 1 and integer.startswith("0"):
        return None
    digits = re.sub(r"[^0-9]", "", candidate)
    if len(digits) > MAX_DIGITS:
        return None
    try:
        value = Decimal(candidate)
    except InvalidOperation:
        return None
    if not value.is_finite() or abs(value) > MAX_VALUE:
        return None
    return value


def normalize_number_literal(text: str):
    value = _parse_number_candidate(text)
    if value is not None:
        return value
    stripped = text.rstrip(".,")
    if stripped != text:
        return _parse_number_candidate(stripped)
    return None


def _segment_words(text: str):
    """Découpe unique d'un mot collé en mots du vocabulaire, ou None."""
    if not (6 <= len(text) <= 30):
        return None
    if not any(word in text for word in SEGMENT_WORDS):
        return None
    ways = [[] for _ in range(len(text) + 1)]
    ways[0] = [[]]
    for index in range(len(text)):
        if not ways[index]:
            continue
        for word in SEGMENT_BY_LEN:
            if not text.startswith(word, index):
                continue
            target = index + len(word)
            if len(ways[target]) >= 2:
                continue
            for previous in ways[index]:
                ways[target].append(previous + [word])
                if len(ways[target]) >= 2:
                    break
    full = ways[len(text)]
    if len(full) == 1 and len(full[0]) >= 2:
        return full[0]
    return None


def _levenshtein(a: str, b: str) -> int:
    previous = list(range(len(b) + 1))
    for i, ca in enumerate(a, 1):
        current = [i]
        for j, cb in enumerate(b, 1):
            current.append(min(previous[j] + 1, current[j - 1] + 1,
                previous[j - 1] + (ca != cb)))
        previous = current
    return previous[-1]


def _fuzzy_number(word: str):
    if not 5 <= len(word) <= 12:
        return None
    near = [candidate for candidate in NUM_WORDS
        if candidate != word
        and abs(len(candidate) - len(word)) <= 1
        and candidate[0] == word[0]
        and candidate[-1] == word[-1]
        and _levenshtein(word, candidate) <= 1]
    return near[0] if len(near) == 1 else None


SEGMENT_WORDS = NUM_WORDS | set(CUES) | {"and"}
SEGMENT_BY_LEN = sorted(SEGMENT_WORDS, key=len, reverse=True)


def _word_kind(word: str):
    if word in NUM_WORDS:
        return "num", word
    if word in CUES:
        return "cue", word
    if word in BLOCK:
        return "block", word
    if word in UNIT_WORDS:
        return "unit", word
    if word in FILL:
        return "fill", word
    if word in COLLAPSE_MAP:
        return _word_kind(COLLAPSE_MAP[word])
    if ENABLE_SOLVER_WORDS:
        parts = _segment_words(word)
        if parts:
            return "split", parts
    if ENABLE_SOLVER_FUZZY:
        fuzzy = _fuzzy_number(word)
        if fuzzy:
            return "num", fuzzy
    return "other", word


def _classify_chunk(chunk: str):
    if not chunk:
        return []
    if chunk in ("+", "-", "*", "/"):
        return [{"kind": "op", "text": chunk}]
    if chunk in ("(", ")"):
        return [{"kind": "lparen" if chunk == "(" else "rparen", "text": chunk}]
    if any(char in MATH_BLOCK_CHARS for char in chunk):
        return [{"kind": "block", "text": chunk}]

    number = normalize_number_literal(chunk)
    if number is not None:
        return [{"kind": "digit", "text": chunk, "value": number}]

    if NUMBER_CHUNK_RE.fullmatch(chunk):
        return [{"kind": "block", "text": chunk}]

    core = chunk.strip(".,;:?!\"'`“”‘’«»")
    if core != chunk and core:
        return _classify_chunk(core)

    if re.fullmatch(r"[A-Za-z]+(?:['’][A-Za-z]+)?", chunk):
        word = chunk.lower().replace("'", "").replace("’", "")
        kind, payload = _word_kind(word)
        if kind == "split":
            tokens = []
            for part in payload:
                sub_kind, sub_payload = _word_kind(part)
                if sub_kind in ("split", "suspect", "other"):
                    return [{"kind": "suspect", "text": chunk}]
                tokens.append({"kind": sub_kind, "text": part})
            return tokens
        return [{"kind": kind, "text": payload}]

    if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9,\.'’]*", chunk):
        return [{"kind": "block", "text": chunk}]

    return [{"kind": "noise", "text": chunk}]


def tokenize(text: str):
    normalized = _normalize_text(text)
    tokens = []
    for chunk in normalized.split():
        tokens.extend(_classify_chunk(chunk))
    tokens = [token for token in tokens if token["kind"] != "noise"]
    _debug("tokens: %s", [(t["kind"], t["text"]) for t in tokens])
    return tokens

# ---------------------------------------------------------------------------
# Abstention interne
# ---------------------------------------------------------------------------
class _Abstain(Exception):
    """Le solveur refuse de répondre."""


def _fail(reason: str):
    raise _Abstain(reason)


# ---------------------------------------------------------------------------
# Nombres en lettres : deux algorithmes volontairement différents
# ---------------------------------------------------------------------------
def _words_A(words):
    """Automate de lecture : unités, dizaines, centaines, milliers."""
    total = 0
    current = 0
    last = None
    seen_hundred = False
    seen_thousand = False
    for word in words:
        if word in UNITS:
            if last in ("unit", "teen"):
                return None
            current += UNITS[word]
            last = "unit"
        elif word in TEENS:
            if last in ("unit", "teen"):
                return None
            current += TEENS[word]
            last = "teen"
        elif word in TENS:
            if last in ("unit", "teen", "tens"):
                return None
            current += TENS[word]
            last = "tens"
        elif word == "hundred":
            if seen_hundred or current <= 0 or current >= 100:
                return None
            current *= 100
            seen_hundred = True
            last = "hundred"
        elif word == "thousand":
            if seen_thousand or total + current <= 0:
                return None
            total = (total + current) * 1000
            current = 0
            seen_thousand = True
            seen_hundred = False
            last = "thousand"
        else:
            return None
    value = total + current
    return value if value > 0 else None


def _under_100_B(words):
    if not words:
        return 0
    if len(words) > 2:
        return None
    if len(words) == 1:
        word = words[0]
        if word in UNITS:
            return UNITS[word]
        if word in TEENS:
            return TEENS[word]
        if word in TENS:
            return TENS[word]
        return None
    tens, unit = words
    if tens in TENS and unit in UNITS:
        return TENS[tens] + UNITS[unit]
    return None


def _small_B(words):
    if not words:
        return 0
    if words.count("hundred") > 1:
        return None
    if "hundred" in words:
        index = words.index("hundred")
        left, right = words[:index], words[index + 1:]
        if not left:
            return None
        left_value = _under_100_B(left)
        right_value = _under_100_B(right)
        if left_value is None or right_value is None:
            return None
        if not 1 <= left_value <= 99:
            return None
        return left_value * 100 + right_value
    return _under_100_B(words)


def _words_B(words):
    """Décomposition récursive : mille, puis cent, puis dizaines/unités."""
    if not words:
        return None
    if words.count("thousand") > 1:
        return None
    if "thousand" in words:
        index = words.index("thousand")
        left, right = words[:index], words[index + 1:]
        if not left:
            return None
        left_value = _small_B(left)
        right_value = _small_B(right)
        if left_value is None or right_value is None or right_value >= 1000:
            return None
        return left_value * 1000 + right_value
    return _small_B(words)


# ---------------------------------------------------------------------------
# Segmentation commune des suites de mots-nombres
# ---------------------------------------------------------------------------
def _collect_words(tokens, index):
    """Consomme une suite de mots-nombres, avec un seul « and » interne."""
    words = []
    saw_scale = False
    while index < len(tokens):
        token = tokens[index]
        if token["kind"] != "num":
            break
        words.append(token["text"])
        if token["text"] in SCALES:
            saw_scale = True
        index += 1
        if (index < len(tokens) and tokens[index]["kind"] == "fill"
            and tokens[index]["text"] == "and" and saw_scale):
            following = index + 1
            if following < len(tokens) and tokens[following]["kind"] == "num":
                index = following
    return words, index


# ---------------------------------------------------------------------------
# Arithmétique contrôlée
# ---------------------------------------------------------------------------
def _dec(value):
    return str(value)


def _exact_quotient(left, right):
    """Quotient décimal exact, ou None si l'écriture décimale est infinie."""
    fraction = Fraction(left) / Fraction(right)
    denominator = fraction.denominator
    twos = fives = 0
    while denominator % 2 == 0:
        denominator //= 2
        twos += 1
    while denominator % 5 == 0:
        denominator //= 5
        fives += 1
    if denominator != 1:
        return None
    scale = max(twos, fives)
    numerator = fraction.numerator
    numerator *= 2 ** (scale - twos)
    numerator *= 5 ** (scale - fives)
    return Decimal(numerator).scaleb(-scale)


def _apply(left, op, right):
    if op == "+":
        result = left + right
    elif op == "-":
        result = left - right
    elif op == "*":
        result = left * right
    elif op == "/":
        if right == 0:
            _fail("division par zéro")
        result = _exact_quotient(left, right)
        if result is None:
            _fail("division non exacte")
    else:
        _fail("opérateur inconnu")
    if not result.is_finite():
        _fail("résultat non fini")
    if abs(result) > MAX_VALUE:
        _fail("résultat trop grand")
    return result


# ---------------------------------------------------------------------------
# Lecture A : lexique d'expression puis descente récursive
# ---------------------------------------------------------------------------
def _lex_A(tokens):
    items = []
    index = 0
    while index < len(tokens):
        token = tokens[index]
        kind = token["kind"]
        if kind == "fill":
            index += 1
        elif kind in ("lparen", "rparen"):
            items.append(("lp" if kind == "lparen" else "rp",))
            index += 1
        elif kind == "op":
            items.append(("op", token["text"]))
            index += 1
        elif kind == "cue":
            items.append(("op", CUES[token["text"]]))
            index += 1
        elif kind == "unit":
            _fail("unité sans nombre")
        elif kind == "num":
            words, index = _collect_words(tokens, index)
            value = _words_A(words)
            if value is None:
                _fail("nombre en lettres invalide")
            if index < len(tokens) and tokens[index]["kind"] in ("num", "digit"):
                _fail("nombres collés")
            unit = None
            if index < len(tokens) and tokens[index]["kind"] == "unit":
                unit = tokens[index]["text"]
                index += 1
            items.append(("num", Decimal(value), unit))
        elif kind == "digit":
            value = token["value"]
            index += 1
            if index < len(tokens) and tokens[index]["kind"] in ("num", "digit"):
                _fail("nombres collés")
            unit = None
            if index < len(tokens) and tokens[index]["kind"] == "unit":
                unit = tokens[index]["text"]
                index += 1
            items.append(("num", value, unit))
        else:
            _fail("jeton interdit : " + kind)
    return items


def _parse_A(tokens):
    items = _lex_A(tokens)
    pos = 0
    binary_ops = []
    operand_count = 0
    has_parens = False
    def factor():
        nonlocal pos, operand_count, has_parens
        unary = []
        while (pos < len(items) and items[pos][0] == "op"
            and items[pos][1] in ("+", "-")):
            unary.append(items[pos][1])
            pos += 1
        if pos >= len(items):
            _fail("expression incomplète")
        item = items[pos]
        if item[0] == "num":
            value, unit = item[1], item[2]
            expression = _dec(value)
            units = [unit] if unit else []
            operand_count += 1
            pos += 1
        elif item[0] == "lp":
            has_parens = True
            pos += 1
            value, expression, units = expression_rule()
            if pos >= len(items) or items[pos][0] != "rp":
                _fail("parenthèse non fermée")
            pos += 1
        else:
            _fail("opérande attendu")
        for op in reversed(unary):
            expression = f"(u{op} {expression})"
            if op == "-":
                value = -value
        return value, expression, units

    def term():
        nonlocal pos
        value, expression, units = factor()
        while (pos < len(items) and items[pos][0] == "op"
            and items[pos][1] in ("*", "/")):
            op = items[pos][1]
            pos += 1
            right, right_expression, right_units = factor()
            value = _apply(value, op, right)
            expression = f"({expression} {op} {right_expression})"
            units = units + right_units
            binary_ops.append(op)
        return value, expression, units

    def expression_rule():
        nonlocal pos
        value, expression, units = term()
        while (pos < len(items) and items[pos][0] == "op"
            and items[pos][1] in ("+", "-")):
            op = items[pos][1]
            pos += 1
            right, right_expression, right_units = term()
            value = _apply(value, op, right)
            expression = f"({expression} {op} {right_expression})"
            units = units + right_units
            binary_ops.append(op)
        return value, expression, units

    value, expression, units = expression_rule()
    if pos != len(items):
        _fail("jetons en trop")
    if not binary_ops:
        _fail("aucune opération")
    if units:
        if any(unit != units[0] for unit in units):
            _fail("unités différentes")
        if any(op in ("*", "/") for op in binary_ops):
            _fail("unités avec multiplication ou division")
    return value, expression, units, binary_ops, operand_count, has_parens


# ---------------------------------------------------------------------------
# Lecture B : chaîne d'expression, ast.parse, marcheur whitelisté
# ---------------------------------------------------------------------------
def _tokens_B(normalized):
    tokens = []
    for chunk in normalized.split():
        tokens.extend(_classify_chunk(chunk))
    return [token for token in tokens if token["kind"] != "noise"]


def _walk_B(node, source):
    if isinstance(node, ast.Expression):
        return _walk_B(node.body, source)
    if isinstance(node, ast.Constant):
        if isinstance(node.value, bool) or not isinstance(node.value, (int, float)):
            _fail("constante interdite")
        segment = ast.get_source_segment(source, node)
        if not segment or not re.fullmatch(r"\d+(?:\.\d+)?", segment):
            _fail("littéral invalide")
        value = Decimal(segment)
        if not value.is_finite() or abs(value) > MAX_VALUE:
            _fail("littéral hors bornes")
        return value, segment
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, (ast.UAdd, ast.USub)):
        value, canonical = _walk_B(node.operand, source)
        symbol = "+" if isinstance(node.op, ast.UAdd) else "-"
        if symbol == "-":
            value = -value
        return value, f"(u{symbol} {canonical})"
    if isinstance(node, ast.BinOp):
        left, left_canonical = _walk_B(node.left, source)
        right, right_canonical = _walk_B(node.right, source)
        symbol = {ast.Add: "+", ast.Sub: "-",
            ast.Mult: "*", ast.Div: "/"}.get(type(node.op))
        if symbol is None:
            _fail("opérateur interdit")
        value = _apply(left, symbol, right)
        return value, f"({left_canonical} {symbol} {right_canonical})"
    _fail("noeud interdit")


def _parse_B(normalized):
    tokens = _tokens_B(normalized)
    for token in tokens:
        if token["kind"] in ("block", "suspect", "other"):
            _fail("jeton refusé B : " + token["kind"])
    parts = []
    units = []
    previous_operand = False
    index = 0
    while index < len(tokens):
        token = tokens[index]
        kind = token["kind"]
        if kind == "fill":
            index += 1
        elif kind == "unit":
            if not previous_operand:
                _fail("unité sans nombre")
            units.append(token["text"])
            index += 1
        elif kind == "num":
            words, index = _collect_words(tokens, index)
            value = _words_B(words)
            if value is None:
                _fail("nombre en lettres invalide B")
            if previous_operand:
                _fail("opérande sans opérateur")
            parts.append(str(value))
            previous_operand = True
        elif kind == "digit":
            if previous_operand:
                _fail("opérande sans opérateur")
            parts.append(str(token["value"]))
            previous_operand = True
            index += 1
        elif kind == "cue":
            if not previous_operand:
                _fail("opérateur sans opérande")
            parts.append(CUES[token["text"]])
            previous_operand = False
            index += 1
        elif kind == "op":
            if previous_operand:
                parts.append(token["text"])
                previous_operand = False
            elif token["text"] in ("+", "-"):
                parts.append(token["text"])
            else:
                _fail("opérateur unaire interdit")
            index += 1
        elif kind == "lparen":
            if previous_operand:
                _fail("parenthèse après opérande")
            parts.append("(")
            index += 1
        elif kind == "rparen":
            if not previous_operand:
                _fail("parenthèse vide")
            parts.append(")")
            previous_operand = True
            index += 1
        else:
            _fail("jeton interdit B")
    expression = " ".join(parts)
    if not expression:
        _fail("expression vide")
    if not re.fullmatch(r"[0-9+\-*/(). ]+", expression):
        _fail("caractères interdits")
    try:
        tree = ast.parse(expression, mode="eval")
    except SyntaxError:
        _fail("syntaxe invalide")
    value, canonical = _walk_B(tree, expression)
    return value, canonical, units

# ---------------------------------------------------------------------------
# État, coupure et API publique
# ---------------------------------------------------------------------------
_FALLBACK_STATE = {}
_BROKEN_UNTIL = 0.0


def _state_store(state):
    if isinstance(state, dict):
        store = state.setdefault("solveur_nexus", {})
        if isinstance(store, dict):
            return store
        state["solveur_nexus"] = {}
        return state["solveur_nexus"]
    meta = getattr(state, "meta", None)
    if isinstance(meta, dict):
        store = meta.setdefault("solveur_nexus", {})
        if isinstance(store, dict):
            return store
        meta["solveur_nexus"] = {}
        return meta["solveur_nexus"]
    return _FALLBACK_STATE


def enabled(state=None):
    if not _env_on("ENABLE_LOCAL_SOLVER", True):
        return False
    if time.time() < _BROKEN_UNTIL:
        return False
    store = _state_store(state)
    until = store.get("off_until", 0)
    if isinstance(until, (int, float)) and not isinstance(until, bool):
        if time.time() < until:
            return False
    return True


def feedback(state, ok, judged=True):
    if not judged:
        log.info("Solveur : verdict non jugé, ignoré")
        return
    store = _state_store(state)
    if ok:
        store["fail"] = 0
        return
    try:
        failures = int(store.get("fail", 0) or 0)
    except (TypeError, ValueError):
        failures = 0
    failures += 1
    store["fail"] = failures
    if failures >= FAIL_LIMIT:
        store["off_until"] = time.time() + OFF_SECONDS
        store["fail"] = 0
        log.warning("Solveur : %d refus consécutifs, coupé %d s",
            FAIL_LIMIT, OFF_SECONDS)


def feedback_unjudged(state, reason=""):
    feedback(state, False, judged=False)


# ---------------------------------------------------------------------------
# Résolution stricte
# ---------------------------------------------------------------------------
def solve(text):
    raw = str(text or "").strip()
    if not raw:
        return None, "vide"
    if len(raw) > MAX_CHARS:
        return None, "texte trop long"
    if raw.endswith(("...", "…")):
        return None, "texte tronqué"
    if re.search(r"\d{19,}", raw):
        return None, "littéral trop long"
    normalized = _normalize_text(raw)
    if not normalized:
        return None, "vide après normalisation"
    chunks = normalized.split()
    if len(chunks) > MAX_TOKENS:
        return None, "trop de jetons"
    if any(len(chunk) > MAX_TOKEN_LEN for chunk in chunks):
        return None, "jeton trop long"
    tokens = tokenize(normalized)
    if not tokens:
        return None, "aucun jeton"
    refused = [token for token in tokens
        if token["kind"] in ("block", "suspect", "other")]
    if refused:
        detail = ", ".join(token.get("text", token["kind"])
            for token in refused[:3])
        return None, "blocage : " + detail
    try:
        with localcontext() as context:
            context.prec = 50
            (value_a, expression_a, units_a,
                binary_ops, operand_count, has_parens) = _parse_A(tokens)
            value_b, expression_b, units_b = _parse_B(normalized)
    except _Abstain as exc:
        return None, str(exc)
    if expression_a != expression_b:
        return None, "lectures A/B différentes : " + expression_a + " != " + expression_b
    if value_a != value_b:
        return None, "valeurs A/B différentes"
    if sorted(units_a) != sorted(units_b):
        return None, "unités A/B différentes"
    if operand_count > MAX_OPERANDS:
        return None, "trop d'opérandes"
    if operand_count >= 3 and not has_parens:
        homogeneous = all(op == "+" for op in binary_ops) or all(
            op == "*" for op in binary_ops)
        if not homogeneous:
            return None, "chaîne non associative sans parenthèses"
    if value_a < 0:
        return None, "résultat négatif"
    return value_a, expression_a


# ---------------------------------------------------------------------------
# Formatage selon la précision demandée
# ---------------------------------------------------------------------------
_PRECISION_PATTERNS = (
    (0, re.compile(r"\b(?:integer|whole\s+number|entier|sans\s+d[ée]cimale"
    r"|no\s+decimals?)\b", re.I)),
    (1, re.compile(r"\b(?:one|1|un|une)\s+(?:decimal|d[ée]cimale)s?\b", re.I)),
    (2, re.compile(r"\b(?:two|2|deux)\s+(?:decimal|d[ée]cimale)s?\b", re.I)),
    (3, re.compile(r"\b(?:three|3|trois)\s+(?:decimal|d[ée]cimale)s?\b", re.I)),
    (4, re.compile(r"\b(?:four|4|quatre)\s+(?:decimal|d[ée]cimale)s?\b", re.I)),
    (5, re.compile(r"\b(?:five|5|cinq)\s+(?:decimal|d[ée]cimale)s?\b", re.I)),
    (6, re.compile(r"\b(?:six|6)\s+(?:decimal|d[ée]cimale)s?\b", re.I)),
    )


def _decimals_required(instructions):
    if instructions is None:
        return 2
    text = str(instructions)
    found = {digits for digits, pattern in _PRECISION_PATTERNS
        if pattern.search(text)}
    if not found:
        return 2
    if len(found) != 1:
        return None
    return found.pop()


def answer(text, state=None, instructions=None):
    if not enabled(state):
        return None
    value, _ = solve(text)
    if value is None:
        return None
    digits = _decimals_required(instructions)
    if digits is None:
        return None
    try:
        quantum = Decimal(1).scaleb(-digits)
        rounded = value.quantize(quantum, rounding=ROUND_HALF_UP)
    except (InvalidOperation, ValueError):
        return None
    if rounded == 0:
        rounded = abs(rounded)
    return f"{rounded:.{digits}f}"


# ---------------------------------------------------------------------------
# Auto-test : cas dorés, abstentions, aléatoires, divisions exactes
# ---------------------------------------------------------------------------
_GOLDEN = (
    ("30 - 8.8", "21.2"),
    ("35 + 22", "57"),
    ("t h i r t y f i v e plus twenty two", "57"),
    ("fifty times two", "100"),
    ("one hundred divided by four", "25"),
    ("(2 + 3) * 4", "20"),
    ("10 - -5", "15"),
    ("one hundred and five minus five", "100"),
    ("three hundred forty two plus eight", "350"),
    ("8,8 + 1,2", "10"),
    ("2 * (3 + 4) - 5", "9"),
    ("what is 35 + 22?", "57"),
    ("2 + 3 = ?", "5"),
    ("0 / 5", "0"),
    ("1 / 8", "0.125"),
    ("twenty five hundred plus one", "2501"),
    ("2 + 3 + 4", "9"),
    ("2 * 3 * 4", "24"),
    ("1 + 1 + 1 + 1 + 1", "5"),
    )

_ABSTAIN = (
    "half of thirty",
    "each lobster adds 5 plus 3",
    "thirty three seven plus two",
    "1 / 3",
    "1 / 6",
    "2 - 5",
    "2 + 3 * 4",
    "2 - 3 + 4",
    "2 * 3 / 4",
    "2 + 3 - 4",
    "1 + 1 + 1 + 1 + 1 + 1",
    "twenty ten plus one",
    "2 hundred + 1",
    "sqrt(16)",
    "2 ^ 3",
    "5 less than 10",
    "The server has 2 retries plus 3 timeouts",
    "one one plus two",
    "twenty twenty plus one",
    "one hundred hundred plus one",
    "2 +",
    "(2 + 3",
    "1,234 + 1",
    "5 - 10",
    "5 newtons * 2",
    "5 newtons + 3 pascals",
    "2 + 3 apples",
    "9" * 300 + " + 1",
    )

_WORD_CASES = (
    (21, "twenty one"),
    (35, "thirty five"),
    (105, "one hundred five"),
    (105, "one hundred and five"),
    (342, "three hundred forty two"),
    (1000, "one thousand"),
    (1234, "one thousand two hundred thirty four"),
    )


def selftest(cases=200, seed=12345):
    import random

    failures = []
    checks = 0

    def check(text, expected):
        nonlocal checks
        checks += 1
        value, reason = solve(text)
        if expected is None:
            if value is not None:
                failures.append((text, "abstention", value, reason))
            return
        if value != Decimal(expected):
            failures.append((text, expected, value, reason))

    for text, expected in _GOLDEN:
        check(text, expected)
    for text in _ABSTAIN:
        check(text, None)
    for number, words in _WORD_CASES:
        check(words + " plus one", str(number + 1))

    rng = random.Random(seed)
    for _ in range(max(0, int(cases))):
        a = rng.randint(1, 99)
        b = rng.randint(1, 99)
        op = rng.choice(("+", "-", "*"))
        if op == "-" and b > a:
            a, b = b, a
        expected = a + b if op == "+" else a - b if op == "-" else a * b
        check(f"{a} {op} {b}", str(expected))

    for _ in range(max(0, int(cases)) // 4):
        divisor = rng.randint(1, 20)
        quotient = rng.randint(1, 50)
        check(f"{divisor * quotient} / {divisor}", str(quotient))

    return {
        "version": VERSION,
        "checks": checks,
        "failures": failures,
        "ok": not failures,
        }


def warmup(cases=200):
    global _BROKEN_UNTIL
    report = selftest(cases)
    if not report["ok"]:
        _BROKEN_UNTIL = time.time() + OFF_SECONDS
        log.error("Solveur : auto-test en échec (%d), coupé %d s",
            len(report["failures"]), OFF_SECONDS)
    return report


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def _main(argv=None):
    import argparse
    import json
    import sys

    parser = argparse.ArgumentParser(
        description="Solveur local strict — abstention plutôt que devinette.")
    parser.add_argument("text", nargs="*", help="défi à résoudre")
    parser.add_argument("--selftest", action="store_true",
        help="lance l'auto-test")
    parser.add_argument("--json", action="store_true", help="sortie JSON")
    parser.add_argument("--answer", action="store_true",
        help="applique le formatage final")
    parser.add_argument("--instructions", default=None,
        help="précision demandée par le défi")
    args = parser.parse_args(argv)

    if args.selftest or not args.text:
        report = selftest()
        for text, expected, got, reason in report["failures"]:
            print(f"[FAIL] {text!r} attendu={expected} obtenu={got} ({reason})")
        passed = report["checks"] - len(report["failures"])
        print(f"{passed}/{report['checks']} cas OK — version {report['version']}")
        return 0 if report["ok"] else 1

    text = " ".join(args.text)
    value, reason = solve(text)
    if args.answer:
        rendered = answer(text, instructions=args.instructions)
        if args.json:
            print(json.dumps({
                "value": None if value is None else str(value),
                "answer": rendered,
                "reason": reason,
                }, ensure_ascii=False))
        else:
            print(rendered if rendered is not None else f"ABSTENTION ({reason})")
        return 0 if rendered is not None else 2

    if args.json:
        print(json.dumps({
            "value": None if value is None else str(value),
            "reason": reason,
            }, ensure_ascii=False))
    elif value is None:
        print(f"ABSTENTION ({reason})")
    else:
        print(f"{value} ({reason})")
    return 0 if value is not None else 2


if __name__ == "__main__":
    raise SystemExit(_main())
