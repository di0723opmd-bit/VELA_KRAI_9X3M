"""Conservative provenance and freshness checks for external evidence."""

import math
from datetime import datetime, timedelta, timezone
from urllib.parse import urlsplit


MAX_FUTURE_SKEW = timedelta(minutes=5)
DEFAULT_TTL_HOURS = 72
MAX_TTL_HOURS = 24 * 30


def _timestamp(value):
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        try:
            return datetime.fromtimestamp(value, timezone.utc)
        except (OverflowError, OSError, ValueError):
            return None
    raw = str(value or "").strip()
    if not raw:
        return None
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _safe_source_url(value):
    raw = str(value or "").strip()
    if not raw or len(raw) > 500 or any(ord(char) < 32 for char in raw):
        return None
    try:
        parsed = urlsplit(raw)
        if parsed.scheme.lower() != "https" or not parsed.hostname:
            return None
        if parsed.username is not None or parsed.password is not None:
            return None
        if parsed.port not in (None, 443):
            return None
    except ValueError:
        return None
    return parsed.hostname.lower().removeprefix("www.")


def validate_evidence(fact, now=None):
    """Return a normalized evidence record or a short rejection reason."""
    if not isinstance(fact, dict):
        return None, "invalid_record"
    text = str(fact.get("text") or "").strip()
    if len(text) < 40:
        return None, "insufficient_text"
    source = str(fact.get("source") or "").strip()[:80]
    if not source:
        return None, "missing_source"
    domain = _safe_source_url(fact.get("url"))
    if not domain:
        return None, "invalid_source_url"
    retrieved = _timestamp(fact.get("fetched_at") or fact.get("retrieved_at"))
    if retrieved is None:
        return None, "missing_retrieval_time"
    current = now or datetime.now(timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=timezone.utc)
    current = current.astimezone(timezone.utc)
    if retrieved > current + MAX_FUTURE_SKEW:
        return None, "future_retrieval_time"
    raw_ttl = fact.get("ttl_hours", DEFAULT_TTL_HOURS)
    try:
        ttl = float(raw_ttl)
    except (TypeError, ValueError):
        ttl = DEFAULT_TTL_HOURS
    if not math.isfinite(ttl) or ttl <= 0:
        ttl = DEFAULT_TTL_HOURS
    ttl = min(ttl, MAX_TTL_HOURS)
    if current - retrieved > timedelta(hours=ttl):
        return None, "stale"

    normalized = dict(fact)
    normalized["source"] = source
    normalized["url"] = str(fact["url"]).strip()
    normalized["text"] = text
    normalized["retrieved_at"] = retrieved.isoformat()
    normalized["source_domain"] = domain
    normalized["ttl_hours"] = ttl
    published = _timestamp(fact.get("published_at"))
    if published is not None and published <= current + timedelta(days=1):
        normalized["published_at"] = published.isoformat()
    else:
        normalized["published_at"] = None
    return normalized, None


def filter_evidence(facts, now=None):
    """Keep only records with a source URL and fresh, parseable retrieval time."""
    accepted = []
    rejected = {}
    for fact in facts or []:
        normalized, reason = validate_evidence(fact, now=now)
        if normalized is not None:
            accepted.append(normalized)
        else:
            rejected[reason] = rejected.get(reason, 0) + 1
    return accepted, rejected


def evidence_metadata(fact):
    """Human-readable source dates for a model prompt; unknown dates stay explicitly unknown."""
    domain = str(fact.get("source_domain") or _safe_source_url(fact.get("url")) or "source inconnue")
    published = _timestamp(fact.get("published_at"))
    retrieved = _timestamp(fact.get("retrieved_at") or fact.get("fetched_at"))
    published_label = published.date().isoformat() if published else "inconnue"
    retrieved_label = retrieved.date().isoformat() if retrieved else "inconnue"
    return f"source : {domain} ; publié : {published_label} ; consulté : {retrieved_label} UTC"
