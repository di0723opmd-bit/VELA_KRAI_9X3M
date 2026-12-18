import os
import unittest
from datetime import datetime, timezone
from unittest.mock import patch

os.environ.setdefault("SUPABASE_URL", "https://example.supabase.co")
os.environ.setdefault("SUPABASE_SERVICE_KEY", "placeholder")

import dakarmind_grounding as grounding
import nexus


class GroundingTests(unittest.TestCase):
    def test_rejects_stale_cached_fact_and_uses_fresh_search_result(self):
        stale = {
            "source": "tavily",
            "url": "https://example.org/old",
            "text": "A sufficiently detailed but expired external source excerpt.",
            "fetched_at": "2000-01-01T00:00:00Z",
            "ttl_hours": 72,
            "similarity": 0.95,
        }
        fresh = {
            "source": "tavily",
            "url": "https://example.net/current",
            "text": "A fresh and sufficiently detailed external source excerpt.",
            "published_at": None,
        }
        with patch.object(nexus, "ENABLE_WEB_SEARCH", True), \
                patch.object(nexus, "recall_facts", return_value=[stale]), \
                patch.object(nexus, "web_search_live", return_value=[fresh]), \
                patch.object(nexus, "inject_fact"):
            result = nexus.get_facts_for_topic("A topic with enough detail to search", k=1)

        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]["source_domain"], "example.net")

    def test_rejects_non_https_and_accepts_fresh_https_source(self):
        now = datetime.now(timezone.utc)
        accepted, rejected = grounding.filter_evidence([
            {
                "source": "web",
                "url": "https://example.org/report",
                "text": "A sufficiently detailed external source excerpt that can be used as evidence.",
                "fetched_at": now.isoformat(),
            },
            {
                "source": "web",
                "url": "http://insecure.example/report",
                "text": "A sufficiently detailed external source excerpt that should be rejected.",
                "fetched_at": now.isoformat(),
            },
        ], now=now)

        self.assertEqual(len(accepted), 1)
        self.assertEqual(accepted[0]["source_domain"], "example.org")
        self.assertEqual(rejected, {"invalid_source_url": 1})


if __name__ == "__main__":
    unittest.main()
