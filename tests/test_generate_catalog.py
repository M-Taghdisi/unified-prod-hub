import unittest
from datetime import datetime, timezone, timedelta

from ops.generate_catalog import build_catalog


NOW = datetime(2026, 12, 17, 2, 10, 0, tzinfo=timezone.utc)
FINGERPRINT = "d4611bb22ed58ba366f3f2b25e1deb62a8c0f20c2ed3641882393a46802fd3c9"


def evidence(observed=None):
    return {
        "schema": "minitz.colab.live-readback/v1",
        "observed_at_utc": observed or "2026-12-17T02:06:13Z",
        "max_age_seconds": 3600,
        "source": "read-only CLI test fixture",
        "configured_account_routes": ["ROOT-01", "ROOT-02", "ROOT-05", "ROOT-20",
                                      "ROOT-21", "ROOT-22", "ROOT-23", "ROOT-30"],
        "assignment_rows_verified": None,
        "assignment_rows_status": "UNVERIFIED",
        "active_sessions": [{
            "profile_id": "ROOT-01",
            "endpoint_fingerprint_sha256": FINGERPRINT,
            "hardware_class": "CPU",
            "shape": "Standard",
            "variant": "DEFAULT",
            "status": "ACTIVE_VERIFIED",
        }],
    }


class CatalogEvidenceTests(unittest.TestCase):
    def test_fresh_live_session_is_counted_once(self):
        catalog = build_catalog(evidence(), NOW)
        self.assertEqual(catalog["runtime_evidence"]["status"], "FRESH_LIVE_READBACK")
        self.assertEqual(catalog["runtime_evidence"]["configured_account_routes"], 8)
        self.assertEqual(catalog["total_profiles"], 1)
        self.assertEqual(catalog["total_runtimes"], 1)
        runtime = catalog["colab_profiles"]["ROOT-01"][0]
        self.assertEqual((runtime["hardware_class"], runtime["shape"]), ("CPU", "Standard"))

    def test_expired_session_is_not_published_as_active(self):
        old = evidence((NOW - timedelta(hours=3)).strftime("%Y-%m-%dT%H:%M:%SZ"))
        catalog = build_catalog(old, NOW)
        self.assertEqual(catalog["runtime_evidence"]["status"], "EXPIRED_OR_UNVERIFIED")
        self.assertEqual(catalog["total_profiles"], 0)
        self.assertEqual(catalog["total_runtimes"], 0)

    def test_duplicate_assignment_rows_for_one_endpoint_do_not_inflate_runtime_count(self):
        item = evidence()
        item["active_sessions"].append(dict(item["active_sessions"][0]))
        catalog = build_catalog(item, NOW)
        self.assertEqual(catalog["total_runtimes"], 1)

    def test_unverified_assignment_rows_are_not_invented(self):
        catalog = build_catalog(evidence(), NOW)
        self.assertIsNone(catalog["runtime_evidence"]["assignment_rows_verified"])
        self.assertEqual(catalog["runtime_evidence"]["assignment_rows_status"], "UNVERIFIED")

    def test_generation_timestamp_is_deterministic_from_evidence(self):
        first = build_catalog(evidence(), NOW)
        later = build_catalog(evidence(), NOW + timedelta(hours=2))
        self.assertEqual(first["generated_utc"], later["generated_utc"])
        self.assertEqual(first["generated_utc"], first["runtime_evidence"]["observed_at_utc"])


if __name__ == "__main__":
    unittest.main()
