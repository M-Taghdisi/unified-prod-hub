#!/usr/bin/env python3
"""Build the Hub catalog without turning configuration or stale snapshots into active claims."""
from __future__ import annotations

import argparse
import hashlib
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
SITE = ROOT / "site"
EVIDENCE_PATH = SITE / "runtime-evidence.json"
CATALOG_PATH = SITE / "catalog.json"
OWNER = "M-Taghdisi"
REPO = "unified-prod-hub"


def parse_utc(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("runtime evidence timestamps must include a timezone")
    return parsed.astimezone(timezone.utc)


def build_catalog(evidence: dict[str, Any], now: datetime | None = None) -> dict[str, Any]:
    now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    if evidence.get("schema") != "minitz.colab.live-readback/v1":
        raise ValueError("unsupported runtime evidence schema")

    observed_at = parse_utc(str(evidence["observed_at_utc"]))
    max_age = int(evidence.get("max_age_seconds", 0))
    if max_age <= 0:
        raise ValueError("runtime evidence max_age_seconds must be positive")
    age_seconds = (now - observed_at).total_seconds()
    fresh = -300 <= age_seconds <= max_age

    routes = evidence.get("configured_account_routes")
    if not isinstance(routes, list) or any(not isinstance(x, str) for x in routes):
        raise ValueError("configured_account_routes must be a string array")
    routes = sorted(set(routes))

    endpoints: dict[str, dict[str, Any]] = {}
    if fresh:
        for item in evidence.get("active_sessions", []):
            if not isinstance(item, dict) or item.get("status") != "ACTIVE_VERIFIED":
                continue
            profile_id = item.get("profile_id")
            fingerprint = item.get("endpoint_fingerprint_sha256")
            if profile_id not in routes:
                raise ValueError("runtime profile is not in the configured route inventory")
            if not isinstance(fingerprint, str) or len(fingerprint) != 64:
                raise ValueError("runtime endpoint fingerprint must be SHA-256")
            try:
                int(fingerprint, 16)
            except ValueError as exc:
                raise ValueError("runtime endpoint fingerprint must be hexadecimal") from exc
            endpoints.setdefault(fingerprint, {
                "profile_id": profile_id,
                "endpoint_fingerprint_sha256": fingerprint,
                "runtime_id": "endpoint-" + fingerprint[:12],
                "hardware_class": str(item.get("hardware_class") or "UNKNOWN"),
                "shape": str(item.get("shape") or "UNKNOWN"),
                "variant": str(item.get("variant") or "UNKNOWN"),
                "status": "ACTIVE_VERIFIED",
                "verified_at_utc": observed_at.strftime("%Y-%m-%dT%H:%M:%SZ"),
            })

    profiles: dict[str, list[dict[str, Any]]] = {}
    for runtime in endpoints.values():
        profiles.setdefault(runtime["profile_id"], []).append(runtime)
    for records in profiles.values():
        records.sort(key=lambda x: x["runtime_id"])

    games = [
        {"slug": path.name, "title": path.name.replace("-", " ").title(),
         "url": f"./games/{path.name}/", "artifact_status": "PRESENT_IN_REPOSITORY"}
        for path in sorted((SITE / "games").iterdir()) if (path / "index.html").is_file()
    ] if (SITE / "games").is_dir() else []
    apps = [
        {"slug": path.name, "title": path.name.replace("-", " ").title(),
         "kind": "Static web app artifact", "url": f"./apps/{path.name}/",
         "artifact_status": "PRESENT_IN_REPOSITORY"}
        for path in sorted((SITE / "apps").iterdir()) if (path / "index.html").is_file()
    ] if (SITE / "apps").is_dir() else []

    notebooks = []
    notebooks_root = ROOT / "notebooks"
    if notebooks_root.is_dir():
        for path in sorted(notebooks_root.rglob("*.ipynb")):
            rel = path.relative_to(ROOT).as_posix()
            notebooks.append({
                "title": path.name,
                "path": rel,
                "colab_url": f"https://colab.research.google.com/github/{OWNER}/{REPO}/blob/main/{rel}",
                "artifact_status": "PRESENT_IN_REPOSITORY",
            })

    large_assets = []
    assets_dir = ROOT / "large_assets"
    if assets_dir.is_dir():
        for pointer in sorted(assets_dir.glob("*.pointer.json")):
            data = json.loads(pointer.read_text(encoding="utf-8"))
            large_assets.append({
                "path": data["relative_path"],
                "size_mb": round(data["size_bytes"] / (1024 * 1024), 1),
                "chunks": len(data["chunks"]),
                "release_url": f"https://github.com/{OWNER}/{REPO}/releases/tag/large-assets",
            })

    return {
        "generated_utc": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "owner": OWNER,
        "repo": REPO,
        "runtime_evidence": {
            "status": "FRESH_LIVE_READBACK" if fresh else "EXPIRED_OR_UNVERIFIED",
            "observed_at_utc": observed_at.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "max_age_seconds": max_age,
            "configured_account_routes": len(routes),
            "configured_route_ids": routes,
            "assignment_rows_verified": evidence.get("assignment_rows_verified"),
            "assignment_rows_status": evidence.get("assignment_rows_status", "UNVERIFIED"),
            "unique_runtime_endpoints_verified": len(endpoints),
            "source": evidence.get("source", "Unspecified"),
        },
        "colab_profiles": profiles,
        "total_profiles": len(profiles),
        "total_runtimes": len(endpoints),
        "games": games,
        "apps": apps,
        "notebooks": notebooks,
        "large_assets": large_assets,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true", help="compare generated catalog without writing")
    args = parser.parse_args()
    evidence = json.loads(EVIDENCE_PATH.read_text(encoding="utf-8"))
    catalog = build_catalog(evidence)

    if args.check:
        committed = json.loads(CATALOG_PATH.read_text(encoding="utf-8"))
        # generated_utc is intentionally time-varying; every evidence-derived field must match.
        catalog["generated_utc"] = committed.get("generated_utc")
        if catalog != committed:
            raise SystemExit("catalog mismatch: regenerate from the committed, time-bounded evidence")
        print("Catalog matches verified evidence and repository artifacts.")
        return 0

    CATALOG_PATH.write_text(json.dumps(catalog, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(json.dumps({
        "runtime_evidence_status": catalog["runtime_evidence"]["status"],
        "profiles": catalog["total_profiles"],
        "runtimes": catalog["total_runtimes"],
        "configured_routes": catalog["runtime_evidence"]["configured_account_routes"],
        "assignment_rows_verified": catalog["runtime_evidence"]["assignment_rows_verified"],
    }, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
