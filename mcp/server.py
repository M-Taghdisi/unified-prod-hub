#!/usr/bin/env python3
"""Unified Hub MCP Server — Exposes Dual-GH, Colab Unification, Website Publisher & Large Asset Tools."""
import json, os, subprocess, sys

STATE_DIR = "/root/.unify-prod"
CATALOG_PATH = "/root/.unify-prod/hub/site/catalog.json"
INV_PATH = "/root/.unify-prod/INVENTORY.json"

def _run(cmd):
    p = subprocess.run(cmd, capture_output=True, text=True)
    return {"exit_code": p.returncode, "stdout": p.stdout[-4000:], "stderr": p.stderr[-2000:]}

from mcp.server.fastmcp import FastMCP
mcp = FastMCP("Unified-Colab-GitHub-Hub")

@mcp.tool()
def what_we_have() -> str:
    """Return full inventory across Personal + Enterprise GitHub accounts, published games/apps, and notebooks."""
    _run(["/usr/local/bin/unify", "scan"])
    inv = json.load(open(INV_PATH)) if os.path.exists(INV_PATH) else {}
    cat = json.load(open(CATALOG_PATH)) if os.path.exists(CATALOG_PATH) else {}
    return json.dumps({"inventory": inv, "published_catalog": cat}, indent=2)

@mcp.tool()
def unify_sync() -> str:
    """Collect local Colab/root files, chunk >45MB files to Releases, merge all branches, and deploy live website."""
    return json.dumps(_run(["/usr/local/bin/unify", "go"]), indent=2)

@mcp.tool()
def publish_item(kind: str, slug: str, source_dir: str) -> str:
    """Publish a folder as a live 'game' or 'app' onto the GitHub Pages portal."""
    return json.dumps(_run(["/usr/local/bin/unify", "publish", kind, slug, source_dir]), indent=2)

@mcp.tool()
def pull_large_assets() -> str:
    """Download and reassemble all multi-GB chunked checkpoints and datasets from GitHub Releases."""
    return json.dumps(_run(["/usr/local/bin/unify", "pull-large"]), indent=2)

@mcp.tool()
def gh_cross_account(account: str, gh_args: list[str]) -> str:
    """Run a gh CLI command against 'personal' or 'enterprise' account."""
    target = "gh-p" if account.lower().startswith("p") else "gh-e"
    return json.dumps(_run(["/usr/local/bin/unify", target, *gh_args]), indent=2)

if __name__ == "__main__":
    if "--sse" in sys.argv:
        mcp.settings.host = "0.0.0.0"
        mcp.settings.port = int(os.environ.get("MCP_PORT", "8765"))
        mcp.run(transport="sse")
    else:
        mcp.run(transport="stdio")
