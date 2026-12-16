"""Generate the one-cell portable Colab notebook from the tested canonical runner."""
import argparse
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parent
SRC = ROOT / "minitz_colab_runtime.py"
OUT = ROOT / "MINITZ_COLAB_PORTABLE.ipynb"
INTRO = """# MiniTZ OS — account-neutral Colab worker

This notebook has **one executable Python cell**. Copy it into any Colab notebook, in any authorized Google account, and run. It starts with local read-only device qualification and bounded fixtures. Nothing is installed, downloaded, trained, or billed by this notebook.

**GPU:** Runtime → Change runtime type → GPU (if offered). **TPU:** select TPU (if offered), with a working JAX TPU backend. Availability is always detected at runtime; there is no fabricated allocation.

**Cross-account coordination (optional):** Put your own account-scoped values in Colab Secrets and permit notebook access: \`MINITZ_COLAB_ROOT_ID\`, \`MINITZ_COLAB_SLOT_ID\`, \`MINITZ_COLAB_AGENT_ID\`, \`MINITZ_SYNC_TOKEN\`, \`MINITZ_COLAB_SYNC=1\`. The journal URL defaults to the existing MiniTZ Supabase sync endpoint. The agent ID must match the authenticated identity endpoint. No secret is printed.

**Resumability:** For persistence across Colab runtime resets, mount your authorized Drive first and set \`MINITZ_COLAB_LEDGER_DIR\` to a writable folder on that mount. With no mount and no journal, the local ledger is ephemeral. Each account has an independent root and per-slot checkpoint. Use \`MINITZ_COLAB_FEED_DIR\` for bounded JSON jobs after preparing feeders.

The first six tasks can complete independently when hardware is available. Model comparison (G30) and cross-worker convergence (G49) intentionally remain waiting until genuine evidence arrives.

Canonical source: \`ops/colab/minitz_colab_runtime.py\`; task contract: \`ops/colab/GEMINI_COLAB_TASKS.md\`.
"""
def build():
    source = SRC.read_text(encoding="utf-8")
    return {"cells": [
        {"cell_type": "markdown", "metadata": {}, "source": INTRO.splitlines(keepends=True)},
        {"cell_type": "code", "execution_count": None, "metadata": {},
         "outputs": [], "source": source.splitlines(keepends=True)}],
        "metadata": {"kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"},
                     "language_info": {"name": "python"}},
        "nbformat": 4, "nbformat_minor": 5}
def main():
    ap=argparse.ArgumentParser()
    ap.add_argument("--check",action="store_true")
    args=ap.parse_args()
    output=json.dumps(build(),ensure_ascii=False,indent=1)+"\n"
    if args.check:
        if not OUT.exists() or OUT.read_text(encoding="utf-8")!=output:
            print("Notebook source differs from canonical runner",file=sys.stderr)
            return 1
        print("Notebook source parity: PASS")
        return 0
    OUT.write_text(output,encoding="utf-8")
    print("Notebook generated:",OUT)
    return 0
if __name__=="__main__":
    raise SystemExit(main())
