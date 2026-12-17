#!/usr/bin/env bash
# Merge runtime branches by ordinary three-way merge only. Conflicts are recorded and aborted.
set -euo pipefail

evidence_dir="${MERGE_EVIDENCE_DIR:-${TMPDIR:-/tmp}/minitz-merge-evidence}"
mkdir -p "$evidence_dir"

git fetch origin --prune
git fetch origin '+refs/heads/runtime/*:refs/remotes/origin/runtime/*'
mapfile -t runtime_refs < <(git for-each-ref --format='%(refname)' refs/remotes/origin/runtime/ | sort -u)

if (( ${#runtime_refs[@]} == 0 )); then
  echo "No runtime/* branches are currently published."
fi

for runtime_ref in "${runtime_refs[@]}"; do
  ahead="$(git rev-list --count "main..${runtime_ref}")"
  if (( ahead == 0 )); then
    continue
  fi

  echo "Attempting normal three-way merge: ${runtime_ref} (${ahead} commits ahead)"
  if git merge --no-ff --no-edit "${runtime_ref}"; then
    continue
  fi

  safe_name="$(printf '%s' "${runtime_ref#refs/remotes/origin/}" | tr '/:' '__' | tr -cd 'A-Za-z0-9_.-')"
  evidence_file="$evidence_dir/${safe_name:-runtime-branch}.txt"
  {
    printf 'runtime_ref=%s\n' "$runtime_ref"
    printf 'main_commit=%s\n' "$(git rev-parse main)"
    printf 'runtime_commit=%s\n' "$(git rev-parse "$runtime_ref")"
    printf 'merge_base=%s\n' "$(git merge-base main "$runtime_ref")"
    printf '\n[conflicted paths]\n'
    git diff --name-only --diff-filter=U
    printf '\n[index stages: path + blob ids only]\n'
    git ls-files -u
    printf '\n[status]\n'
    git status --short
  } > "$evidence_file"

  if ! git merge --abort; then
    echo "::error::Merge abort failed; runner workspace retained for investigation."
    exit 2
  fi
  echo "::error::Conflict in ${runtime_ref}; merge aborted without choosing either side."
  exit 1
done
