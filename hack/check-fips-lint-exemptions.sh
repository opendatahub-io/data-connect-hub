#!/usr/bin/env bash

# A source-level #[allow] beats the -D flags `make check-fips-lint` passes to
# clippy, so overrides are confined to the files listed in the exemptions file.

set -euo pipefail
export LC_ALL=C

readonly ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
readonly EXEMPTIONS="${1:-$ROOT_DIR/.github/fips/lint-exemptions}"
readonly PATTERN='clippy::(all|style|disallowed_methods|disallowed_types)([^a-z_]|$)'

if [[ ! -f "$EXEMPTIONS" ]]; then
  echo "exemptions file not found: $EXEMPTIONS" >&2
  exit 1
fi

cd "$ROOT_DIR"

allowed="$(grep -Ev '^[[:space:]]*(#|$)' "$EXEMPTIONS" | sort -u)"

set +e
found="$(git grep --untracked -lE "$PATTERN" -- '*.rs')"
status=$?
set -e
if [[ "$status" -gt 1 ]]; then
  echo "git grep failed with status $status" >&2
  exit 1
fi
found="$(sort -u <<<"$found")"

unlisted="$(comm -13 <(printf '%s\n' "$allowed") <(printf '%s\n' "$found") | sed '/^$/d')"
stale="$(comm -23 <(printf '%s\n' "$allowed") <(printf '%s\n' "$found") | sed '/^$/d')"

failed=0
if [[ -n "$unlisted" ]]; then
  echo "FIPS lint override outside the exemptions list ($EXEMPTIONS):" >&2
  while IFS= read -r file; do
    git grep --untracked -nE "$PATTERN" -- "$file" >&2
  done <<<"$unlisted"
  failed=1
fi
if [[ -n "$stale" ]]; then
  echo "stale entries in $EXEMPTIONS (no FIPS lint override left):" >&2
  sed 's/^/  /' <<<"$stale" >&2
  failed=1
fi

if [[ "$failed" -ne 0 ]]; then
  exit 1
fi

echo "FIPS lint overrides confined to $(wc -l <<<"$allowed" | tr -d ' ') exempted files"
