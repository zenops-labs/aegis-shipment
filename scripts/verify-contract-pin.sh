#!/usr/bin/env bash
# Verify that the contract files this repository builds against are the files at
# the pinned commit of aegis-project, byte for byte.
#
# ADR-0003 rule 2: a consumer pins a tag or commit SHA, never a branch and never
# a relative path across repositories. The pin lives in contracts/PINNED_CONTRACT.
#
# Why a script and not a submodule or a path dependency:
#   - ADR-0003 rule 7 rejects submodules outright.
#   - `path = "../aegis-project"` does not resolve in CI, where the two
#     repositories are checked out side by side only if a workflow does it.
# So the contract is vendored, and this script is what makes the copy a *pin*
# rather than a second authoritative source: it recomputes the SHA-256 of every
# vendored file and of the same file in the canonical repository at the pinned
# commit, and fails if any byte differs.
#
# Two verification routes, so it works locally and in CI:
#   1. Repository present on disk (AEGIS_PROJECT_DIR, or ../aegis-project, or
#      AEGIS_PROJECT_URL with an already-populated clone). Reads the blob at the
#      pinned commit with `git cat-file`, which needs no checkout and no network.
#   2. Repository absent but reachable: clones it shallow and reads the pinned
#      commit. Needs network; used by CI, which must fetch its own copy.
# Both routes compare the same SHA-256 list, so neither is a weaker check.
#
# Exit status: 0 pin verified, 1 mismatch or unusable repository, 2 bad usage.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PIN_FILE="$REPO_ROOT/contracts/PINNED_CONTRACT"

if [[ ! -f "$PIN_FILE" ]]; then
  echo "FAIL: no pin file at contracts/PINNED_CONTRACT" >&2
  exit 2
fi

# The pin file is a `key=value` list so it parses without a YAML or TOML reader.
read_pin() {
  local key="$1"
  local value
  value="$(grep -E "^${key}=" "$PIN_FILE" | head -1 | cut -d= -f2-)"
  if [[ -z "$value" ]]; then
    echo "FAIL: contracts/PINNED_CONTRACT has no ${key}=" >&2
    exit 2
  fi
  printf '%s' "$value"
}

REPO_URL="$(read_pin repo_url)"
COMMIT="$(read_pin commit)"

if [[ ! "$COMMIT" =~ ^[0-9a-f]{40}$ ]]; then
  # A branch or tag name here is the exact failure ADR-0003 rule 2 forbids, and
  # it moves without a commit, so it is rejected rather than resolved.
  echo "FAIL: commit= is not a full 40-character SHA: '$COMMIT'" >&2
  echo "      A tag or branch is not an acceptable pin (ADR-0003 rule 2)." >&2
  exit 2
fi

# --- locate the canonical repository -------------------------------------
find_canonical() {
  if [[ -n "${AEGIS_PROJECT_DIR:-}" ]]; then
    if [[ -d "$AEGIS_PROJECT_DIR/.git" || -f "$AEGIS_PROJECT_DIR/.git" ]]; then
      printf '%s' "$AEGIS_PROJECT_DIR"
      return 0
    fi
    echo "AEGIS_PROJECT_DIR is set but is not a git repository: $AEGIS_PROJECT_DIR" >&2
    return 1
  fi
  for candidate in "$REPO_ROOT/../aegis-project" "$REPO_ROOT/../../aegis-project"; do
    if [[ -d "$candidate/.git" || -f "$candidate/.git" ]]; then
      printf '%s' "$(cd "$candidate" && pwd)"
      return 0
    fi
  done
  return 1
}

CANONICAL="$(find_canonical || true)"
CLEANUP_DIR=""
cleanup() {
  if [[ -n "$CLEANUP_DIR" && -d "$CLEANUP_DIR" ]]; then
    rm -rf "$CLEANUP_DIR"
  fi
}
trap cleanup EXIT

if [[ -z "$CANONICAL" ]]; then
  echo "No local aegis-project found; fetching $COMMIT from $REPO_URL" >&2
  CLEANUP_DIR="$(mktemp -d)"
  # Fetch the single pinned commit rather than a branch, so the check cannot be
  # satisfied by a newer commit that happens to be on main.
  git init --quiet "$CLEANUP_DIR/repo"
  if ! git -C "$CLEANUP_DIR/repo" fetch --quiet --depth 1 "$REPO_URL" "$COMMIT"; then
    echo "FAIL: could not fetch commit $COMMIT from $REPO_URL" >&2
    exit 1
  fi
  CANONICAL="$CLEANUP_DIR/repo"
fi

if ! git -C "$CANONICAL" cat-file -e "${COMMIT}^{commit}" 2>/dev/null; then
  echo "FAIL: commit $COMMIT is not present in $CANONICAL" >&2
  echo "      Fetch it there, or set AEGIS_PROJECT_DIR to a clone that has it." >&2
  exit 1
fi

# --- compare every pinned file -------------------------------------------
# The list is the `file=` lines of the pin file. Each entry is a path relative to
# the repository root in both repositories, so the comparison is like for like.
STATUS=0
CHECKED=0
mismatch_report=""

while IFS= read -r line; do
  [[ "$line" == file=* ]] || continue
  rel="${line#file=}"
  CHECKED=$((CHECKED + 1))

  # Vendored copy in this repository.
  if [[ ! -f "$REPO_ROOT/$rel" ]]; then
    mismatch_report+="  missing locally:   $rel"$'\n'
    STATUS=1
    continue
  fi
  local_sum="$(shasum -a 256 "$REPO_ROOT/$rel" | cut -d' ' -f1)"

  # Canonical copy at the pinned commit.
  #
  # `git cat-file -p` streams the raw blob to the pipe. It is deliberately not
  # captured in a $(...) variable: command substitution strips trailing
  # newlines, which changes the hash of every text file and made a correct copy
  # report as drift.
  if ! canonical_sum="$(git -C "$CANONICAL" cat-file -p "${COMMIT}:${rel}" 2>/dev/null | shasum -a 256 | cut -d' ' -f1)" || [[ -z "$canonical_sum" ]]; then
    mismatch_report+="  missing at pin:   $rel"$'\n'
    STATUS=1
    continue
  fi

  if [[ "$local_sum" != "$canonical_sum" ]]; then
    mismatch_report+="  drift:            $rel"$'\n'"                    local    $local_sum"$'\n'"                    pinned   $canonical_sum"$'\n'
    STATUS=1
  fi
done < "$PIN_FILE"

if [[ "$CHECKED" -eq 0 ]]; then
  echo "FAIL: contracts/PINNED_CONTRACT lists no file= entries" >&2
  exit 2
fi

if [[ "$STATUS" -ne 0 ]]; then
  echo "FAIL: the vendored contracts are not the pinned contract." >&2
  echo "Pinned: $COMMIT" >&2
  echo "Source: $CANONICAL" >&2
  printf '%s' "$mismatch_report" >&2
  echo >&2
  echo "Do not edit the vendored copy to resolve this. A contract change is a" >&2
  echo "change in aegis-project first (ADR-0003 rule 6: contract, producer," >&2
  echo "consumer, GitOps), then a bump of contracts/PINNED_CONTRACT here." >&2
  exit 1
fi

echo "OK: ${CHECKED} contract file(s) match commit ${COMMIT} of ${REPO_URL}"
