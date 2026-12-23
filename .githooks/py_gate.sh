#!/usr/bin/env bash
# py_gate.sh - lightweight Python gate: py_compile (syntax) + ruff check (F,E9).
# Usage: py_gate.sh --staged        check staged .py blobs (git index)
#        py_gate.sh FILE.py ...     check files on disk
# Exit 0 = clean, 1 = syntax error / Ruff finding, 2 = ruff missing.
# Same Ruff selection as /workspace/ops/safe_patch.py (--isolated --select F,E9).
set -u
RUFF="$(command -v ruff || true)"
if [ -z "$RUFF" ] && [ -x "$HOME/.local/bin/ruff" ]; then RUFF="$HOME/.local/bin/ruff"; fi
if [ -z "$RUFF" ]; then echo "py_gate: ruff not found (pip install ruff)" >&2; exit 2; fi
TMP="$(mktemp -d)"; trap 'rm -rf "$TMP"' EXIT
rc=0; n=0
check() { # $1=display name, $2=path of content to check
  n=$((n+1))
  if ! python3 - "$1" "$2" "$TMP/$n.pyc" <<'PY'
import py_compile, sys
try:
    py_compile.compile(sys.argv[2], cfile=sys.argv[3], dfile=sys.argv[1], doraise=True)
except py_compile.PyCompileError as e:
    print(f"py_gate: SYNTAX ERROR in {sys.argv[1]}:\n{e.msg}", file=sys.stderr); sys.exit(1)
PY
  then rc=1; return; fi
  "$RUFF" check --isolated --select F,E9 --no-cache --quiet --output-format concise \
    --stdin-filename "$1" - < "$2" >&2 || { echo "py_gate: Ruff findings in $1" >&2; rc=1; }
}
if [ "$#" -gt 0 ] && [ "$1" = "--staged" ]; then
  while IFS= read -r f; do
    git show ":$f" > "$TMP/blob.py" || { rc=1; continue; }
    check "$f" "$TMP/blob.py"
  done < <(git diff --cached --name-only --diff-filter=ACMR -- '*.py')
else
  for f in "$@"; do
    case "$f" in *.py) if [ -f "$f" ]; then check "$f" "$f"; fi;; esac
  done
fi
if [ "$rc" -eq 0 ]; then echo "py_gate: OK ($n file(s))" >&2; fi
exit "$rc"
