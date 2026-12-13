#!/bin/sh
# Compare each fork tree to a frozen upstream commit without changing refs,
# the index or the working tree. Git 2.40+ for merge-tree --merge-base.
set -eu
if [ "$#" -lt 2 ]; then
    echo "usage: $0 UPSTREAM FORK [FORK ...]" >&2
    exit 2
fi
tip=$(git rev-parse --verify --end-of-options "$1^{commit}")
shift
status=0
for ref do
    fork=$(git rev-parse --verify --end-of-options "$ref^{commit}")
    if ! pin=$(git show "$fork:.github/postgres-base") ||
       [ "${#pin}" -ne 40 ] || ! printf '%s\n' "$pin" | grep -Eq '^[0-9a-f]{40}$'; then
        echo "$ref invalid PostgreSQL baseline" >&2
        status=1
        continue
    fi
    if ! git merge-base --is-ancestor "$pin" "$tip"; then
        echo "$ref baseline $pin missing or not an ancestor of $tip" >&2
        status=1
        continue
    fi
    count=$(git rev-list --count "$pin..$tip")
    echo "$ref ($fork) $count pending PostgreSQL commits ($pin..$tip)"
    if [ "$count" -gt 0 ]; then
        git diff --stat "$pin" "$tip"
        git merge-tree --write-tree --merge-base="$pin" "$fork" "$tip" || status=1
    fi
done
exit "$status"
