#!/bin/sh
# TAP. Reproduce a squash import without ancestry shared with the imported tip.
set -eu
check="$PWD/scripts/check_postgres_sync.sh"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
cd "$tmp"
git init -q -b master
git config user.name Fixture
git config user.email fixture@example.invalid
echo original > core
git add core
git commit -qm original
git branch fork
echo imported > core
git commit -qam imported
pin=$(git rev-parse HEAD)
echo next > core
git commit -qam next

git switch -q fork
git restore --source="$pin" -- core
mkdir .github
echo "$pin" > .github/postgres-base
git add .
git commit -qm squash
git branch clean
echo local > core
git commit -qam local
git branch conflict
git switch -q --detach master
echo other > another
git add another
git commit -qm unrelated
other=$(git rev-parse HEAD)
git switch -q fork
echo "$other" > .github/postgres-base
git commit -qam unreachable
git branch unreachable
echo bad > .github/postgres-base
git commit -qam invalid

echo '1..5'
if sh "$check" master clean >log 2>&1 && grep -q 'clean.*1 pending' log; then
    echo 'ok 1 - count from recorded import despite squashed history'
else
    cat log >&2
    echo 'not ok 1 - replayed an earlier import'
fi
if sh "$check" master conflict clean >log 2>&1 ||
   ! grep -q 'CONFLICT.*core' log || ! grep -q 'clean.*1 pending' log; then
    echo 'not ok 2 - report conflict and still inspect the next branch'
else
    echo 'ok 2 - conflict and both branches reported'
fi
if sh "$check" master unreachable >log 2>&1 || ! grep -q 'not an ancestor' log; then
    echo 'not ok 3 - reject divergent history'
else
    echo 'ok 3 - divergent history'
fi
if sh "$check" master fork >log 2>&1 || ! grep -q 'invalid' log; then
    echo 'not ok 4 - reject invalid pin'
else
    echo 'ok 4 - invalid pin'
fi
if sh "$check" "$pin" clean >log 2>&1 && grep -q '0 pending' log &&
   test -z "$(git status --porcelain --untracked-files=no)"; then
    echo 'ok 5 - current baseline and clean working tree'
else
    echo 'not ok 5 - current baseline and clean working tree'
fi
