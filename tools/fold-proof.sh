#!/usr/bin/env bash
# usage: tools/fold-proof.sh [COMMIT]: the database of COMMIT's files against the one of this commit's 13, both made by paperboat-server migrate.
set -euo pipefail
export PGPASSWORD=postgres
root=$PWD; out=/tmp/ci-output/fold; mkdir -p "$out"
from=${1:-98f6d58}; git cat-file -e "$from^{commit}" 2>/dev/null || git fetch -q origin "$from"
old=$(mktemp -d); git archive "$from" -- . ':!console' ':!marketing' ':!admin' | tar x -C "$old"
echo "old files: $(ls "$old"/server/internal/db/migrations/*.sql | wc -l), new files: $(ls server/internal/db/migrations/*.sql | wc -l)"
make_db() { # NAME SOURCE
  psql -h localhost -U postgres -qc "create database $1"
  (cd "$2/server" && PAPERBOAT_DATABASE_DSN="postgres://postgres:postgres@localhost:5432/$1?sslmode=disable" go run ./ee/cmd/paperboat-server migrate)
  psql -h localhost -U postgres -d "$1" -Atc "select '$1 version '||max(version_id)||', tables '||(select count(*) from pg_tables where schemaname='paperboat') from paperboat.goose_db_version"
  dump "$1"
}
dump() {
  docker exec skewpg pg_dump -U postgres --schema-only "$1" | grep -vE '^\\(un)?restrict ' >"$out/$1.schema.sql"
  docker exec skewpg pg_dump -U postgres --data-only --inserts -T paperboat.goose_db_version "$1" | grep -vE '^\\(un)?restrict ' >"$out/$1.rows.sql"
}
make_db fold17 "$old" & a=$!; make_db fold13 "$root" & b=$!; wait $a; wait $b
# control: the old tree without the files after 00013 must differ, or the comparison sees nothing
find "$old/server/internal/db/migrations" -name '*.sql' | awk -F/ '{ if (substr($NF,1,5) > "00013") print }' | xargs rm; make_db control "$old"
wc -l "$out"/*.sql; grep -c '^INSERT' "$out"/*.rows.sql || true
if cmp -s "$out/fold17.schema.sql" "$out/control.schema.sql"; then echo "control: no difference seen"; exit 1; fi
echo "control differs in $(diff "$out/fold17.schema.sql" "$out/control.schema.sql" | grep -c '^[<>]') lines"
rc=0
diff -u "$out/fold17.schema.sql" "$out/fold13.schema.sql" && echo "FOLD: schema identical, unsorted" || rc=1
diff -u "$out/fold17.rows.sql" "$out/fold13.rows.sql" && echo "FOLD: seed rows identical" || rc=1
grep '^INSERT' "$out/fold13.rows.sql" | cut -c1-160 || true
exit $rc
