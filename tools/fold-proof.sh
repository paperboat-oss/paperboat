#!/usr/bin/env bash
# The database of the 17 files (98f6d58) against the one of the 13 files (this commit's parent), both made by paperboat-server migrate.
set -euo pipefail
export PGPASSWORD=postgres
root=$PWD; out=/tmp/ci-output/fold; mkdir -p "$out"
old=$(mktemp -d); git archive 98f6d58 -- . ':!console' ':!marketing' ':!admin' | tar x -C "$old"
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
make_db fold17 "$old"; make_db fold13 "$root"
# control: the old tree without 14-17 must differ, or the comparison sees nothing
rm "$old"/server/internal/db/migrations/0001[4-7]_*; make_db control "$old"
wc -l "$out"/*.sql; grep -c '^INSERT' "$out"/*.rows.sql || true
if cmp -s "$out/fold17.schema.sql" "$out/control.schema.sql"; then echo "control: no difference seen"; exit 1; fi
echo "control differs in $(diff "$out/fold17.schema.sql" "$out/control.schema.sql" | grep -c '^[<>]') lines"
rc=0
diff -u "$out/fold17.schema.sql" "$out/fold13.schema.sql" && echo "FOLD: schema identical, unsorted" || rc=1
diff -u "$out/fold17.rows.sql" "$out/fold13.rows.sql" && echo "FOLD: seed rows identical" || rc=1
grep '^INSERT' "$out/fold13.rows.sql" | cut -c1-160 || true
exit $rc
