#!/bin/sh
# Run from the workspace root.
set -eu
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
export SYSTOLE_OPEN_FIXTURE="$dir/fixture.db"
sqlite3 "$SYSTOLE_OPEN_FIXTURE" '
PRAGMA auto_vacuum=NONE;
CREATE TABLE t(id INTEGER PRIMARY KEY, x BLOB NOT NULL);
WITH RECURSIVE cnt(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM cnt WHERE i<100000)
INSERT INTO t SELECT i,zeroblob(1000) FROM cnt;
'
wc -c "$SYSTOLE_OPEN_FIXTURE"
uptime
blood test apps/systole/storage_tests.blood --show-output
