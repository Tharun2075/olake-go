---
name: mysql-partial-json-updates
kind: limitation
affects: ">1.3.2"
fixed_in: ""
description: Load when a MySQL CDC sync fails with "has a partial JSON update, which cannot be replicated" or mysql.partial_json_unsupported.
---

With `binlog_row_value_options=PARTIAL_JSON`, MySQL writes only the changed part of a JSON column to the binlog. OLake cannot rebuild the full document from that, so it stops before saving a new position. Versions up to 1.3.2 skipped these updates without an error.

How to confirm: `SELECT @@GLOBAL.binlog_row_value_options` returns `PARTIAL_JSON`. A session can also set it for itself.

Fix: set `binlog_row_value_options` to empty on the source, then run `clear-destination` and sync again without `--state`. This reloads every selected table. Updates already in the binlog stay partial, so changing the option alone does not unblock the sync. Neither does `clear-destination` with the saved state: it keeps the global binlog position, so the next sync stops at the same update.

Issue: https://github.com/datazip-inc/olake-go/issues/1659
