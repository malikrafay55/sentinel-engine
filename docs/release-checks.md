# Release checks

## On every pull request (CI)

CI runs these on a clean runner with synthetic data only:

- `pytest -q`;
- the migration check from 001 (`--check-migrations`);
- `node --check` and `node --test tests/js/*.test.js`;
- `scripts/browser_smoke.py clean`: a fresh database built from every migration;
- `scripts/browser_smoke.py upgrade`: a database built at the previous schema,
  filled with synthetic positions, proposals, ledger and audit rows, then
  upgraded. It fails if any of those rows change or disappear;
- `scripts/private_access_rehearsal.py`: the private HTTPS path on a
  disposable instance.

Both smoke runs load the desk in headless Chromium at 1440 and 390 pixels. Each
checks that:

- the snapshot loads and the stream is live;
- the mode reads Manual;
- saving Paused writes to the database;
- the mode still reads Paused after a reload;
- there are no console errors.

A pull request that adds a migration must keep the upgrade smoke passing. If the
new migration changes a table that `populate_previous_schema()` writes, update
those inserts in the same pull request so the rehearsal stays populated.

## During an authorised rollout

Deployment needs separate authorisation from the owner. `scripts/deploy.sh`
refuses to restart anything until each of these passes, in order:

1. The checkout is on `main` and clean, and pulls with fast-forward only.
2. `pip check` and the full test suite pass.
3. Migrations rehearse on a read-only copy of the live database.
4. A verified online backup is taken.
5. That backup is unpacked into a temporary file and the migrations rehearse on
   it (the restore rehearsal).

After the restart it prints the evidence to keep, in your private notes rather
than this repository:

| Evidence | Where it comes from |
| --- | --- |
| Installed revision | the `commit:` line |
| Schema | the `schema:` line, from a read-only migration check |
| Web health | the `web health:` line, `/api/health` JSON |
| Engine health | the `sentinel-engine.service: active pid N` line |
| Local dashboard response | the `dashboard: HTTP 200` line |
| Execution mode before and after | the two `execution_mode` lines (the script stops if they differ) |
| Rollback point | the `rollback point:` line: the previous commit and the backup archive |

### Rolling back

1. Stop both services.
2. Check out the previous commit printed on the `rollback point:` line, with
   `git checkout --detach <commit>`.
3. If the rollout included a migration, restore the backup archive from the same
   line over the live database. A newer schema cannot be read by older code.
4. Start both services and confirm health as above.

Never restore over the live database while the engine is running.
