# Disposable PostgreSQL verification

Run from the reviewed checkout with the project virtual environment active. Use a trusted local Python installation, project dependencies, a private writable temporary directory and the Docker CLI with a local Linux engine. The supported endpoints are the default Windows named pipe and Linux Unix socket. Allow room for a 1 GiB tmpfs and a Docker-assigned IPv4 loopback port.

## Owner-authorized run

Have the approved Linux `postgres:16-alpine` image preloaded. Set `RESOLVEIQ_TEST_POSTGRES_IMAGE_ID` to its independently approved **local image ID** (`sha256:` plus 64 lowercase hex digits). A tag or registry manifest digest alone is insufficient. The verifier checks the local tag against the pin and creates by ID with pulling disabled.

Use a clean shell without database, PostgreSQL, Docker context or host overrides. The verifier rejects `DATABASE_URL*`, `PG*`, `POSTGRES_*`, `DOCKER_*`, `RESOLVEIQ_TEST_DATABASE*` and `RESOLVEIQ_WORKING_DATABASE*`. It takes no CLI arguments.

```text
python -m scripts.verify_disposable_postgres
```

The verifier copies allowlisted working files including uncommitted edits, checks their hashes and test identities, and starts one private container and bridge network. PostgreSQL data lives in tmpfs. The Python child receives synthetic settings and `--no-working-snapshot`. It uses the existing injected Alembic migration path without invoking working database discovery. Each new connection must match the assigned endpoint, generated role, database, independently read cluster ID and PostgreSQL 16. Test connections must also see the committed Alembic head.

| Exit | Meaning |
| --- | --- |
| 0 | Isolation, environment, migration, 61 baseline cases, four supplements, Deliverable B binding and cleanup all passed |
| 2 | Image pin, environment or source isolation failed |
| 3 | Docker, local image, identity, endpoint or readiness failed |
| 4 | Child startup, protocol, timeout, database creation or migration failed |
| 5 / 6 / 7 | Baseline / supplemental / binding check failed |
| 8 | Cleanup uncertain, overriding any earlier result |
| 130 | Parent interrupted and cleanup confirmed |

A skipped case fails its suite. Raw subprocess diagnostics and connection strings are suppressed. The baseline covers controller (14), upload (15), history (16) and intake (16). Supplements cover mixed sources, REST-only privileges, UTC rejection with durable replay, and tied timestamps on static pages.

## Recovery and limits

On ordinary exit, the verifier rechecks ownership and removes the exact container, network and temporary copy. A hard kill or host failure can bypass cleanup. Use the printed run ID to locate `resolveiq-<run>-*/manifest.json` under the private system temp directory. Confirm the process ended, match the local engine ID, full immutable IDs, names, run label `io.resolveiq.disposable`, image, tmpfs and network membership independently. Remove only the verified container by full ID, then the verified empty network by full ID. Check the directory identity and marker before removing only that run's scratch folder. If any evidence is missing or inconsistent, leave the resource in place for investigation. Never prune or rely on names alone.

This assumes trusted source, local tools and engine. Python guards restrict the project's connection paths and allow in-process mocks and ASGI. They cannot contain hostile native code. This workflow gives no working-database, live-provider, F08 or cutover approval.

For offline simulation only, use `python -m unittest tests.test_disposable_postgres`. This exercises fake Docker and database responses, isolated discovery and mocked binding. A successful simulation leaves runtime verification pending.
