# ResolveIQ

**AI-Powered Customer Support Intelligence & Request Management**

ResolveIQ is an independently developed personal software project under active development.

ResolveIQ helps support teams understand incoming customer requests without manually reading every message to determine urgency and intent. It classifies support emails, summarizes the issue, and presents priority, category, and sentiment distributions for review.

## Current capabilities

- **Priority:** `low`, `medium`, `high`, `critical`.
- **Category:** `billing`, `technical`, `feature_request`, `complaint`, `general`.
- **Sentiment:** `positive`, `neutral`, `negative`, `angry`.
- A summary and tags for each analyzed request, with Pydantic validation of structured results. The existing public model schema is preserved; durable storage additionally bounds tags to at most five nonempty strings of at most 64 characters. Invalid results fail processing rather than being silently truncated.
- Groq-hosted classification using `openai/gpt-oss-120b` as primary and `openai/gpt-oss-20b` as fallback. Each model retries rate-limit errors after 1, 2, and 4 seconds; primary failure triggers fallback.
- FastAPI endpoints for creating, listing, and analyzing stored requests, plus cached aggregate reads and refreshes.
- Authenticated REST and CSV intake store requests for durable processing without calling Groq during intake. REST intake tracks retries by integration. CSV intake records per-row outcomes and exposes integration-scoped import history.
- A standalone Streamlit demo with 50 synthetic requests, live analysis, and CSV export.
- A PostgreSQL/Redis-connected Streamlit dashboard with five priority KPI cards, three analysis charts, search and classification filters, analyzed-only CSV export, an All Requests view, and expandable architecture notes.

The existing scope does not include Gmail integration, RAG, React, or autonomous agents.

## Architecture and technology

| Layer | Technology | Responsibility |
|---|---|---|
| Runtime | Python (local environment: 3.14; bundled dev container: 3.11) | Application and scripts |
| HTTP API | FastAPI, Uvicorn | Request validation, routing, dependency injection, Swagger docs |
| Validation/configuration | Pydantic 2, pydantic-settings, python-dotenv | Typed input/output and local environment loading |
| AI | Groq, LangChain, langchain-groq | Structured classification, retries, model fallback |
| Durable storage | PostgreSQL 16, async SQLAlchemy, asyncpg | Raw requests, one current compact analysis, and durable processing state |
| Migrations | Alembic | Versioned schema adoption, upgrade and rollback |
| Classification cache | Redis 7, redis-py | Results under `triage:ticket:{id}` with a 7-day TTL |
| Aggregate cache | Redis | Counts under `triage:overview` with a 24-hour TTL |
| Interface | Streamlit, pandas | Charts, request tables, standalone CSV export |
| Local infrastructure | Docker Compose | PostgreSQL and Redis with persistent named volumes for local development |

```text
POST /tickets -> PostgreSQL: raw request + pending -> COMMIT
              -> PostgreSQL: processing claim -> COMMIT (session closes)
              -> Groq -> validated compact classification
              -> PostgreSQL: current analysis + completed state -> COMMIT
              -> optional Redis cache write / overview invalidation

GET /tickets / dashboard -> PostgreSQL version metadata
                        -> current Redis hit, or authoritative PostgreSQL result
GET /overview -> SQL-version-checked aggregate cache, or PostgreSQL computation

streamlit_app.py -> 50 bundled synthetic examples + session state
                -> Groq only on explicit form submission; no backend persistence
```

The connected dashboard’s Support Intelligence view reads PostgreSQL and Redis through repositories and services. Its separate CSV Imports view uses authenticated FastAPI requests for integration-owned history. Its five priority KPIs, three charts, filters and CSV use valid current analyses anchored to PostgreSQL request IDs. Completed results remain visible when Redis expires or is unavailable. Missing analyses never default to Low; ordinary reads never invoke Groq.

Redis keys and TTLs remain `triage:ticket:{id}` (seven days) and `triage:overview` (24 hours). New values add version metadata while retaining the existing public fields. Cache misses can be repopulated after reading PostgreSQL. Each cache operation has a one-second deadline; one cache-write failure stops further repopulation in that read. SQL metadata is checked even on cache hits. **Refresh Overview** explicitly recomputes SQL-derived counts; GET also falls back to SQL if its aggregate is missing, stale or unavailable.

The dashboard still loads the local dataset for filtering/export; large deployments should add SQL pagination/projections and aggregates. Concurrent requests are read at ordinary PostgreSQL read-committed boundaries, rather than a global cross-request snapshot. The standalone demo remains independent and session-only.

## Project layout

```text
app/             FastAPI entry point, routers, dependency factories
db/              Environment settings, async PostgreSQL and Redis clients
models/          Raw ticket, current analysis, and processing-state models
migrations/      Alembic environment and four versioned revisions
dtos/            Pydantic request, response, and classification schemas
repositories/    PostgreSQL data access and Redis classification cache
services/        Classification, processing orchestration, cache-aside and SQL-derived overview
scripts/         Database setup, seed loading, bulk analysis, overview refresh
data/            Seed provenance notes and local seed batches excluded from publication
ui_branding.py   Shared Streamlit branding
streamlit_app.py Standalone demo (no PostgreSQL or Redis needed)
dashboard.py     PostgreSQL/Redis-connected dashboard
```

## Local installation

Run commands from the project root. Use an existing working virtual environment if available. For a new environment on Windows PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

On macOS/Linux, replace `.\.venv\Scripts\python.exe` below with `.venv/bin/python`.

### Environment configuration

Run from the repository root. Keep an existing `.env` and its working values. For a fresh setup, copy the template only if the local file is absent.

```powershell
if (!(Test-Path .env)) { Copy-Item .env.example .env }
```

| Setting | Local configuration |
|---|---|
| `GROQ_API_KEY` | Leave unset or blank when live analysis is unnecessary. Supply a key manually for authorized live development or testing. The backend settings schema requires the field at import time, so a fresh connected setup can retain the blank template entry. Live classification requires a usable key. |
| `DATABASE_URL` | For a fresh connected setup, fill and uncomment `postgresql+asyncpg://<ROLE>:<PERCENT_ENCODED_PASSWORD>@127.0.0.1:55432/<DB_NAME>` in the local `.env`. Percent-encode reserved characters in the password component, such as `@` as `%40`. Leave the rest of the URL syntax intact. |
| `REDIS_URL` | The local Compose endpoint is `redis://127.0.0.1:6379/0`. Keep the existing value on a working setup. |

The backend reads process variables before the `.env` in its current working directory. For ordinary online Alembic commands, a nonempty process `DATABASE_URL` takes precedence over the repository-root `.env`. The standalone demo loads `.env` without overriding existing shell variables, then checks Streamlit secrets before falling back to the process environment.

The optional `.streamlit/secrets.toml.example` contains a commented blank entry. Uncomment and fill it only when you intend to supply the key through a local `.streamlit/secrets.toml` file. An active empty entry can mask an existing shell or `.env` key. Leave it commented to use those sources. Keep actual credential files local.

Backend startup reports fixed diagnostics for settings validation and expected PostgreSQL or Redis initialization configuration errors. It names only known configuration fields and omits the original exception, input values, and URL details. Online Alembic reports a fixed diagnostic for expected database URL and engine configuration errors. The isolated database runner reports a fixed diagnostic when its source URL is missing or cannot be parsed. Direct settings inspection, connection failures, and later runtime diagnostics have separate exposure risks. Keep raw diagnostic output private.

#### Optional REST and CSV configuration

- `RESOLVEIQ_API_INTEGRATIONS` is the server-side JSON mapping of logical integration IDs to unique lowercase, 64-character SHA-256 digests. An integration ID identifies the caller in the application. It is independent of browser CORS. Clients send the matching high-entropy raw key in `X-API-Key`. Keys use 32–256 printable ASCII characters without spaces. Missing or invalid registry configuration makes authenticated intake unavailable.
- The connected dashboard's CSV Imports view reads `RESOLVEIQ_CSV_UI_API_KEY` from its own process environment. Supply the matching **raw** integration key there and keep it server-side. `RESOLVEIQ_CSV_UI_API_BASE_URL` defaults to `http://127.0.0.1:8000` and accepts a loopback HTTP origin. The client sends the key in the header to that API.
- Optional `RESOLVEIQ_CSV_*` upload limit overrides belong in the API process environment. They can lower the built-in ceilings. The envelope limit must cover the file limit, numeric minima still apply, and invalid settings can stop API startup. The commented limits in [the environment template](.env.example) list the names and defaults.

### Standalone Streamlit demo

```powershell
.\.venv\Scripts\python.exe -m streamlit run streamlit_app.py --server.address 127.0.0.1 --server.port 8501
```

Open [the standalone demo locally](http://127.0.0.1:8501). The 50 embedded samples and their saved analyses work without PostgreSQL, Redis, FastAPI, or a Groq key. When a key is supplied, explicit form submission sends the ticket **subject and body to Groq**, an external provider. The demo keeps live submissions in Streamlit session state. Use approved data, and handle CSV downloads as sensitive because they can contain message bodies and contact details.

#### Dev Container

After the dependency installation completes, start the demo manually from a terminal inside the container.

```sh
python -m streamlit run streamlit_app.py --server.address 127.0.0.1 --server.port 8501
```

If you need to reach the demo from outside the container, forward port `8501` manually and keep the forwarded port private. The container has its own loopback interface. The Windows host's loopback PostgreSQL and Redis endpoints are intended for the host-side connected stack.

### Connected local stack

PostgreSQL maps host port `55432` to container port `5432`. Redis uses host port `6379`. Both are bound to IPv4 loopback.

PostgreSQL requires the ignored `./.secrets/postgres-bootstrap-password` file for both fresh and initialized volumes. Provision it through the approved owner procedure. Use a masked prompt and create-new operation. Write the raw password as UTF-8 without a BOM or line breaks. Percent-encode reserved characters only in the password component of the existing application `DATABASE_URL`. On local NTFS, the provisioning account must own the directory and file. Protect the directory ACL from inheritance and allow access only to that account and LocalSystem. Keep the file and its ancestors free of junctions and symlinks. Review any permission mismatch before proceeding.

Compose gives only PostgreSQL a read-only bind of the plaintext file at the configured password-file destination. Host and Docker administrators can access it. The startup guard rejects an invalid file before calling the official PostgreSQL entrypoint, including when the data volume is initialized. The long bind requests that Docker leave missing host paths absent. On the tested Windows Docker Desktop stack, the original direct missing-source no-creation test **FAILED**. Docker created a directory and the guard blocked PostgreSQL startup. F08 remains **OPEN**. Hold runtime verification and cutover pending platform qualification and separate approval.

PostgreSQL uses the bootstrap password when initializing an empty data directory. An existing initialized volume retains its stored roles and passwords. Preserve the exact existing volume, role credentials, DSN, container names, and port assignments. `docker compose restart` does not apply changes to the Compose service definition. An approved `docker compose up` can recreate PostgreSQL when the configuration changes.

For any future, separately approved **fresh** Windows setup, first complete platform qualification, disposable verification, and credential provisioning. Verify the local Docker context, Engine ID, project name, free ports, and application DSN against the approved inventory. The value `approved-fresh-project` in the reference command is an illustrative placeholder for the approved project name.

**Experimental wrapper.** Offline-verified within its recorded scope. Runtime-unverified and currently unauthorized for execution. The invocation below is for reference only. Do not execute it until the wrapper is appropriately qualified and execution is separately authorized.

```powershell
.\scripts\Invoke-ResolveIQLocalDeployment.ps1 -Context desktop-linux -ProjectName approved-fresh-project -ExpectedEngineId 'approved-engine-id'
```

The [wrapper](scripts/Invoke-ResolveIQLocalDeployment.ps1) runs [preflight](scripts/Test-PostgresCompose.ps1) and uses the validated Compose arguments in the same invocation. Preflight checks the file, NTFS permissions, and resolved model, and rejects empty files, a leading UTF-8 BOM, CR/LF, and embedded NUL bytes without printing the content. Compose receives the Windows null device as its env file. The application continues to resolve its own dotenv. The wrapper refuses existing resource conflicts and uses only local images. A successful result requires verified container identity, health, mounts, network, and loopback bindings in addition to a successful Compose exit. Database authentication remains a separate check.

Keep the credential source, configuration, Docker context, and other Docker operations stable during startup. The wrapper serializes its own invocations in the same Windows session and holds a read lock on the Compose file. A direct Docker invocation by an administrator can bypass the wrapper. Engine-managed restarts rely on the container guard. The wrapper cannot prevent Docker Desktop from creating a missing bind source during a direct request. Qualify the exact target platform separately, including missing-source behavior, authenticated readiness, cluster preservation, and recovery.

The wrapper supports fresh deployment only. Existing deployments require a separately approved PostgreSQL-only cutover procedure with the exact mounted volume and verified recovery readiness. The standalone preflight still accepts a reviewed external-volume override and its exact recorded volume name through `-VolumeOverride` and `-ExistingVolume`.

A failed validation submits no mutating Docker request. After a reported failure or interruption during dispatch, inspect `$ResolveIQLocalDeploymentEvidence` in the same PowerShell session before taking recovery action. It records the last invocation's phase, native exit status when available, and verified container state without dumping native output. A dispatch without a confirmed result leaves the resulting state uncertain. Preserve the volume and credentials, and review any unexpected directory at the missing-source path before cleanup. The wrapper performs no automatic retry, teardown, or rollback.

#### Database migrations

| Revision | Purpose |
|---|---|
| `0001_existing_tickets` | Adopts and validates the existing raw `tickets` table or creates it for an empty database. |
| `0002_durable_analysis` | Adds durable analysis and processing tables and creates pending processing rows for existing tickets. |
| `0003_ticket_ingestion` | Adds intake provenance and idempotency metadata. |
| `0004_csv_import_foundation` | Adds owned CSV import and row receipt tables. |

After separate approval for the intended database, use Alembic to apply the chain.

```powershell
.\.venv\Scripts\python.exe -B -m alembic upgrade head
```

Use Alembic for the connected schema and preserve existing volumes and records. Following GH-2D acceptance, all six seed batches remain excluded from publication. `scripts.load_seed` still expects all six under `data/`, so skip seeding on a fresh checkout until an approved dataset is available. See [Seed data and demo samples](data/README.md).

#### API and connected dashboard

In separate terminals on the host, start the API and dashboard for local development.

```powershell
.\.venv\Scripts\python.exe -m uvicorn app.main:app --reload --host 127.0.0.1 --port 8000
.\.venv\Scripts\python.exe -m streamlit run dashboard.py --server.address 127.0.0.1 --server.port 8502
```

Open [Swagger documentation](http://127.0.0.1:8000/docs), [API health](http://127.0.0.1:8000/health), or [the connected dashboard](http://127.0.0.1:8502). Keep these surfaces local. The legacy API routes are unauthenticated, API CORS settings are permissive, and the main dashboard shows global data.

In **Support Intelligence**, use **Analyzed Requests** for completed durable results and **All Requests** to include requests without analysis. Filters affect the table and analyzed-only CSV download. The export can contain full subjects and summaries. **Refresh Overview** recomputes PostgreSQL aggregates and updates the Redis cache when available. The **CSV Imports** view reads integration-owned history through authenticated FastAPI requests.

Manual triage can call Groq, and an explicit forced reanalysis can replace an existing result. Run it only in a separately authorized workflow. The overview refresh script reads PostgreSQL and writes the aggregate cache without calling Groq.

### Offline tests

```powershell
.\.venv\Scripts\python.exe -B scripts/run_offline_tests.py
```

This runner uses synthetic settings, skips PostgreSQL integration cases, and guards common service/provider socket connections. Its guard still permits some loopback connections. Use an environment with independently enforced network controls when full isolation is required.

### PostgreSQL-backed integration tests

The isolated runner reads the working database by default to compare snapshots before and after the tests. Use `--no-working-snapshot` only under separate authorization for PostgreSQL administrative database access, test-database creation, and migration.

```powershell
.\.venv\Scripts\python.exe -B scripts/run_isolated_tests.py --no-working-snapshot
```

The flag skips the working-database snapshots. The runner still connects to the PostgreSQL `postgres` administrative database, creates and migrates a separate test database, and retains it for review. This is a live database test.

## Existing API contract

UI terminology uses “request” and “analysis”; existing route names, `ticket_*` IDs, response fields, schemas, and Redis keys retain their original names for compatibility.

Swagger groups the endpoints under **System Health**, **Support Requests**, **Support Analytics**, **API Intake**, and **CSV Intake**. The existing `triage` response field contains **AI Analysis Results**; its name remains unchanged for API clients. Operation IDs, request/response schemas, and endpoint paths are preserved.

| Method | Route | Swagger summary | Behavior |
|---|---|---|---|
| GET | `/health` | Check API Health | Process liveness; no PostgreSQL, Redis, or Groq calls |
| GET | `/overview` | Read Support Intelligence Overview | SQL-derived overview; cache misses/outages fall back to SQL (200) |
| POST | `/overview/refresh` | Refresh Support Intelligence Overview | Recompute durable SQL counts and best-effort cache them; no AI calls |
| POST | `/tickets` | Create and Analyze Support Request | Persist a caller-supplied request and attempt analysis; 409 for duplicate ID; analysis may be null if AI fails |
| GET | `/tickets?limit=20&offset=0` | List Support Requests | Paginated requests with durable AI results; validated cache acceleration |
| POST | `/tickets/{ticket_id}/triage` | Re-analyze Existing Support Request | Explicitly replace current durable analysis; 409 if already processing; failed replacement preserves last result |

The create payload contains `id`, `subject`, `body`, `from_name`, `from_email`, and `created_at`; IDs must match `ticket_NNN`. The current router does not expose `GET /tickets/{ticket_id}`.

### Authenticated intake

REST intake accepts JSON at `POST /intake/tickets` and exposes integration-owned status at `GET /intake/tickets/{ticket_id}`. CSV intake accepts a multipart file at `POST /intake/csv-imports`. Use authenticated GET requests to list imports, view an import, or read its row receipts. Both submission paths use an `X-API-Key` header and a stable `Idempotency-Key` for retries. Intake persists pending work. Analysis happens separately and stores the validated result in PostgreSQL.
