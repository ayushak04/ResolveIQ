# ResolveIQ — AI-Powered Support Intelligence Platform

**Under Active Development** · Python · FastAPI · PostgreSQL · Redis · Groq · Streamlit

ResolveIQ helps support teams decide which tickets need attention first. It uses Groq to classify each ticket by priority and category, analyze customer sentiment, summarize the issue, and generate tags.

The backend saves tickets from authenticated REST requests and CSV uploads to PostgreSQL before analysis begins. Teams can keep accepting tickets during an AI provider outage. In the connected Streamlit dashboard, reviewers can search summaries and filter tickets by priority, category, and sentiment.

- **Idempotent REST intake.** Within the same integration, reusing an idempotency key returns the original ticket ID only if the normalized payload matches. A conflicting payload returns `409 Conflict`.
- **Partial CSV success.** Valid rows become tickets even when other rows fail validation. Row-level receipts identify each rejected row and explain what to correct.
- **Recoverable processing.** After a lease expires, a later run can reclaim the ticket only if it still meets the eligibility rules and has attempts remaining. Atomic claims and fencing tokens prevent a stale processor from overwriting a newer result.
- **Reproducible verification.** One command creates a disposable PostgreSQL 16 instance, applies migrations, runs integration tests, and checks cleanup.

[Try the demo](#try-the-demo) · [Architecture](#architecture) · [API](#api) · [Local setup](#connected-local-development) · [Verification](#verification) · [Roadmap](#roadmap)

## Try the demo

The standalone Streamlit demo (`streamlit_app.py`) includes **50 synthetic tickets** with saved analyses. Explore charts, filter tickets, and export CSV without starting the backend or configuring PostgreSQL, Redis, or an API key.

To ingest tickets through the API, track CSV imports, or review persisted results in the connected dashboard (`dashboard.py`), follow [Connected local development](#connected-local-development).

From the repository root, create a virtual environment with Python 3.11 or newer.

```sh
python -m venv .venv
```

Activate it with `source .venv/bin/activate` in Bash or `.\.venv\Scripts\Activate.ps1` in PowerShell. Install the dependencies and start Streamlit.

```sh
python -m pip install -r requirements.txt
python -m streamlit run streamlit_app.py --server.address 127.0.0.1 --server.port 8501
```

Open [the demo](http://127.0.0.1:8501). The demo keeps new results in session memory. With a configured Groq key, submitting the analysis form sends the subject and body to Groq. Use synthetic data and keep exports private.

## Architecture

REST and CSV share the same ticket writer. An operator starts each processing pass explicitly. The standalone demo runs separately.

```mermaid
flowchart TB
    REST["REST intake"] --> Ingest["Shared ingestion service"]
    CSV["CSV upload"] --> Import["CSV import service"]
    Import -->|Valid rows| Ingest
    Import -->|Row receipts| DB[(PostgreSQL)]
    Ingest -->|Ticket and pending state| DB
    Controller["One-shot controller"] -->|Candidate IDs| Process["Processing service"]
    Process <-->|Claims and results| DB
    Process <-->|Inference| Groq["Groq"]
    Process -->|After commit| Cache[(Redis)]
    DB --> Reads["Ticket and overview reads"]
    Cache --> Reads
    Reads --> API["Results API"]
    Reads --> UI["Streamlit dashboard"]
    DB --> History["CSV history API"]
    History --> UI
```

The dashboard's **Support Intelligence** view reads through the repositories and services directly. **CSV Imports** uses the authenticated HTTP API and shows only the configured integration's imports. The dashboard distinguishes tickets awaiting analysis from low-priority tickets. A failed reanalysis can leave the previous valid result available.

### From submission to result

1. **Handle REST retries.** Each retry key is scoped to a source and integration. PostgreSQL enforces uniqueness. The service compares a hash of the normalized payload on replay and rejects conflicting reuse. It commits the ticket, intake metadata, and pending state together.
2. **Record CSV progress per row.** An accepted receipt and its ticket commit together. Rejected rows carry error codes and, when available, field names. Retrying the same import key with identical file bytes can resume interrupted work without duplicating accepted tickets.
3. **Select and claim.** The controller selects tickets by server receipt time, oldest first, including receipts exactly at the cutoff. The claim rechecks eligibility atomically. CSV tickets require an accepted receipt from the same integration. REST-only selection works without CSV table privileges.
4. **Keep inference outside transactions.** The processing service commits a 180-second lease and closes the transaction before calling Groq. Completion requires the current claim token and an unexpired lease. A new claim after expiry must pass the same eligibility and attempt-limit checks.
5. **Publish after commit.** PostgreSQL holds the current analysis. Reads verify input and pipeline versions and match cached results to the committed analysis token. Stale, missing, or unavailable cache entries fall back to PostgreSQL. Reading results never triggers inference.

### AI processing and reliability

The backend asks Groq for a structured result and validates it with Pydantic. For example, an export failure might receive `high` priority, a `technical` category, and `negative` sentiment. The [failure classifier](services/provider_retry.py) uses provider status codes, structured error fields, and transport exceptions. The [triage service](services/triage_service.py) enforces one budget per inference operation.

| Decision | Backend behavior |
| --- | --- |
| Dispatch budget | One initial call, up to three shared retries, and at most one model switch. The ceiling is **five application dispatches** across both models. SDK retries are disabled. |
| Retry | Recognized rate limits, temporary service unavailability, and connection setup failures can retry. Exponential backoff uses full jitter with ceilings of 1, 2, then 4 seconds. |
| Provider timing | Valid `Retry-After` and `retry-after-ms` hints set a minimum wait. A provider veto prevents a retry or switch. A new dispatch must fit within the remaining deadline. |
| Fallback | Only a recognized model-specific unavailability error can switch from `openai/gpt-oss-120b` to `openai/gpt-oss-20b`. The retry budget carries over. |
| Stop | Authentication, permissions, quota, invalid output, unknown failures, and ambiguous outcomes such as a lost response end the operation without resending. |

A single database claim can span multiple provider calls. Fencing protects the stored result. Exactly-once external inference and billing cannot be guaranteed.

### Data model

```mermaid
erDiagram
    tickets ||--o| ticket_ingestion : "has provenance"
    tickets ||--o| ticket_processing : "tracks work"
    tickets ||--o| ticket_analyses : "has current result"
    csv_imports ||--o{ csv_import_rows : "records outcomes"
    ticket_ingestion |o--o| csv_import_rows : "links accepted row"
```

An import row is identified by its import ID and row number. Only an accepted row links to a ticket through `ticket_ingestion`. A ticket has at most one current analysis. Legacy tickets can exist without intake metadata.

## API

### Authenticated intake

All six routes require `X-API-Key`. Both POST routes also require `Idempotency-Key`. Reuse the same key only for retries of the same submission. Choose an idempotency key of 1–128 printable ASCII characters without spaces for compatibility with both endpoints.

| Method | Path | Behavior |
| --- | --- | --- |
| POST | `/intake/tickets` | Accept JSON. Returns `201` on creation, `200` on replay, or `409` for a conflicting key or external ID. |
| GET | `/intake/tickets/{ticket_id}` | Return processing status, attempt count, and any current analysis for this integration's API ticket. |
| POST | `/intake/csv-imports` | Accept one multipart `file`. Returns `201` for a new import or `200` on replay or successful resume. |
| GET | `/intake/csv-imports` | List owned imports with cursor pagination. |
| GET | `/intake/csv-imports/{import_id}` | Return import status and row counts. |
| GET | `/intake/csv-imports/{import_id}/rows` | Page through receipts and processing details using `after_row`. |

With a valid registry, missing or invalid credentials return `401`. A missing or invalid registry returns `503`. A lookup outside the integration's scope returns `404`.

**Example request body for `POST /intake/tickets`**

```json
{
  "subject": "Export stops at the last step",
  "body": "The sample report closes before the download starts.",
  "from_name": "Demo User",
  "from_email": "demo@example.com",
  "occurred_at": "2026-01-15T09:30:00+05:30",
  "external_id": "demo-1042"
}
```

**Example `201 Created` response**

```json
{
  "ticket_id": "a3170e5bd924f680c142",
  "source": "api",
  "processing_status": "pending",
  "replayed": false
}
```

A matching replay returns the same ticket ID with `replayed` set to `true` and the current processing status.

CSV requires `subject`, `body`, `from_name`, and `from_email`. `occurred_at` and `external_id` are optional. Both intake paths require a time zone for supplied timestamps and reject values that overflow during UTC conversion. The default file limits are **2 MiB and 500 data rows**.

```csv
subject,body,from_name,from_email,occurred_at
Export issue,Report closes early,Demo User,demo@example.com,2026-01-15T04:00:00Z
Login issue,Reset link expired,Sample User,sample@example.com,invalid-date
```

For a fresh import, the first row creates a pending ticket. The second receives an `invalid_value` rejection for `occurred_at`. The import finishes as `completed_with_errors`. To fix the error, upload only the corrected row with a new key. Invalid UTF-8, malformed quoting, or invalid headers can reject a whole file.

### Local application routes

These routes have no integration authentication. Keep them on loopback. The API permits broad CORS access and the main dashboard shows global data.

| Method | Path | Behavior |
| --- | --- | --- |
| GET | `/health` | Report process liveness without checking downstream services. |
| POST | `/tickets` | Store a caller-supplied ticket with an ID such as `ticket_001` and attempt analysis. The ticket can persist with `triage: null`. |
| GET | `/tickets` | List tickets with `limit` (default 20, maximum 200) and `offset`, ordered by `created_at DESC, id DESC`. |
| POST | `/tickets/{ticket_id}/triage` | Explicitly reanalyze a ticket. An active competing claim can return `409`. |
| GET | `/overview` | Return aggregate counts with SQL-validated caching. |
| POST | `/overview/refresh` | Recompute aggregates and refresh the cache when available. |

The unique ID breaks timestamp ties before pagination. Offset pages are deterministic for unchanged data. Concurrent inserts or deletes can still shift page boundaries.

## Connected local development

Use a dedicated development PostgreSQL 16 database and Redis 7 instance. For a self-contained database test, skip this setup and use [disposable verification](#verification).

> [!WARNING]
> Do not start the stack through Compose or the experimental deployment wrapper. The PostgreSQL service requires a protected bootstrap password file. Docker Desktop can create a directory if the bind source is missing. Preserve existing volumes and credentials. Changing the bootstrap file does not rotate an initialized database’s password.

Activate the virtual environment from [Try the demo](#try-the-demo). Copy [`.env.example`](.env.example) to `.env` only if the local file is absent. Process variables take precedence. Keep credentials out of Git.

| Setting | Purpose |
| --- | --- |
| `DATABASE_URL` | Uncomment the template entry and set a `postgresql+asyncpg` URL for the dedicated database. Percent-encode reserved characters in the password component. |
| `REDIS_URL` | Point to the local Redis instance. |
| `GROQ_API_KEY` | The backend requires this field at import time. Keep the template value blank unless you intend to run inference. |
| `RESOLVEIQ_API_INTEGRATIONS` | For intake, map integration IDs to unique lowercase SHA-256 hex digests in a JSON object. Clients send the original high-entropy key, 32–256 printable ASCII characters without spaces. |
| `RESOLVEIQ_CSV_UI_API_KEY` | For CSV history, supply the matching raw key in the dashboard process environment. `RESOLVEIQ_CSV_UI_API_BASE_URL` defaults to `http://127.0.0.1:8000` and accepts loopback HTTP only. |

Verify the database target before applying migrations. Skip the seed loader on a fresh checkout because the [local seed batches](data/README.md) are excluded from the repository.

```sh
python -m alembic upgrade head
```

Run the API and dashboard in separate terminals with the same environment activated.

```sh
python -m uvicorn app.main:app --host 127.0.0.1 --port 8000
```

```sh
python -m streamlit run dashboard.py --server.address 127.0.0.1 --server.port 8502
```

Open [Swagger UI](http://127.0.0.1:8000/docs) or the [connected dashboard](http://127.0.0.1:8502).

**Pending processing is opt-in.** Starting the API leaves authenticated submissions pending. Inspect the [controller options](scripts/triage_all.py) with `python -m scripts.triage_all --help`. Running a processing pass can send ticket subjects and bodies to Groq and incur charges.

- Select `--pending-controller` for one sequential pass of up to ten candidates.
- Repeat `--controller-scope` for each trusted source and integration pair, such as `api:demo` or `csv:demo`. The default origin `local` is excluded.
- Set `--controller-received-before` to an ISO 8601 cutoff with a time zone. Future cutoffs are rejected.

Eligible tickets must be pending or have an expired claim. They must also have no stored analysis and fewer than two recorded processing attempts.

## Verification

Run the offline suite from the repository root using a clean development environment. The runner uses synthetic settings and skips live PostgreSQL cases. Its socket guard permits some loopback traffic.

```sh
python -B scripts/run_offline_tests.py
```

For PostgreSQL integration tests, use a clean shell with the virtual environment active, a Docker CLI connected to a local Linux engine, and a preloaded `postgres:16-alpine` image. Set `RESOLVEIQ_TEST_POSTGRES_IMAGE_ID` to the independently approved full local image ID (`sha256:` followed by 64 lowercase hex digits). Clear database and Docker target overrides in that shell. See the [prerequisites and recovery guide](docs/disposable-postgres.md).

```sh
python -m scripts.verify_disposable_postgres
```

The verifier copies allowlisted source files, creates a dedicated network and container with a 1 GiB temporary filesystem, and checks the loopback endpoint, cluster, role, database, and migration revision. It uses synthetic credentials and never needs a working database URL. It checks ownership before cleanup and fails if removal is uncertain. The older `scripts/run_isolated_tests.py` uses a supplied cluster and reads the working database by default.

**Phase 1 engineering checkpoint** · [`dd03e54`](https://github.com/ayushak04/ResolveIQ/commit/dd03e5461d4b47920c8f3e0a91e03b79dba80ad0)

| Verification | Recorded result |
| --- | --- |
| Offline regression tests | 329 passed |
| PostgreSQL 16 integration tests | 61 baseline and 4 supplemental tests passed |
| Database lifecycle | Alembic upgrade, asyncpg timestamp and cutoff checks, and automatic cleanup passed |

This checkpoint covers offline behavior and a disposable database. It does not establish live provider behavior, end-to-end operation against a working database, or production readiness.

## Technology and project structure

| Area | Technology | Where to look |
| --- | --- | --- |
| API and validation | Python, FastAPI, Uvicorn, Pydantic | [Routes](app/routers/), [data contracts](dtos/) |
| Persistence | PostgreSQL, SQLAlchemy asyncio, asyncpg, Alembic | [Models](models/), [repositories](repositories/), [migrations](migrations/) |
| Analysis and caching | Groq, LangChain, Redis, redis-py | [Services](services/), [database and cache clients](db/) |
| Interface | Streamlit, pandas | [Standalone demo](streamlit_app.py), [connected dashboard](dashboard.py) |
| Local infrastructure | Docker CLI for verification, Docker Compose definitions for development | [Verifier](scripts/verify_disposable_postgres.py), [Compose configuration](docker-compose.yml) |
| Testing | Python `unittest`, HTTPX, Streamlit AppTest | [Test suite](tests/), [automation](scripts/) |

## Roadmap

These capabilities are planned.

- **Processing** — a managed asynchronous worker, graceful shutdown, advanced recovery, and observability.
- **Access** — user authentication, workspaces, multi-tenancy, and role-based access control (RBAC).
- **Product** — API management and analytics, a React dashboard, and public complaint forms with QR integration.
- **AI and operations** — retrieval-augmented generation (RAG), advanced AI workflows, deployment automation, and operational hardening.

## Author

Designed and developed by [Ayush Kumar](https://github.com/ayushak04).

## Copyright and Usage

Copyright © 2026 Ayush Kumar. All rights reserved.

ResolveIQ is publicly accessible for portfolio demonstration and technical evaluation.

No open-source license is granted for the original project source code. Except as permitted by applicable law and [GitHub's Terms of Service](https://docs.github.com/en/site-policy/github-terms/github-terms-of-service), reproduction, modification, redistribution or commercial use requires prior written permission from the copyright holder.

Third-party dependencies and components remain subject to their respective licenses. The Alembic-derived portions of the [migration template](migrations/script.py.mako) retain Michael Bayer's copyright and permission notice.
