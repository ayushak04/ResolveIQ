"""PostgreSQL/Redis-connected Streamlit dashboard for ResolveIQ.

Joins PostgreSQL requests to their durable analysis results for KPIs,
charts, a searchable request table, and CSV export. The existing Refresh
Overview button updates the saved Redis aggregate on demand.

Run via:
    venv/bin/streamlit run dashboard.py

dashboard.py uses:
- db/session.py                              → Postgres SessionLocal
- db/redis_client.py                         → shared async Redis client
- repositories/ticket_repository.py          → read stored requests
- repositories/triage_cache_repository.py    → batch-read known request IDs
- services/overview_service.py               → pre-computed aggregate read/refresh
- dtos/response.py                           → OverviewResponse shape
- dtos/llm.py                                → validate cached classification results
"""

import asyncio
import threading
from typing import Callable, Coroutine, TypeVar, get_args

import pandas as pd
import streamlit as st
from pydantic import ValidationError

from db.redis_client import redis_client
from db.session import SessionLocal
from dtos.llm import TriageOutput
from dtos.response import OverviewResponse
from repositories.ticket_repository import TicketRepository
from repositories.analysis_repository import AnalysisRepository
from repositories.triage_cache_repository import TRIAGE_TTL, TriageCacheRepository
from services.dashboard_service import DashboardData, DashboardService
from services.overview_service import OVERVIEW_TTL, OverviewService
from services.triage_service import PRIMARY_MODEL, FALLBACK_MODEL, RETRY_DELAYS_SECONDS
from ui_branding import APP_NAME, APP_DESCRIPTION, render_sidebar_branding


# Page config — must be the first Streamlit call

st.set_page_config(
    page_title=APP_NAME,
    page_icon="🎟️",
    layout="wide",
    initial_sidebar_state="expanded",
)


# Larger caption helper — Streamlit's built-in st.caption renders quite small.
# This wraps st.markdown with explicit styling so all helper text is legible.

def big_caption(text: str) -> None:
    st.markdown(
        f'<p style="font-size: 1.05rem; color: rgba(150, 150, 150, 1); '
        f'line-height: 1.55; margin-top: -8px; margin-bottom: 1rem;">{text}</p>',
        unsafe_allow_html=True,
    )


# The default resource cache shares this loop and lock across sessions and
# reruns. Serialize execution because Streamlit script threads can overlap.
# Keep the same loop: the module-level SQLAlchemy/Redis pools retain loop-bound
# connections. Cache clearing or code replacement requires a full dashboard
# process restart; never replace just the loop while retaining those pools.

T = TypeVar("T")


@st.cache_resource
def _event_loop() -> tuple[asyncio.AbstractEventLoop, threading.Lock, threading.local]:
    return asyncio.new_event_loop(), threading.Lock(), threading.local()


def run_async(factory: Callable[[], Coroutine[None, None, T]]) -> T:
    """Create and execute one coroutine while exclusively owning the shared loop."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        pass
    else:
        raise RuntimeError("Nested async bridge execution is unsupported.")

    loop, lock, state = _event_loop()
    # A factory can reenter synchronously, before any event loop is running.
    if getattr(state, "active", False):
        raise RuntimeError("Nested async bridge execution is unsupported.")

    with lock:
        state.active = True
        try:
            if loop.is_closed():
                raise RuntimeError("Dashboard event loop is closed; restart the Streamlit process.")
            if loop.is_running():
                raise RuntimeError("Dashboard event loop is running outside the async bridge.")

            coro = factory()
            try:
                task = loop.create_task(coro)
            except BaseException:
                # Scheduling did not transfer ownership to a task.
                coro.close()
                raise
            try:
                return loop.run_until_complete(task)
            except BaseException:
                if not task.done():
                    # Dispatch was interrupted after scheduling. Finish cancellation
                    # on this same loop before another caller can reuse resources.
                    task.cancel()
                    loop.run_until_complete(asyncio.gather(task, return_exceptions=True))
                raise
        finally:
            state.active = False


# Display order and indicators follow the standalone dashboard's conventions.

PRIORITY_ORDER = ["critical", "high", "medium", "low"]
CATEGORY_ORDER = ["billing", "technical", "complaint", "feature_request", "general"]
SENTIMENT_ORDER = ["angry", "negative", "neutral", "positive"]
PRIORITY_ICON = {"low": "🟢", "medium": "🟡", "high": "🟠", "critical": "🔴"}
SENTIMENT_ICON = {"positive": "😊", "neutral": "😐", "negative": "😟", "angry": "😡"}
REQUEST_COLUMNS = ["id", "from_name", "subject", "priority", "category", "sentiment", "summary"]


def label(value: str) -> str:
    return value.replace("_", " ").title()


def domain_order(field: str, preferred: list[str]) -> list[str]:
    """Include future supported schema values without dropping existing labels."""
    supported = get_args(TriageOutput.model_fields[field].annotation)
    return preferred + [value for value in supported if value not in preferred]


def load_overview() -> OverviewResponse | None:
    """Read a SQL-validated aggregate with optional Redis caching."""
    async def _go():
        async with SessionLocal() as session:
            svc = OverviewService(
                TicketRepository(session),
                TriageCacheRepository(redis_client),
                redis_client,
                AnalysisRepository(session),
            )
            return await svc.get_overview()
    return run_async(_go)


def recompute_overview() -> OverviewResponse:
    """Recompute and overwrite the cached aggregate."""
    async def _go():
        async with SessionLocal() as session:
            svc = OverviewService(
                TicketRepository(session),
                TriageCacheRepository(redis_client),
                redis_client,
                AnalysisRepository(session),
            )
            return await svc.refresh_overview()
    return run_async(_go)


def load_requests() -> DashboardData:
    async def _go():
        async with SessionLocal() as session:
            return await DashboardService(
                TicketRepository(session), TriageCacheRepository(redis_client), AnalysisRepository(session)
            ).load()
    return run_async(_go)


def ordered_df(counts: dict, order: list[str], col_label: str) -> pd.DataFrame:
    keys = order + sorted(key for key in counts if key not in order)
    return pd.DataFrame(
        [{col_label: label(key), "Requests": counts.get(key, 0)} for key in keys]
    ).set_index(col_label)


def filter_requests(
    rows: list[dict], search: str, priorities: list[str],
    categories: list[str], sentiments: list[str],
) -> list[dict]:
    query = search.strip().casefold()
    return [
        row for row in rows
        if (not priorities or row["priority"] in priorities)
        and (not categories or row["category"] in categories)
        and (not sentiments or row["sentiment"] in sentiments)
        and (not query or query in " ".join(
            str(row.get(key) or "") for key in ("id", "from_name", "subject", "summary")
        ).casefold())
    ]


# Header and responsive spacing mirror the standalone interface.
st.title(APP_NAME)
big_caption(APP_DESCRIPTION)
st.subheader("Support Intelligence Dashboard")
big_caption(
    "Explore PostgreSQL support requests and their durable AI analysis. "
    "Counts, charts, and request results use the same data loaded on this page."
)
st.markdown(
    """
    <style>
    @media (max-width: 768px) {
        div[data-testid="stColumn"], div[data-testid="column"] {
            width: 100% !important;
            min-width: 100% !important;
            flex: 1 1 100% !important;
        }
        [data-testid="stMetric"] { padding: 0.5rem 0 !important; }
    }
    </style>
    """,
    unsafe_allow_html=True,
)

with st.sidebar:
    render_sidebar_branding()
st.caption("Local development only. Support Intelligence shows global data, not tenant-scoped analytics.")
section = st.selectbox("Dashboard view", ["Support Intelligence", "CSV Imports"], key="dashboard_view")
if section == "CSV Imports":
    from csv_import_ui import render_csv_imports
    render_csv_imports()
else:
    with st.sidebar:
        st.header("Dashboard Controls")
        if st.button("Refresh Overview", type="primary"):
            try:
                with st.spinner("Updating support intelligence…"):
                    recompute_overview()
            except Exception:
                st.error("Unable to refresh the overview. Check PostgreSQL and ensure the Stage 3.1 migrations have been applied.")
            else:
                st.success("Overview updated.")
                st.rerun()

    try:
        data = load_requests()
        try:
            cached_overview = load_overview()
        except ValidationError:
            cached_overview = None
    except Exception:
        st.error("Unable to load support requests. Check PostgreSQL and ensure the Stage 3.1 migrations have been applied.")
        st.stop()

    overview = data.overview
    analyzed = data.analyzed_requests
    if cached_overview is None:
        st.info(
            "No valid saved overview is available. Current request results are shown below. "
            "Use Refresh Overview to create the saved aggregate; this does not run AI analysis."
        )
    elif cached_overview != overview:
        st.caption(
            "The saved overview differs from the current request results. Current counts are "
            "shown below; Refresh Overview updates the saved aggregate."
        )

    # Every priority counter comes from validated results joined to existing requests.
    col1, col2, col3, col4, col5 = st.columns(5)
    col1.metric("Total Requests", overview.total_tickets)
    for column, priority in zip((col2, col3, col4, col5), PRIORITY_ORDER):
        column.metric(f"{PRIORITY_ICON[priority]} {label(priority)}", overview.by_priority.get(priority, 0))
    st.caption(
        f"{len(analyzed)} of {overview.total_tickets} requests analyzed. "
        "Only validated, current PostgreSQL analyses are counted. "
        "Redis expiration does not remove completed results."
    )

    st.divider()
    st.subheader("Detailed Request Analysis")
    c1, c2, c3 = st.columns(3)
    for column, title, field, counts, order in (
        (c1, "By Priority", "Priority", overview.by_priority, PRIORITY_ORDER),
        (c2, "By Category", "Category", overview.by_category, domain_order("category", CATEGORY_ORDER)),
        (c3, "By Sentiment", "Sentiment", overview.by_sentiment, domain_order("sentiment", SENTIMENT_ORDER)),
    ):
        with column:
            st.markdown(f"**{title}**")
            st.bar_chart(ordered_df(counts, order, field), sort=False, height=280)

    st.divider()
    view = st.radio(
        "Request view", ["Analyzed Requests", "All Requests"], horizontal=True,
        help="All Requests also includes stored requests without a current durable analysis.",
    )
    st.subheader(view)
    applied_filters = st.session_state.get("support_applied_filters", ("", (), (), ()))
    with st.form("support_filters", enter_to_submit=False):
        search = st.text_input(
            "Search requests", value=applied_filters[0], key="support_search",
            placeholder="Search request ID, sender, subject, or summary",
        )
        f1, f2, f3 = st.columns(3)
        with f1:
            priorities = st.multiselect(
                "Priority", PRIORITY_ORDER, default=list(applied_filters[1]),
                format_func=label, key="support_priorities",
            )
        with f2:
            categories = st.multiselect(
                "Category", domain_order("category", CATEGORY_ORDER),
                default=list(applied_filters[2]), format_func=label, key="support_categories",
            )
        with f3:
            sentiments = st.multiselect(
                "Sentiment", domain_order("sentiment", SENTIMENT_ORDER),
                default=list(applied_filters[3]), format_func=label, key="support_sentiments",
            )
        apply_filters = st.form_submit_button("Apply Filters")

    if apply_filters:
        applied_filters = (search, tuple(priorities), tuple(categories), tuple(sentiments))
        st.session_state["support_applied_filters"] = applied_filters

    rows = filter_requests(
        analyzed if view == "Analyzed Requests" else data.requests,
        *applied_filters,
    )
    st.caption(
        f"Showing {len(rows)} matching requests. All Requests includes unanalyzed requests "
        "with dashes for unavailable analysis. Filters affect this table and CSV, not the charts."
    )
    if not rows:
        st.info(
            "No requests match this view. Try clearing the filters or choosing All Requests. "
            "Analysis may be pending, failed, or no longer match the current input or pipeline."
        )

    display_rows = []
    for row in rows:
        display_rows.append({
            "Request ID": row["id"],
            "From / Sender": row["from_name"],
            "Subject": row["subject"],
            "Priority": f"{PRIORITY_ICON.get(row['priority'], '')} {label(row['priority'])}" if row["priority"] else "—",
            "Category": label(row["category"]) if row["category"] else "—",
            "Sentiment": f"{SENTIMENT_ICON.get(row['sentiment'], '')} {label(row['sentiment'])}" if row["sentiment"] else "—",
            "Summary": row["summary"] or "—",
        })

    st.dataframe(
        pd.DataFrame(display_rows, columns=[
            "Request ID", "From / Sender", "Subject", "Priority", "Category", "Sentiment", "Summary"
        ]),
        width="stretch", height=420, hide_index=True,
        column_config={
            "Request ID": st.column_config.TextColumn("Request ID", width=120),
            "From / Sender": st.column_config.TextColumn("From / Sender", width=160),
            "Subject": st.column_config.TextColumn("Subject", width=260),
            "Priority": st.column_config.TextColumn("Priority", width=120),
            "Category": st.column_config.TextColumn("Category", width=150),
            "Sentiment": st.column_config.TextColumn("Sentiment", width=130),
            "Summary": st.column_config.TextColumn("Summary", width=400),
        },
    )

    # Keep full text and raw labels in CSV; never export unanalyzed rows as analysis.
    export_rows = [row for row in rows if row["priority"] is not None]
    st.download_button(
        "Download Analyzed Requests (CSV)",
        data=pd.DataFrame(export_rows, columns=REQUEST_COLUMNS).to_csv(index=False).encode("utf-8"),
        file_name="resolveiq_analyzed_requests.csv", mime="text/csv",
        disabled=not export_rows,
    )
    st.caption("CSV includes full analyzed request text for the seven displayed fields, matching the current search and filters.")

    st.divider()
    with st.expander("Architecture Notes — How ResolveIQ Works", expanded=False):
        st.markdown(f"""
    | Layer | Technology | Role |
    |---|---|---|
    | Durable storage | PostgreSQL 16 + async SQLAlchemy | Stores raw requests, one current compact analysis, and processing status with retry metadata. |
    | Analysis cache | Redis · `triage:ticket:{{id}}` | Caches classifications for {TRIAGE_TTL.days} days, checked against SQL versions; misses fall back to PostgreSQL. |
    | Saved overview | Redis · `triage:overview` | Caches SQL-derived counts for {int(OVERVIEW_TTL.total_seconds() // 3600)} hours; version checks reject stale aggregates. |
    | Backend API | FastAPI + Uvicorn | Exposes request creation, listing, analysis, and overview endpoints. |
    | AI classification | Groq + LangChain | Classifies priority, category, sentiment, summary, and tags. |
    | Validation | Pydantic | Validates structured AI output and cached classification results. |
    | Connected dashboard | Streamlit + pandas | Reads PostgreSQL and Redis directly; charts and tables share a current request snapshot. |

    **Processing flow**
    ```text
    Support request -> PostgreSQL (raw request + pending state) -> commit
        -> FastAPI or an explicit analysis script
        -> Groq primary: {PRIMARY_MODEL}
             -> Transient failures share three retries with jitter up to {' / '.join(str(delay) + 's' for delay in RETRY_DELAYS_SECONDS)} and respect Retry-After
             -> Only a model-specific rejection allows one switch to {FALLBACK_MODEL}
        -> Pydantic-validated output -> PostgreSQL analysis + completed state -> commit
        -> optional Redis classification cache
        -> Streamlit joins results to PostgreSQL request IDs -> charts / table / CSV
    ```

    AI analysis is permanently stored in PostgreSQL; Redis is a disposable cache.
    The Support Intelligence dashboard does not communicate through FastAPI and never runs AI classification.
The separate CSV Imports view uses authenticated FastAPI GET endpoints.
    Its displayed totals use current durable analyses on each page interaction, including
    when Redis is unavailable or entries expire. Redis reads use bounded batches of known
    request IDs without scanning the keyspace. No cache miss invokes Groq.
    The overview checks SQL version metadata before accepting cached counts; Refresh Overview
    rebuilds it from PostgreSQL without classification. The standalone demo remains session-only.
        """)

st.caption("ResolveIQ · Powered by Groq · FastAPI · PostgreSQL · Redis · Streamlit")
