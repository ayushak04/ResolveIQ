"""Offline dashboard regression tests; no live database, Redis, or Groq calls."""

import asyncio
import io
import os
from collections import Counter
from contextlib import contextmanager, redirect_stderr
from datetime import datetime, timezone
from pathlib import Path
import unittest
from unittest.mock import AsyncMock, Mock, patch

import pandas as pd
import streamlit as st
from streamlit.testing.v1 import AppTest

# Process-local placeholders only; never read or rewrite the user's .env.
os.environ.setdefault("GROQ_API_KEY", "offline-test-placeholder")
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://placeholder:placeholder@localhost:55432/placeholder")
os.environ.setdefault("REDIS_URL", "redis://localhost:6379/0")

from dtos.llm import TriageOutput
from dtos.response import OverviewResponse
from models.ticket import Ticket
from repositories.ticket_repository import TicketRepository
from repositories.triage_cache_repository import READ_BATCH_SIZE, TriageCacheRepository, _key
from services.dashboard_service import DashboardService
from services.overview_service import OverviewService
from repositories.analysis_repository import AnalysisRepository
from tests.helpers import MemoryRedis, MemoryAnalysisRepository


ROOT = Path(__file__).resolve().parents[1]


def requests(count):
    return [Ticket(
        id=f"ticket_{index:03d}", from_name=f"Sender {index}",
        subject=f"Stored request {index}", body=f"Stored body {index}",
        from_email=f"sender{index}@example.com", created_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
    ) for index in range(1, count + 1)]


def analysis(priority="high", category="technical", sentiment="neutral", summary="Stored analysis"):
    return TriageOutput(priority=priority, category=category, sentiment=sentiment, summary=summary, tags=["offline-test"])


class DashboardDataTests(unittest.IsolatedAsyncioTestCase):
    async def load_data(self, tickets, analyses):
        repo = Mock(count=AsyncMock(return_value=len(tickets)), list_all=AsyncMock(return_value=tickets))
        durable = MemoryAnalysisRepository(tickets, analyses)
        redis = MemoryRedis(analyses, durable.versions)
        data = await DashboardService(repo, TriageCacheRepository(redis), durable).load()
        repo.count.assert_awaited_once()
        if tickets:
            repo.list_all.assert_awaited_once_with(limit=len(tickets), offset=0)
        else:
            repo.list_all.assert_not_called()
        redis.set.assert_not_called()
        return data, redis

    async def test_empty_database(self):
        data, redis = await self.load_data([], {})
        self.assertEqual(data.overview.total_tickets, 0)
        self.assertEqual(data.analyzed_requests, [])
        self.assertEqual(data.overview.by_priority, {})
        redis.mget.assert_not_called()

    async def test_no_analyzed_requests_never_defaults_to_low(self):
        data, _ = await self.load_data(requests(300), {})
        self.assertEqual(data.overview.total_tickets, 300)
        self.assertEqual(data.overview.by_priority.get("low", 0), 0)
        self.assertEqual(data.analyzed_requests, [])
        self.assertTrue(all(row["priority"] is None and row["summary"] is None for row in data.requests))

    async def test_sparse_results_stay_associated_with_request_ids(self):
        data, _ = await self.load_data(requests(300), {
            "ticket_003": analysis("high", "billing", "negative", "Summary for 003"),
            "ticket_298": analysis("critical", "technical", "angry", "Summary for 298"),
            "ticket_999": analysis("low"),  # Orphan cache entry must not affect counts.
        })
        self.assertEqual(data.overview.by_priority, {"high": 1, "critical": 1})
        self.assertEqual(data.overview.by_category, {"billing": 1, "technical": 1})
        self.assertEqual(data.overview.by_sentiment, {"negative": 1, "angry": 1})
        self.assertEqual({row["id"]: row["summary"] for row in data.analyzed_requests}, {
            "ticket_003": "Summary for 003", "ticket_298": "Summary for 298",
        })

    async def test_all_requests_analyzed(self):
        priorities = ["critical", "high", "medium", "low"]
        values = {ticket.id: analysis(priorities[index % 4]) for index, ticket in enumerate(requests(300))}
        data, _ = await self.load_data(requests(300), values)
        self.assertEqual(len(data.analyzed_requests), 300)
        self.assertEqual(data.overview.by_priority, dict.fromkeys(priorities, 75))
        self.assertEqual(sum(data.overview.by_category.values()), 300)
        self.assertEqual(sum(data.overview.by_sentiment.values()), 300)

    async def test_expired_and_invalid_entries_are_unavailable(self):
        tickets = requests(3)
        repo = Mock(count=AsyncMock(return_value=3), list_all=AsyncMock(return_value=tickets))
        durable = MemoryAnalysisRepository(tickets, {"ticket_001": analysis(), "ticket_002": analysis()})
        redis = MemoryRedis({"ticket_001": analysis(), "ticket_002": "invalid-payload-sentinel"}, durable.versions)
        service = DashboardService(repo, TriageCacheRepository(redis), durable)
        with self.assertLogs("repositories.triage_cache_repository", level="WARNING") as logs:
            first = await service.load()
        self.assertEqual(len(first.analyzed_requests), 2)
        self.assertNotIn("invalid-payload-sentinel", " ".join(logs.output))
        redis.values.clear()
        second = await service.load()
        self.assertEqual(len(second.analyzed_requests), 2)
        self.assertEqual(second.overview.by_priority, {"high": 2})

    async def test_redis_reads_are_bounded_and_do_not_scan(self):
        data, redis = await self.load_data(requests(1201), {ticket.id: analysis("low") for ticket in requests(1201)})
        self.assertEqual(redis.mget.await_count, 3)
        self.assertTrue(all(len(call.args) <= READ_BATCH_SIZE for call in redis.mget.await_args_list))
        self.assertEqual(len(data.analyzed_requests), 1201)

    async def test_cache_timeouts_preserve_dashboard_and_overview_sql_results(self):
        tickets = requests(2)
        durable = MemoryAnalysisRepository(tickets, {tickets[0].id: analysis("high")})
        repo = Mock(count=AsyncMock(return_value=2), list_all=AsyncMock(return_value=tickets))
        redis = MemoryRedis()
        cancelled = []

        async def unresponsive(*args, **kwargs):
            try:
                await asyncio.Future()
            finally:
                cancelled.append(True)

        for operation in (redis.mget, redis.get, redis.set):
            operation.side_effect = unresponsive
        cache = TriageCacheRepository(redis)
        with patch("services.cache_policy.CACHE_TIMEOUT_SECONDS", 0.01):
            with self.assertLogs(level="WARNING") as logs:
                data = await DashboardService(repo, cache, durable).load()
                overview = await OverviewService(repo, cache, redis, durable).get_overview()
        self.assertEqual(overview, data.overview)
        self.assertEqual(data.overview.by_priority, {"high": 1})
        self.assertEqual(data.overview.total_tickets, 2)
        self.assertIsNone(data.requests[1]["priority"])
        redis.mget.assert_awaited_once()
        redis.get.assert_awaited_once()
        redis.set.assert_awaited_once()
        self.assertEqual(len(cancelled), 3)
        self.assertTrue(all("TimeoutError" in message for message in logs.output))


class DashboardUITests(unittest.TestCase):
    @contextmanager
    def dashboard(self, count, values, cached=None):
        tickets = requests(count)
        durable = MemoryAnalysisRepository(tickets, values)
        redis = MemoryRedis(values, durable.versions)
        with (
            patch.object(AnalysisRepository, "get_versions", durable.get_versions),
            patch.object(AnalysisRepository, "get_many", durable.get_many),
            patch.object(TicketRepository, "count", AsyncMock(return_value=count)),
            patch.object(TicketRepository, "list_all", AsyncMock(return_value=tickets)),
            patch("db.redis_client.redis_client", redis),
            patch.object(OverviewService, "get_overview", AsyncMock(return_value=cached)),
            patch.object(OverviewService, "refresh_overview", AsyncMock(return_value=cached)) as refresh,
            patch("services.triage_service.ChatGroq", side_effect=AssertionError("Unexpected AI initialization")),
            patch("streamlit.download_button", wraps=st.download_button) as download,
            patch("streamlit.bar_chart", wraps=st.bar_chart) as charts,
            patch("streamlit.expander", wraps=st.expander) as expander,
        ):
            app = AppTest.from_file(str(ROOT / "dashboard.py"), default_timeout=30).run()
            self.assertEqual(len(app.exception), 0, [error.value for error in app.exception])
            yield app, redis, download, charts, refresh, expander
            self.assertEqual(len(app.exception), 0, [error.value for error in app.exception])

    def assert_metrics(self, app, expected):
        self.assertEqual([int(metric.value) for metric in app.metric], expected)
        self.assertEqual([metric.label for metric in app.metric], [
            "Total Requests", "🔴 Critical", "🟠 High", "🟡 Medium", "🟢 Low",
        ])

    def test_zero_analyzed_with_missing_overview_still_renders_every_section(self):
        with self.dashboard(300, {}) as (app, _, download, charts, _, expander):
            self.assert_metrics(app, [300, 0, 0, 0, 0])
            self.assertTrue(any("0 of 300 requests analyzed" in caption.value for caption in app.caption))
            self.assertTrue(any("No valid saved overview" in info.value for info in app.info))
            self.assertEqual(charts.call_count, 3)
            self.assertTrue(all(call.args[0]["Requests"].sum() == 0 for call in charts.call_args_list))
            self.assertEqual(len(app.dataframe), 1)
            self.assertTrue(app.dataframe[0].value.empty)
            self.assertTrue(download.call_args.kwargs["disabled"])
            expander.assert_called_once_with("Architecture Notes — How ResolveIQ Works", expanded=False)
            text = "\n".join(markdown.value for markdown in app.markdown)
            for fragment in ("openai/gpt-oss-120b", "openai/gpt-oss-20b", "1s / 2s / 4s", "permanently stored in PostgreSQL", "does not communicate through FastAPI", "Pydantic", "triage:ticket:{id}"):
                self.assertIn(fragment, text)
            self.assertIn("ResolveIQ · Powered by Groq · FastAPI · PostgreSQL · Redis · Streamlit", [caption.value for caption in app.caption])

    def test_empty_database_renders_zero_metrics(self):
        with self.dashboard(0, {}) as (app, redis, _, _, _, _):
            self.assert_metrics(app, [0, 0, 0, 0, 0])
            redis.mget.assert_not_called()

    def test_load_failure_preserves_safe_error_and_stops_rendering(self):
        with self.dashboard(1, {}) as (app, _, _, _, _, _):
            stderr = io.StringIO()
            with (
                patch.object(TicketRepository, "count", AsyncMock(side_effect=RuntimeError("PRIVATE_FAILURE"))),
                redirect_stderr(stderr),
            ):
                app.run()
            self.assertEqual([error.value for error in app.error], [
                "Unable to load support requests. Check PostgreSQL and ensure the Stage 3.1 migrations have been applied."
            ])
            self.assertEqual(len(app.metric), 0)
            self.assertEqual(len(app.dataframe), 0)
            self.assertNotIn("PRIVATE_FAILURE", stderr.getvalue())
            self.assertNotIn("Support Intelligence diagnostic:", stderr.getvalue())

    def test_partial_analysis_counts_charts_and_full_csv_agree(self):
        values = {
            "ticket_003": analysis("high", "billing", "negative", "Full summary for 003 " + "x" * 120),
            "ticket_017": analysis("medium", "complaint", "positive", "Summary for 017"),
            "ticket_298": analysis("critical", "technical", "angry", "Summary for 298"),
        }
        stale = OverviewResponse(total_tickets=300, by_priority={"low": 300}, by_category={}, by_sentiment={})
        with self.dashboard(300, values, stale) as (app, _, download, charts, _, _):
            self.assert_metrics(app, [300, 1, 1, 1, 0])
            self.assertEqual(len(app.dataframe[0].value), 3)
            priority, category, sentiment = [call.args[0] for call in charts.call_args_list]
            self.assertEqual(priority.index.tolist(), ["Critical", "High", "Medium", "Low"])
            self.assertEqual(priority["Requests"].tolist(), [1, 1, 1, 0])
            self.assertEqual(category["Requests"].to_dict(), {"Billing":1, "Technical":1, "Complaint":1, "Feature Request":0, "General":0})
            self.assertEqual(sentiment["Requests"].to_dict(), {"Angry":1, "Negative":1, "Neutral":0, "Positive":1})
            csv = pd.read_csv(io.BytesIO(download.call_args.kwargs["data"]))
            self.assertEqual(csv["id"].tolist(), list(values))
            self.assertEqual(csv.loc[csv["id"] == "ticket_003", "summary"].item(), values["ticket_003"].summary)
            self.assertEqual(csv["priority"].tolist(), ["high", "medium", "critical"])
            self.assertTrue(any("saved overview differs" in caption.value for caption in app.caption))

    def test_all_analyzed(self):
        values = {ticket.id: analysis(["critical", "high", "medium", "low"][index % 4]) for index, ticket in enumerate(requests(8))}
        with self.dashboard(8, values) as (app, _, download, _, _, _):
            self.assert_metrics(app, [8, 2, 2, 2, 2])
            self.assertEqual(len(app.dataframe[0].value), 8)
            self.assertEqual(len(pd.read_csv(io.BytesIO(download.call_args.kwargs["data"]))), 8)

    def test_all_requests_missing_labels_and_analyzed_only_export(self):
        with self.dashboard(3, {"ticket_002": analysis()}) as (app, _, download, _, _, _):
            app.radio[0].set_value("All Requests").run()
            table = app.dataframe[0].value.set_index("Request ID")
            self.assertEqual(len(table), 3)
            self.assertEqual(table.loc["ticket_001", "Priority"], "—")
            self.assertEqual(table.loc["ticket_003", "Category"], "—")
            self.assertEqual(pd.read_csv(io.BytesIO(download.call_args.kwargs["data"]))["id"].tolist(), ["ticket_002"])

    def test_search_and_three_classification_filters(self):
        values = {
            "ticket_001": analysis("high", "technical", "negative", "Login needs attention"),
            "ticket_002": analysis("low", "billing", "neutral", "Invoice question"),
            "ticket_003": analysis("high", "technical", "angry", "Login blocked"),
        }
        with self.dashboard(4, values) as (app, _, download, _, _, _):
            app.multiselect[0].set_value(["high"])
            app.multiselect[1].set_value(["technical"])
            app.multiselect[2].set_value(["negative"])
            app.text_input[0].input("LOGIN")
            next(button for button in app.button if button.label == "Apply Filters").click().run()
            self.assertEqual(app.dataframe[0].value["Request ID"].tolist(), ["ticket_001"])
            self.assertEqual(pd.read_csv(io.BytesIO(download.call_args.kwargs["data"]))["id"].tolist(), ["ticket_001"])
            self.assert_metrics(app, [4, 0, 2, 0, 1])
            app.text_input[0].input("no matching request")
            next(button for button in app.button if button.label == "Apply Filters").click().run()
            self.assertTrue(app.dataframe[0].value.empty)
            self.assertTrue(download.call_args.kwargs["disabled"])

    def test_filter_form_batches_edits_before_one_apply_load(self):
        values = {
            "ticket_001": analysis("high", "billing", "angry", "Account billing issue"),
            "ticket_002": analysis("high", "complaint", "angry", "Account complaint"),
            "ticket_003": analysis("high", "technical", "angry", "Account technical issue"),
            "ticket_004": analysis("low", "billing", "angry", "Account question"),
            "ticket_005": analysis("high", "billing", "neutral", "Account invoice"),
        }
        with self.dashboard(6, values) as (app, redis, download, charts, _, _):
            form = app.get("form")[0]
            self.assertFalse(form.proto.form.enter_to_submit)
            self.assertFalse(form.proto.form.clear_on_submit)
            for widget in [app.text_input[0], *app.multiselect]:
                self.assertEqual(widget.proto.form_id, "support_filters")
            original_table = app.dataframe[0].value.copy()
            original_csv = download.call_args.kwargs["data"]
            original_metrics = [metric.value for metric in app.metric]
            original_charts = [call.args[0].copy() for call in charts.call_args_list]
            with (
                patch.object(TicketRepository, "count", AsyncMock(return_value=6)) as count,
                patch.object(OverviewService, "get_overview", AsyncMock(return_value=None)) as overview,
            ):
                edits = [(app.multiselect[0], ["high"]),
                         (app.multiselect[1], ["billing", "complaint"]),
                         (app.multiselect[2], ["angry"]),
                         (app.text_input[0], "ACCOUNT")]
                for widget, value in edits:
                    widget.set_value(value)
                    count.assert_not_awaited()
                    overview.assert_not_awaited()
                    pd.testing.assert_frame_equal(app.dataframe[0].value, original_table)
                    self.assertEqual(download.call_args.kwargs["data"], original_csv)
                next(button for button in app.button if button.label == "Apply Filters").click().run()
                count.assert_awaited_once()
                overview.assert_awaited_once()
            self.assertEqual(app.dataframe[0].value["Request ID"].tolist(), ["ticket_001", "ticket_002"])
            self.assertEqual(pd.read_csv(io.BytesIO(download.call_args.kwargs["data"]))["id"].tolist(),
                             ["ticket_001", "ticket_002"])
            self.assertEqual([metric.value for metric in app.metric], original_metrics)
            for before, call in zip(original_charts, charts.call_args_list[-3:]):
                pd.testing.assert_frame_equal(before, call.args[0])
            redis.delete.assert_not_called()

    def test_unsubmitted_edits_do_not_replace_applied_filters_on_other_reruns(self):
        values = {"ticket_001": analysis("high"), "ticket_002": analysis("low")}
        with self.dashboard(3, values) as (app, _, download, _, _, _):
            app.multiselect[0].set_value(["high"])
            next(button for button in app.button if button.label == "Apply Filters").click().run()
            applied = app.session_state["support_applied_filters"]
            app.multiselect[0].set_value(["low"])
            app.text_input[0].set_value("no match")
            app.radio[0].set_value("All Requests").run()
            self.assertEqual(app.session_state["support_applied_filters"], applied)
            self.assertEqual(app.dataframe[0].value["Request ID"].tolist(), ["ticket_001"])
            self.assertEqual(pd.read_csv(io.BytesIO(download.call_args.kwargs["data"]))["id"].tolist(),
                             ["ticket_001"])

    def test_empty_filter_submission_restores_default_results_and_export(self):
        values = {"ticket_001": analysis("high"), "ticket_002": analysis("low")}
        with self.dashboard(3, values) as (app, _, download, _, _, _):
            app.multiselect[0].set_value(["high"])
            app.multiselect[1].set_value(["technical"])
            app.multiselect[2].set_value(["neutral"])
            app.text_input[0].set_value("Stored request 1")
            next(button for button in app.button if button.label == "Apply Filters").click().run()
            for widget in app.multiselect:
                widget.set_value([])
            app.text_input[0].set_value("")
            next(button for button in app.button if button.label == "Apply Filters").click().run()
            self.assertEqual(app.session_state["support_applied_filters"], ("", (), (), ()))
            self.assertEqual(len(app.dataframe[0].value), 2)
            app.radio[0].set_value("All Requests").run()
            self.assertEqual(len(app.dataframe[0].value), 3)
            self.assertEqual(len(pd.read_csv(io.BytesIO(download.call_args.kwargs["data"]))), 2)

    def test_applied_filters_restore_after_csv_navigation(self):
        values = {"ticket_001": analysis("high"), "ticket_002": analysis("low")}
        with self.dashboard(3, values) as (app, _, _, _, _, _):
            app.multiselect[0].set_value(["high"])
            next(button for button in app.button if button.label == "Apply Filters").click().run()
            with patch("csv_import_ui.render_csv_imports") as render_csv:
                app.selectbox(key="dashboard_view").set_value("CSV Imports").run()
                render_csv.assert_called_once()
            app.selectbox(key="dashboard_view").set_value("Support Intelligence").run()
            self.assertEqual(app.multiselect[0].value, ["high"])
            self.assertEqual(app.dataframe[0].value["Request ID"].tolist(), ["ticket_001"])

    def test_failed_loading_does_not_commit_new_filter_submission(self):
        values = {"ticket_001": analysis("high"), "ticket_002": analysis("low")}
        with self.dashboard(3, values) as (app, _, _, _, _, _):
            app.multiselect[0].set_value(["high"])
            next(button for button in app.button if button.label == "Apply Filters").click().run()
            applied = app.session_state["support_applied_filters"]
            app.multiselect[0].set_value(["low"])
            with patch.object(TicketRepository, "count", AsyncMock(side_effect=RuntimeError("PRIVATE_FAILURE"))):
                next(button for button in app.button if button.label == "Apply Filters").click().run()
            self.assertEqual(app.session_state["support_applied_filters"], applied)
            self.assertEqual(len(app.dataframe), 0)
            self.assertEqual(len(app.error), 1)
            app.run()
            self.assertEqual(app.session_state["support_applied_filters"], applied)
            self.assertEqual(app.dataframe[0].value["Request ID"].tolist(), ["ticket_001"])

    def test_cache_expiry_preserves_durable_analysis_on_next_interaction(self):
        with self.dashboard(3, {"ticket_001": analysis("critical"), "ticket_003": analysis("low")}) as (app, redis, download, _, _, _):
            redis.values.pop(_key("ticket_001"))
            app.run()
            self.assert_metrics(app, [3, 1, 0, 0, 1])
            self.assertEqual(app.dataframe[0].value["Request ID"].tolist(), ["ticket_001", "ticket_003"])
            self.assertEqual(pd.read_csv(io.BytesIO(download.call_args.kwargs["data"]))["id"].tolist(), ["ticket_001", "ticket_003"])

    def test_refresh_overview_remains_explicit_and_works(self):
        with self.dashboard(1, {"ticket_001": analysis()}) as (app, _, _, _, refresh, _):
            refresh.assert_not_called()
            next(button for button in app.button if button.label == "Refresh Overview").click().run()
            refresh.assert_awaited_once()
            self.assert_metrics(app, [1, 0, 1, 0, 0])


if __name__ == "__main__":
    unittest.main()
