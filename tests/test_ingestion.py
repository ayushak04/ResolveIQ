"""Pure intake validation and deterministic service tests; no service connections."""
from contextlib import asynccontextmanager
from datetime import datetime, timezone
import json
import unittest
from unittest.mock import AsyncMock, Mock, patch

from pydantic import ValidationError

from dtos.ingestion import IngestionContext, TicketIntake
from models.ingestion import TicketIngestion
from services.ingestion_service import IngestionService

UTC_OVERFLOWS = ("0001-01-01T00:00:00+01:00", "9999-12-31T23:59:59-01:00")
UTC_LIMITS = ("0001-01-01T01:00:00+01:00", "9999-12-31T22:59:59.999999-01:00")


def intake(**changes):
    return TicketIntake(**dict(dict(subject="Support question", body="Customer-supplied text",
        from_name="Test sender", from_email="sender@example.com"), **changes))


def context(**changes):
    return IngestionContext(**dict(dict(source="api", idempotency_key="stable-retry"), **changes))


class IntakeValidationTests(unittest.TestCase):
    def test_valid_normalization_and_optional_defaults(self):
        value = intake(subject="  Question  ", body="\n Details \n", from_name=" Sender ",
            from_email=" sender@EXAMPLE.COM ", external_id=" ext-1 ")
        self.assertEqual((value.subject,value.body,value.from_name,value.from_email,value.external_id),
            ("Question","Details","Sender","sender@example.com","ext-1"))
        self.assertIsNone(intake().occurred_at)
        self.assertIsNone(intake().external_id)

    def test_all_required_fields_reject_missing_values(self):
        raw = intake().model_dump()
        for field in ("subject","body","from_name","from_email"):
            with self.subTest(field=field):
                missing = dict(raw); missing.pop(field)
                with self.assertRaises(ValidationError): TicketIntake(**missing)

    def test_required_text_rejects_blank_null_and_nonstring(self):
        for field in ("subject","body","from_name"):
            for value in ("", " \n\t ", None, 123, True):
                with self.subTest(field=field,value=value):
                    with self.assertRaises(ValidationError): intake(**{field:value})

    def test_email_rejects_missing_invalid_and_oversized(self):
        for value in (None,"", " ","not-an-email", "x"*301+"@example.com"):
            with self.subTest(value=value):
                with self.assertRaises(ValidationError): intake(from_email=value)

    def test_field_limits_reject_without_truncation(self):
        for field,limit in (("subject",500),("body",50_000),("from_name",200),("external_id",128)):
            with self.subTest(field=field):
                self.assertEqual(len(getattr(intake(**{field:"x"*limit}),field)),limit)
                with self.assertRaises(ValidationError): intake(**{field:"x"*(limit+1)})

    def test_prohibited_client_fields_rejected(self):
        for field in ("id","ticket_id","source","origin","idempotency_key","received_at",
                      "payload_hash","priority","category","sentiment","summary","tags",
                      "triage","status","processing_status","model_identifier","created_at"):
            with self.subTest(field=field):
                with self.assertRaises(ValidationError): intake(**{field:"untrusted"})

    def test_utc_timestamp_normalization(self):
        expected = datetime(2026,1,1,tzinfo=timezone.utc)
        self.assertEqual(intake(occurred_at="2026-01-01T05:30:00+05:30").occurred_at,expected)
        self.assertEqual(intake(occurred_at=expected).occurred_at,expected)

    def test_utc_overflow_is_a_field_validation_error(self):
        just_outside = ("0001-01-01T00:59:59.999999+01:00", "9999-12-31T23:00:00-01:00")
        for text in UTC_OVERFLOWS + just_outside:
            for value in (text, datetime.fromisoformat(text)):
                with self.subTest(value=value):
                    with self.assertRaises(ValidationError) as raised:
                        intake(occurred_at=value)
                    error, = raised.exception.errors()
                    self.assertEqual(error["loc"], ("occurred_at",))
                    self.assertEqual(error["msg"], "Value error, Timestamp is outside the supported UTC range")

    def test_utc_limits_and_explicit_null_are_preserved(self):
        for text, expected in zip(UTC_LIMITS, (datetime.min, datetime.max)):
            with self.subTest(value=text):
                actual = intake(occurred_at=text).occurred_at
                self.assertIs(actual.tzinfo, timezone.utc)
                self.assertEqual(actual, expected.replace(tzinfo=timezone.utc))
        self.assertEqual(intake(occurred_at=None).model_dump(mode="json"), intake().model_dump(mode="json"))

    def test_invalid_or_naive_timestamps_rejected(self):
        for value in ("invalid","2026-01-01T00:00:00",datetime(2026,1,1),123,True,
                      "123","1700000000.0","2026-02-30T00:00:00Z"):
            with self.subTest(value=str(value)):
                with self.assertRaises(ValidationError): intake(occurred_at=value)

    def test_optional_external_id_nonblank_if_provided(self):
        self.assertIsNone(intake(external_id=None).external_id)
        for value in ("", " \t", 1):
            with self.assertRaises(ValidationError): intake(external_id=value)

    def test_trusted_context_scope_limits_and_stable_key(self):
        self.assertEqual(context().origin,"local")
        self.assertEqual(context(origin=" client-a ",idempotency_key=" retry ").idempotency_key,"retry")
        for values in ({"source":"email"},{"source":None},{"origin":" "},{"origin":"x"*65},
                       {"idempotency_key":" "},{"idempotency_key":"x"*129},{"status":"pending"}):
            with self.subTest(values=values):
                with self.assertRaises(ValidationError): context(**values)
        with self.assertRaises(ValidationError): IngestionContext(source="api")

    def test_contracts_are_immutable(self):
        with self.assertRaises(ValidationError): intake().subject="changed"
        with self.assertRaises(ValidationError): context().origin="changed"

    def test_postgresql_unsupported_nul_rejected_at_validation_boundary(self):
        for field in ("subject","body","from_name","from_email","external_id"):
            with self.subTest(field=field):
                with self.assertRaises(ValidationError): intake(**{field:"bad\x00text"})
        for field in ("origin","idempotency_key"):
            with self.assertRaises(ValidationError): context(**{field:"bad\x00text"})


class IngestionServiceUnitTests(unittest.IsolatedAsyncioTestCase):
    def sessions(self, fail_commit=False):
        events=[]
        session=Mock(add=Mock(), scalar=AsyncMock(return_value=None))
        @asynccontextmanager
        async def transaction():
            events.append("begin")
            try:
                yield
                if fail_commit: raise RuntimeError("Synthetic commit failure")
                events.append("commit")
            except Exception:
                events.append("rollback")
                raise
        session.begin=transaction
        @asynccontextmanager
        async def factory(): yield session
        return factory,session,events

    async def test_equivalent_offsets_replay_the_existing_payload_fingerprint(self):
        factory, session, _ = self.sessions()
        # Pre-fix fingerprint for the intake fixture at 2026-01-01T00:00:00Z.
        session.scalar.return_value = TicketIngestion(ticket_id="a"*20, source="api",
            payload_hash="cb30f4c6e7c903bc0ea67aec44a05a90c412661cae4af35e8a5b31eea1d7050a")
        session.get = AsyncMock(return_value=Mock(status="pending"))
        for timestamp in ("2026-01-01T00:00:00Z", "2026-01-01T05:30:00+05:30"):
            data = intake(occurred_at=timestamp)
            self.assertEqual(data.model_dump(mode="json")["occurred_at"], "2026-01-01T00:00:00Z")
            result = await IngestionService(factory).ingest(data, context())
            self.assertTrue(result.replayed)
            self.assertEqual(result.ticket_id, "a"*20)
        session.add.assert_not_called()

    async def test_reuses_existing_repositories_and_commits_before_return(self):
        factory,session,events=self.sessions()
        clock=datetime(2026,1,1,tzinfo=timezone.utc)
        with patch("services.ingestion_service.TicketRepository.insert",new_callable=AsyncMock) as insert, \
             patch("services.ingestion_service.AnalysisRepository.ensure_pending",new_callable=AsyncMock) as pending:
            result=await IngestionService(factory,id_factory=lambda:"a"*20,clock=lambda:clock).ingest(intake(),context())
        self.assertEqual(events,["begin","commit"])
        insert.assert_awaited_once();pending.assert_awaited_once_with("a"*20)
        self.assertEqual(insert.await_args.args[0].created_at,clock)
        self.assertEqual(result.processing_status,"pending");self.assertFalse(result.replayed)
        self.assertIsInstance(session.add.call_args.args[0],TicketIngestion)

    async def test_commit_failure_cannot_return_success(self):
        factory,session,events=self.sessions(fail_commit=True)
        with patch("services.ingestion_service.TicketRepository.insert",new_callable=AsyncMock), \
             patch("services.ingestion_service.AnalysisRepository.ensure_pending",new_callable=AsyncMock):
            with self.assertRaises(RuntimeError): await IngestionService(factory).ingest(intake(),context())
        self.assertEqual(events,["begin","rollback"])

    async def test_rejects_unvalidated_arguments(self):
        factory=Mock()
        with self.assertRaises(TypeError): await IngestionService(factory).ingest({},context())
        with self.assertRaises(TypeError): await IngestionService(factory).ingest(intake(),{})
        factory.assert_not_called()

    async def test_backend_clock_and_id_must_be_valid(self):
        for options in ({"id_factory":lambda:"x"*21},{"id_factory":lambda:""},
                        {"clock":lambda:datetime(2026,1,1)}):
            factory,_,_=self.sessions()
            with self.subTest(options=list(options)):
                with self.assertRaises(ValueError): await IngestionService(factory,**options).ingest(intake(),context())

    async def test_ingestion_import_needs_no_provider_configuration(self):
        import subprocess,sys,os
        env=dict(os.environ)
        for name in ("GROQ_API_KEY","DATABASE_URL","REDIS_URL"): env.pop(name,None)
        probe="import sys; from services.ingestion_service import IngestionService; assert not any(n in sys.modules for n in ['db.session','db.redis_client','services.triage_service','groq','langchain_groq']); print('provider-independent')"
        process=subprocess.run([sys.executable,"-B","-c",probe],env=env,capture_output=True,text=True)
        self.assertEqual(process.returncode,0,process.stderr)
        self.assertIn("provider-independent",process.stdout)
