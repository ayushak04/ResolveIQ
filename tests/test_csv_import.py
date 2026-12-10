"""Offline CSV foundation contracts; never read a CSV or contact services."""
from dataclasses import FrozenInstanceError
import unittest
from uuid import uuid4

from pydantic import ValidationError

from app.intake_security import APIIntegration
from dtos.csv_import import CsvImportRegistration, CsvRowIdentity, CsvRowProblem
from models.csv_import import CsvImport, CsvImportRow
from services.csv_import_service import CsvImportService, row_operation_key


def registration(**changes):
    return CsvImportRegistration(**dict(dict(operation_key="upload-1",
        content_fingerprint="a" * 64, filename="requests.csv"), **changes))


def identity(number=1, **changes):
    return CsvRowIdentity(**dict(dict(row_number=number, row_fingerprint="b" * 64), **changes))


def problem(number=1, **changes):
    return CsvRowProblem(**dict(dict(row_number=number, row_fingerprint="b" * 64,
        outcome="rejected", error_code="invalid_value", error_fields=("from_email",)), **changes))


class CsvContractTests(unittest.TestCase):
    def test_filename_is_display_basename_not_path(self):
        self.assertEqual(registration(filename=r"C:\private\requests.csv").filename, "requests.csv")
        self.assertEqual(registration(filename="../../requests.csv").filename, "requests.csv")
        self.assertEqual(registration(filename=" requests.csv ").filename, "requests.csv")

    def test_bad_filename_rejected_without_truncation(self):
        for value in ("", "/", ".", "..", "bad\n.csv", "bad\x00.csv", "bad\x85.csv", "x" * 256):
            with self.subTest(value=repr(value)):
                with self.assertRaises(ValidationError): registration(filename=value)

    def test_operation_token_and_fingerprint_contract(self):
        self.assertEqual(registration(operation_key=" retry ").operation_key, "retry")
        for changes in ({"operation_key":" "}, {"operation_key":"x"*129},
                        {"operation_key":"two words"}, {"operation_key":123},
                        {"content_fingerprint":"A"*64}, {"content_fingerprint":"a"*63}):
            with self.subTest(changes=changes):
                with self.assertRaises(ValidationError): registration(**changes)

    def test_owner_ids_status_secrets_cannot_be_submitted(self):
        for name in ("origin", "owner", "api_key", "import_id", "status", "source", "total_rows"):
            with self.subTest(name=name):
                with self.assertRaises(ValidationError): registration(**{name:"untrusted"})
        with self.assertRaises(ValidationError): identity(ticket_id="x"*20)

    def test_row_indexes_are_strict_one_based_logical_records(self):
        for value in (0, -1, True, "1", 2_147_483_648):
            with self.subTest(value=value):
                with self.assertRaises(ValidationError): identity(value)
        self.assertEqual(identity(1).row_number, 1)

    def test_deterministic_bounded_row_namespace(self):
        import_id = uuid4().hex
        self.assertEqual(row_operation_key(import_id, 1), row_operation_key(import_id, 1))
        self.assertNotEqual(row_operation_key(import_id, 1), row_operation_key(import_id, 2))
        self.assertLessEqual(len(row_operation_key(import_id, 2_147_483_647)), 128)
        self.assertNotEqual(row_operation_key(import_id, 1), row_operation_key(uuid4().hex, 1))
        for bad_id, number in (("bad",1), (import_id,True), (import_id,0)):
            with self.assertRaises(ValueError): row_operation_key(bad_id, number)

    def test_error_metadata_is_bounded_non_sensitive_fields_only(self):
        for changes in ({"error_code":"full exception with private data"},
                        {"error_fields":("body","body")}, {"error_fields":("password",)},
                        {"message":"private ticket content"}, {"outcome":"accepted"}):
            with self.subTest(changes=changes):
                with self.assertRaises(ValidationError): problem(**changes)
        self.assertEqual(problem(outcome="failed").outcome, "failed")

    def test_contracts_immutable_and_no_secret_columns(self):
        with self.assertRaises(ValidationError): registration().filename="other.csv"
        with self.assertRaises(FrozenInstanceError): APIIntegration("one").origin="two"
        for model in (CsvImport, CsvImportRow):
            self.assertFalse({"api_key","password","raw_payload","body","prompt"} & set(model.__table__.columns.keys()))

    def test_owner_must_be_authenticated_context_and_lease_is_bounded(self):
        for owner in ({"origin":"spoof"}, "owner"):
            with self.assertRaises(TypeError): CsvImportService._origin(owner)
        self.assertEqual(CsvImportService._origin(APIIntegration("integration-a")), "integration-a")
        for seconds in (0, 901, True):
            with self.assertRaises(ValueError): CsvImportService(None, lease_seconds=seconds)
