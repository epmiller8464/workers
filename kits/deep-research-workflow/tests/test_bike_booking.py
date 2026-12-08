import sqlite3
import tempfile
import unittest
from pathlib import Path

from bike_fixture.booking import recover_booking
from bike_fixture.member import recover_member_booking
from bike_fixture.seed import reserve, seed
from bike_fixture.verifier import booking_mismatches, compare_scenario, observe


class BookingRecoveryTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.database = Path(temporary.name) / "booking.sqlite3"
        seed(self.database)

    def test_returns_unique_committed_booking(self):
        status, result = reserve(self.database, "member", "slot", drop_response=True)
        self.assertEqual((status, result), (503, None))
        original = observe(self.database)["booking"][0][0]
        self.assertEqual(recover_booking(self.database, "member", "slot"), original)

    def test_missing_booking(self):
        self.assertIsNone(recover_booking(self.database, "member", "slot"))

    def test_wrong_member_or_slot(self):
        reserve(self.database, "member", "slot")
        self.assertIsNone(recover_booking(self.database, "other", "slot"))
        self.assertIsNone(recover_booking(self.database, "member", "other"))

    def test_ambiguous_rows(self):
        reserve(self.database, "member", "slot")
        reserve(self.database, "member", "slot")
        with self.assertRaises(ValueError):
            recover_booking(self.database, "member", "slot")


class MemberRecoveryTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.database = Path(temporary.name) / "booking.sqlite3"
        seed(self.database)

    def test_reload_returns_original(self):
        _, original = reserve(self.database, "member", "slot")
        self.assertEqual(recover_member_booking(self.database, "member", "slot"), original)

    def test_retry_returns_original(self):
        reserve(self.database, "member", "slot", drop_response=True)
        original = observe(self.database)["booking"][0][0]
        for _ in range(2):
            self.assertEqual(recover_member_booking(self.database, "member", "slot"), original)

    def test_absent_booking_cannot_reserve(self):
        self.assertIsNone(recover_member_booking(self.database, "member", "slot"))
        self.assertEqual(observe(self.database), dict.fromkeys(("booking", "seat", "allocation", "hold"), ()))


class BookingObservationTests(unittest.TestCase):
    def test_matching_booking_id_can_have_unexpected_durable_effects(self):
        original = {"booking": ((1, "member-1", "slot-1"),), "seat": ((1,),), "allocation": ((1,),), "hold": ((1,),)}
        duplicate = {**original, "seat": ((1,), (2,)), "hold": ((2,),)}
        self.assertEqual(booking_mismatches(1, original, 1, duplicate), ("seat", "hold"))
        self.assertEqual(booking_mismatches(1, original, 1, original), ())

    def test_verifier_rejects_duplicate_or_missing_phase(self):
        for observations in ([], [{"phase": "reload"}, {"phase": "reload"}]):
            with self.assertRaises(ValueError):
                compare_scenario(observations)

    def test_observer_does_not_create_missing_database(self):
        with tempfile.TemporaryDirectory() as folder:
            database = Path(folder) / "missing.sqlite3"
            with self.assertRaises(sqlite3.OperationalError):
                observe(database)
            self.assertFalse(database.exists())
