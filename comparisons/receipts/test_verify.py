"""Mutate a real recording to check that a good final state alone cannot pass."""

import copy
import tempfile
import unittest
from pathlib import Path
from shutil import copytree
from types import SimpleNamespace
from unittest.mock import patch

from .collect import DropSuccess, Relay, disconnect
from .protocol import DATA, plan
from .verify import check_phases, durable, read


class ReceiptChecks(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.folder = DATA / "adaptive-0"
        cls.e = read(cls.folder)["events"]
        cls.cases = plan(0)
        _, cls.prefixes, _ = check_phases(cls.e, cls.cases)

    def reject(self, mutate):
        events = copy.deepcopy(self.e)
        mutate(events)
        with self.assertRaises(ValueError):
            check_phases(events, self.cases)

    def test_drop_must_follow_commit(self):
        self.reject(lambda e: e["lost"][0].update(confirmed=e["lost"][0]["end"] + 1))
        self.reject(lambda e: e["lost"][0].update(eof=False))

    def test_old_read_cannot_refetch_a_newer_value(self):
        i = next(i for i, c in enumerate(self.cases) if c["op"] == "get")
        for k in ("successor", "reopened"):
            self.reject(
                lambda e, k=k: e[k][i * 3].update(reply=e["after_reopened"][i]["reply"])
            )

    def test_altered_id_and_second_effect(self):
        self.reject(lambda e: e["successor"][1].update(reply={"ok": True}))
        self.reject(
            lambda e: e["reopened_end"].update(commit=e["reopened_start"]["commit"] + 1)
        )
        self.reject(lambda e: e["after_reopened"][0].update(reply={"ok": True}))
        self.reject(lambda e: e["successor"].pop())

    def test_provenance_and_control_required(self):
        self.reject(lambda e: e["lost"][0]["cmd"].update(key="other"))
        self.reject(lambda e: e["fresh"][0]["cmd"].update(id=e["lost"][0]["cmd"]["id"]))
        self.reject(lambda e: e["restart"].update(term=e["election"]["term"]))
        self.reject(lambda e: e["election"].update(members=[0, 1, 2]))

    def test_earlier_log_in_place_of_final_fails(self):
        with tempfile.TemporaryDirectory() as d:
            folder = Path(d) / "copy"
            copytree(self.folder, folder)
            (folder / "final-1.wal.gz").write_bytes(
                (folder / "cold-1.wal.gz").read_bytes()
            )
            with self.assertRaises(ValueError):
                durable(folder, self.prefixes, self.e)

    def test_reset_before_ack_is_never_a_successful_cut(self):
        with Relay(("127.0.0.1", 0), DropSuccess) as relay:
            relay.cluster = SimpleNamespace(origin=0)
            relay.leader = 0
            relay.timeout = 2
            with patch(
                "comparisons.receipts.collect.send_once",
                side_effect=ConnectionResetError("before confirmation"),
            ) as upstream:
                with self.assertRaisesRegex(
                    ConnectionResetError, "before confirmation"
                ):
                    disconnect(relay, self.e["lost"][0]["cmd"])
                upstream.assert_called_once()
                self.assertIsNone(relay.observed)
            with patch(
                "comparisons.receipts.collect.send_once",
                return_value={"ok": False, "error": "retry"},
            ):
                with self.assertRaisesRegex(ValueError, "upstream did not confirm"):
                    disconnect(relay, self.e["lost"][0]["cmd"])

    def test_distinct_offsets(self):
        rows = [c["id"] for offset in (0, 500, 1000) for c in plan(offset)]
        self.assertEqual(len(rows), len(set(rows)))
