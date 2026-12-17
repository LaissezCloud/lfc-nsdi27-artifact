#!/usr/bin/env python3
"""A unit ends at once, unscored, when the exchange stops or a client exits non-zero.

docker is replaced by a fake state table. Run: python3 harness/scripts/test_process_crash.py
"""
import sys
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import run_evals  # noqa: E402

CLIENTS = ["ns_batch-app_1", "ns_train-app_1"]
EXCH = "ns_exchange_app"


def run_wait(states_seq, timeout=60):
    """states_seq: one docker state table per poll (the last one repeats)."""
    seq = list(states_seq)

    def fake_states(names):
        st = seq.pop(0) if len(seq) > 1 else seq[0]
        return {n: st[n] for n in names if n in st}

    with mock.patch.object(run_evals, "container_states", side_effect=fake_states), \
         mock.patch.object(run_evals, "first_fatal_line", return_value=None), \
         mock.patch.object(run_evals.time, "sleep"):
        return run_evals.wait_for_containers(CLIENTS, timeout, False, exchange_name=EXCH)


RUN = ("running", 0, False)


class ProcessCrashTest(unittest.TestCase):
    def test_normal_end(self):
        done = {c: ("exited", 0, False) for c in CLIENTS}
        self.assertIsNone(run_wait([{**{c: RUN for c in CLIENTS}, EXCH: RUN},
                                    {**done, EXCH: RUN}]))

    def test_exchange_stops_after_clients_is_normal(self):
        done = {c: ("exited", 0, False) for c in CLIENTS}
        self.assertIsNone(run_wait([{**done, EXCH: ("exited", 137, False)}]))

    def test_exchange_killed(self):
        crash = run_wait([{**{c: RUN for c in CLIENTS}, EXCH: RUN},
                          {**{c: RUN for c in CLIENTS}, EXCH: ("exited", 137, False)}])
        self.assertEqual((crash["reason"], crash["role"], crash["container"], crash["exit_code"],
                          crash["oom_killed"], crash["fatal"]),
                         ("process_crash", "exchange", EXCH, 137, False, None))

    def test_exchange_removed(self):
        crash = run_wait([{c: RUN for c in CLIENTS}])
        self.assertEqual((crash["role"], crash["exit_code"]), ("exchange", None))

    def test_client_nonzero_exit(self):
        crash = run_wait([{CLIENTS[0]: ("exited", 2, False), CLIENTS[1]: RUN, EXCH: RUN}])
        self.assertEqual((crash["role"], crash["container"], crash["exit_code"]),
                         ("client", CLIENTS[0], 2))


if __name__ == "__main__":
    unittest.main()
