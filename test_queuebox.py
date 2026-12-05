import concurrent.futures
import hashlib
import tempfile
from pathlib import Path
import threading
import unittest

from queuebox import Queue, work_one


class QueueTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "job.sqlite"
        self.now = 1000
        self.queue = Queue(self.path, lambda: self.now)
        self.addCleanup(self.queue.close)

    def test_enqueue_survives_reopen_and_worker_processes_it(self):
        ident = self.queue.enqueue("sha256", "portfolio")
        other = Queue(self.path, lambda: self.now)
        self.addCleanup(other.close)
        self.assertEqual(work_one(other), {"id": ident, "event": "succeeded"})
        recent = self.queue.status()["recent"][0]
        self.assertEqual(recent["state"], "succeeded")
        self.assertEqual(recent["result"]["digest"], hashlib.sha256(b"portfolio").hexdigest())
        self.assertNotIn("payload", recent)
        self.assertNotIn("token", recent)

    def test_failure_retries_after_exponential_delays_then_goes_dead(self):
        ident = self.queue.enqueue("word-count", "", max_attempts=3)
        first = self.queue.claim()
        self.assertTrue(self.queue.fail(ident, first["token"], "unavailable"))
        self.assertIsNone(self.queue.claim())
        self.now += 1
        second = self.queue.claim()
        self.assertEqual(second["attempts"], 2)
        self.assertTrue(self.queue.fail(ident, second["token"], "unavailable"))
        self.now += 1
        self.assertIsNone(self.queue.claim())
        self.now += 1
        third = self.queue.claim()
        self.assertEqual(third["attempts"], 3)
        self.assertTrue(self.queue.fail(ident, third["token"], "unavailable"))
        self.now += 10
        self.assertIsNone(self.queue.claim())
        self.assertEqual(self.queue.status()["counts"]["dead"], 1)

    def test_expired_lease_fences_old_token_and_can_be_reclaimed(self):
        ident = self.queue.enqueue("word-count", "two words")
        old = self.queue.claim(lease=2)
        self.now += 2
        self.assertEqual(self.queue.status()["expired_leases"], 1)
        self.assertFalse(self.queue.finish(ident, old["token"], {"words": -1}))
        self.assertFalse(self.queue.fail(ident, old["token"], "late"))
        self.assertIsNone(self.queue.claim(lease=2))
        self.now += 1
        new = self.queue.claim(lease=2)
        self.assertEqual(new["id"], ident)
        self.assertNotEqual(old["token"], new["token"])
        self.assertFalse(self.queue.finish(ident, old["token"], {"words": -1}))
        self.assertTrue(self.queue.finish(ident, new["token"], {"words": 2}))
        self.assertEqual(self.queue.status()["recent"][0]["result"], {"words": 2})

    def test_expired_final_attempt_is_dead_lettered(self):
        self.queue.enqueue("word-count", "abc", max_attempts=1)
        self.queue.claim(lease=1)
        self.now += 1
        self.assertIsNone(self.queue.claim())
        self.assertEqual(self.queue.status()["recent"][0]["error"], "lease expired")

    def test_two_concurrent_workers_can_claim_only_once(self):
        ident = self.queue.enqueue("word-count", "abc")
        gate = threading.Barrier(2, timeout=3)
        def claim():
            worker = Queue(self.path, lambda: self.now)
            try:
                gate.wait()
                return worker.claim()
            finally:
                worker.close()
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            a, b = pool.submit(claim), pool.submit(claim)
            winners = [row for row in (a.result(), b.result()) if row]
        self.assertEqual([row["id"] for row in winners], [ident])
        self.assertEqual(winners[0]["attempts"], 1)

    def test_input_limits_and_unknown_handlers(self):
        for kind, value, attempts in [
            ("shell", "echo example", 3), ("sha256", 42, 3),
            ("word-count", "€" * 23000, 3), ("sha256", "x", 0),
        ]:
            with self.subTest(kind=kind, attempts=attempts):
                with self.assertRaises(ValueError):
                    self.queue.enqueue(kind, value, attempts)
        self.assertEqual(self.queue.status()["counts"]["queued"], 0)


if __name__ == "__main__":
    unittest.main()
