import contextlib
import io
import tempfile
import unittest
from pathlib import Path

import compare


class ComparisonTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name) / "base"
        self.update = Path(tmp.name) / "update"
        self.snapshot(self.base)

    def snapshot(self, path, *, latency=100, throughput=100, missing=0, acknowledged=400):
        path.mkdir()
        for suite in ("serial", "native", "clients", "fanout"):
            (path / f"{suite}.csv").write_text(
                "operation,p50_us,p95_us,effective_ops_per_second,missing_increments,acknowledged\n"
                f"test,{latency},{latency},{throughput},{missing},{acknowledged}\n"
            )

    def result(self):
        with contextlib.redirect_stdout(io.StringIO()):
            return compare.compare(self.base, self.update, 20)

    def test_latency_and_median(self):
        self.snapshot(self.update, latency=121)
        self.assertEqual(self.result(), 1)
        self.snapshot(self.update / "run-2", latency=120)
        self.snapshot(self.update / "run-3", latency=99)
        self.assertEqual(self.result(), 0)

    def test_throughput_loss(self):
        self.snapshot(self.update, throughput=79)
        self.assertEqual(self.result(), 1)

    def test_missed_writes(self):
        self.snapshot(self.update, missing=1)
        with self.assertRaisesRegex(ValueError, "incorrect MongoDB"):
            self.result()

    def test_incomplete_run(self):
        self.snapshot(self.update, acknowledged=399)
        with self.assertRaisesRegex(ValueError, "different acknowledged"):
            self.result()
