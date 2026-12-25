import contextlib
import importlib.util
import io
from pathlib import Path
import unittest
from unittest.mock import patch


spec = importlib.util.spec_from_file_location("backlog_test", Path(__file__).with_name("backlog-test.py"))
benchmark = importlib.util.module_from_spec(spec)
spec.loader.exec_module(benchmark)


class BacklogTest(unittest.TestCase):
    def test_requires_destructive_confirmation(self):
        with patch("sys.argv", ["backlog-test.py", "--mode", "batch"]), \
             patch.object(benchmark, "run") as run, contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit):
                benchmark.main()
            run.assert_not_called()

    def test_rejects_unknown_kafka_lag(self):
        with patch.object(benchmark, "run", return_value="ledger-workers wallet.account-events 0 - 20 -"):
            with self.assertRaises(RuntimeError):
                benchmark.lag()

    def test_successful_run_reports_metrics(self):
        calls = []

        def fake_run(*args, **kwargs):
            calls.append(args)
            if "kafka-consumer-groups.sh" in " ".join(args) and "--list" in args:
                return "ledger-workers\n"
            if "kafka-get-offsets.sh" in " ".join(args):
                return "\n".join(f"{benchmark.TOPIC}:{i}:{5 if i == 0 else 0}" for i in range(32))
            if args[:4] == ("docker", "compose", "ps", "-q"):
                return "container-id\n"
            if args[:3] == ("docker", "logs", "--since"):
                return "outbox relay started"
            if args[:3] == ("docker", "inspect", "-f"):
                if "StartedAt" in args[3]:
                    return "2026-01-01T00:00:00Z"
                if "Config.Env" in args[3]:
                    return "WORKER_MODE=batch\n"
                return "true"
            return ""

        def fake_cpu(stop, values, errors):
            values.append(123.0)

        args = benchmark.argparse.Namespace(mode="batch", events=5, timeout=30)
        db0 = {"xact_commit": 10, "stats_reset": None}
        db1 = {"xact_commit": 30, "stats_reset": None}
        wal0 = {"wal_records": 100, "wal_bytes": "1000", "stats_reset": None}
        wal1 = {"wal_records": 150, "wal_bytes": "1300", "stats_reset": None}
        output = io.StringIO()
        with patch.object(benchmark, "run", side_effect=fake_run), \
             patch.object(benchmark, "sql", side_effect=["", "5|5|0", "0|0|0|0|0"]), \
             patch.object(benchmark, "snapshot", side_effect=[(db0, wal0), (db1, wal1)]), \
             patch.object(benchmark, "lag", return_value=0), \
             patch.object(benchmark, "sample_cpu", side_effect=fake_cpu), \
             contextlib.redirect_stdout(output):
            benchmark.execute(args, "/tmp/test")
        for expected in ("Transfers committed: 5", "DB commits: 20", "WAL records: 50",
                         "WAL bytes: 300", "Average DB CPU: 123.00%"):
            self.assertIn(expected, output.getvalue())
        self.assertTrue(any("BacklogProducer" in call for call in calls))


if __name__ == "__main__":
    unittest.main()
