import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts.run_demo import DAY_1, DAY_2, DemoError, run_demo


class FakeSpark:
    """Synthetic command results: no JVM, network, or cloud account is used."""

    def __init__(self, *, fail_at=None, day2_code=2, omit_day2_result=False):
        self.fail_at = fail_at
        self.day2_code = day2_code
        self.omit_day2_result = omit_day2_result
        self.calls = []
        self.environments = []

    def __call__(self, args, *, cwd, env):
        command = args[args.index("dq.Main") + 2]
        self.calls.append(command)
        self.environments.append(env.copy())

        def option(name):
            return args[args.index(name) + 1]

        code = 0
        if command == self.fail_at:
            code = 7
        elif command == "generate":
            Path(option("--out")).mkdir(parents=True)
        elif command == "check":
            root = Path(option("--out"))
            date = option("--run-date")
            day2 = date == DAY_2
            code = self.day2_code if day2 else 0
            status = "FAIL" if day2 else "OK"
            run_id = f"flights-{date}-123456"
            if not (day2 and self.omit_day2_result):
                (root / "runs").mkdir(exist_ok=True)
                checks = [{"name": "row_count_change", "status": status}] + [
                    {"name": f"check-{index}", "status": "OK"} for index in range(10)
                ]
                (root / "runs" / f"{run_id}.json").write_text(
                    json.dumps(
                        {
                            "dataset": "flights",
                            "run_date": date,
                            "rows": 140 if day2 else 200,
                            "status": status,
                            "checks": checks,
                        }
                    ),
                    encoding="utf-8",
                )
            (root / "dashboard.html").write_text("<html>synthetic</html>", encoding="utf-8")
            if day2:
                (root / "notifications").mkdir()
                (root / "notifications" / "teams_example.json").write_text("{}", encoding="utf-8")
                (root / "notifications" / "email_example.eml").write_text("Subject: demo", encoding="utf-8")
                (root / "bigtable").mkdir()
                (root / "bigtable" / f"{run_id}.csv").write_text("synthetic", encoding="utf-8")
        elif command == "benchmark":
            root = Path(option("--out"))
            root.mkdir()
            (root / "benchmark.md").write_text("synthetic benchmark", encoding="utf-8")
            (root / "plans.txt").write_text("synthetic plan", encoding="utf-8")
        return subprocess.CompletedProcess(args, code, stdout=f"simulated {command}\n")


class RunnerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        (self.root / "target").mkdir()
        (self.root / "target" / "spark-data-quality-monitor.jar").touch()
        (self.root / "conf").mkdir()
        (self.root / "conf" / "log4j2.properties").touch()
        (self.root / "evidence").mkdir()
        (self.root / "evidence" / "tests.txt").write_text("historical record", encoding="utf-8")

    def run_with(self, fake, **kwargs):
        return run_demo(self.root, "fake-spark", rows=200, bench_rows=100, runner=fake, **kwargs)

    def summaries(self):
        return list(self.root.glob("out/demo-*/evidence/verification-summary.json"))

    def test_success_requires_expected_results_and_preserves_old_evidence(self):
        fake = FakeSpark()
        with patch.dict(os.environ, {"TEAMS_WEBHOOK_URL": "https://example.invalid/not-a-real-webhook",
                                     "MAIL_TO": "real-recipient@example.invalid"}):
            folder = self.run_with(fake)
        summary = json.loads((folder / "evidence" / "verification-summary.json").read_text())
        self.assertEqual(summary["status"], "passed")
        self.assertFalse(summary["cloud_deployment_verified"])
        self.assertEqual([stage["exit_code"] for stage in summary["stages"]], [0, 0, 0, 0, 2, 0])
        self.assertEqual(fake.calls, ["test", "generate", "generate", "check", "check", "benchmark"])
        self.assertTrue(all("TEAMS_WEBHOOK_URL" not in env for env in fake.environments))
        self.assertTrue(all(env["MAIL_TO"] == "data-team@example.invalid" for env in fake.environments))
        self.assertEqual((self.root / "evidence" / "tests.txt").read_text(), "historical record")
        self.assertTrue((folder / "evidence" / "run_day2.json").is_file())

    def test_failed_tests_stop_before_generation(self):
        fake = FakeSpark(fail_at="test")
        with self.assertRaisesRegex(DemoError, "tests exited with 7"):
            self.run_with(fake)
        self.assertEqual(fake.calls, ["test"])
        self.assertFalse(self.summaries())

    def test_incorrect_day2_exit_stops_before_benchmark(self):
        fake = FakeSpark(day2_code=0)
        with self.assertRaisesRegex(DemoError, "run_day2 exited with 0; expected 2"):
            self.run_with(fake)
        self.assertNotIn("benchmark", fake.calls)
        self.assertFalse(self.summaries())

    def test_exit_code_alone_is_not_success(self):
        fake = FakeSpark(omit_day2_result=True)
        with self.assertRaisesRegex(DemoError, "Expected exactly one"):
            self.run_with(fake)
        self.assertNotIn("benchmark", fake.calls)
        self.assertFalse(self.summaries())

    def test_each_successful_run_uses_a_new_directory(self):
        first = self.run_with(FakeSpark())
        second = self.run_with(FakeSpark())
        self.assertNotEqual(first, second)
        self.assertEqual(len(self.summaries()), 2)

    def test_remote_master_is_rejected_without_starting_spark(self):
        fake = FakeSpark()
        with self.assertRaisesRegex(DemoError, "local Spark masters"):
            self.run_with(fake, master="spark://example.invalid:7077")
        self.assertFalse(fake.calls)

    def test_missing_jar_is_reported_before_running(self):
        (self.root / "target" / "spark-data-quality-monitor.jar").unlink()
        fake = FakeSpark()
        with self.assertRaisesRegex(DemoError, "Build the jar first"):
            self.run_with(fake)
        self.assertFalse(fake.calls)


if __name__ == "__main__":
    unittest.main()
