#!/usr/bin/env python3
"""Run the synthetic Spark demo without overwriting its historical evidence."""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
DATASET = "flights"
DAY_1 = "2027-02-01"
DAY_2 = "2027-02-02"


class DemoError(RuntimeError):
    """A demo stage failed or produced incomplete verification evidence."""


def find_spark_submit(explicit: str | None = None) -> str:
    if explicit:
        candidate = Path(explicit).expanduser()
        if not candidate.is_file():
            raise DemoError(f"Spark submit executable not found: {candidate}")
        return str(candidate.resolve())

    homes = []
    if os.environ.get("SPARK_HOME"):
        homes.append(Path(os.environ["SPARK_HOME"]))
    try:
        import pyspark

        homes.append(Path(pyspark.__file__).resolve().parent)
    except ImportError:
        pass

    for home in homes:
        for name in ("spark-submit.cmd", "spark-submit") if os.name == "nt" else ("spark-submit",):
            candidate = home / "bin" / name
            if candidate.is_file():
                return str(candidate)
    for name in ("spark-submit", "spark-submit.cmd"):
        candidate = shutil.which(name)
        if candidate:
            return candidate
    raise DemoError("Install PySpark or point SPARK_HOME at a Spark installation.")


def execute(args, *, cwd, env):
    return subprocess.run(
        args,
        cwd=cwd,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
        timeout=3600,
    )


def require_one(folder: Path, pattern: str) -> Path:
    matches = sorted(folder.glob(pattern))
    if len(matches) != 1 or not matches[0].is_file():
        raise DemoError(f"Expected exactly one {pattern!r} in {folder}, found {len(matches)}.")
    return matches[0]


def verify_result(run_dir: Path, date: str, expected_rows: int, expected_status: str) -> Path:
    path = require_one(run_dir / "runs", f"{DATASET}-{date}-*.json")
    try:
        result = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        raise DemoError(f"Cannot read result {path}: {error}") from error
    if not isinstance(result, dict):
        raise DemoError(f"{path} does not contain a result object.")
    expected = {
        "dataset": DATASET,
        "run_date": date,
        "rows": expected_rows,
        "status": expected_status,
    }
    for key, value in expected.items():
        if result.get(key) != value:
            raise DemoError(f"{path.name}: expected {key}={value!r}, got {result.get(key)!r}.")
    checks = result.get("checks")
    if not isinstance(checks, list) or len(checks) != 11 or not all(isinstance(item, dict) for item in checks):
        raise DemoError(f"{path.name}: expected 11 data-quality check results.")
    if expected_status == "OK" and any(item.get("status") != "OK" for item in checks):
        raise DemoError(f"{path.name}: clean batch contains a non-OK check.")
    if expected_status == "FAIL" and not any(
        item.get("name") == "row_count_change" and item.get("status") == "FAIL"
        for item in checks
    ):
        raise DemoError(f"{path.name}: expected row-count change was not detected.")
    return path


def run_demo(
    root: Path,
    spark_submit: str,
    *,
    rows: int = 200_000,
    bench_rows: int = 2_000_000,
    master: str = "local[2]",
    runner=execute,
) -> Path:
    """Return a new run directory only when every required stage passes."""
    root = Path(root).resolve()
    if rows < 100 or bench_rows < 1:
        raise DemoError("Use at least 100 demo rows and at least one benchmark row.")
    if not re.fullmatch(r"local(?:\[(?:[1-9][0-9]*|\*)\])?", master):
        raise DemoError("This synthetic demo supports local Spark masters only.")
    jar = root / "target" / "spark-data-quality-monitor.jar"
    if not jar.is_file():
        raise DemoError("Build the jar first: bash scripts/build.sh (or sbt package).")
    config = root / "conf" / "log4j2.properties"
    if not config.is_file():
        raise DemoError(f"Missing logging configuration: {config}")

    out = root / "out"
    out.mkdir(exist_ok=True)
    run_dir = Path(tempfile.mkdtemp(prefix="demo-", dir=out))
    evidence = run_dir / "evidence"
    evidence.mkdir()
    stages = []

    # A demonstration must not deliver notifications to real recipients.
    env = os.environ.copy()
    env.pop("TEAMS_WEBHOOK_URL", None)
    env["MAIL_TO"] = "data-team@example.invalid"
    env["MAIL_FROM"] = "dq-monitor@example.invalid"
    base = [
        spark_submit,
        "--master",
        master,
        "--driver-java-options",
        "-Dlog4j2.configurationFile=conf/log4j2.properties",
        "--class",
        "dq.Main",
        str(jar),
    ]

    def stage(name: str, expected: int, *args: str):
        log = evidence / f"{name}.txt"
        try:
            result = runner(base + list(args), cwd=root, env=env)
        except (OSError, subprocess.SubprocessError) as error:
            raise DemoError(f"{name} could not run; partial output: {run_dir}: {error}") from error
        log.write_text(result.stdout or "", encoding="utf-8")
        stages.append({"name": name, "expected_exit_code": expected, "exit_code": result.returncode})
        if result.returncode != expected:
            raise DemoError(
                f"{name} exited with {result.returncode}; expected {expected}. See {log}."
            )

    day_1_input = run_dir / "data" / f"flights_{DAY_1}"
    day_2_input = run_dir / "data" / f"flights_{DAY_2}"
    defective_rows = rows * 70 // 100

    stage("tests", 0, "test")
    stage("generate_day1", 0, "generate", "--rows", str(rows), "--date", DAY_1, "--out", str(day_1_input))
    stage(
        "generate_day2", 0, "generate", "--rows", str(defective_rows),
        "--date", DAY_2, "--defects", "--out", str(day_2_input),
    )
    stage(
        "run_day1", 0, "check", "--input", str(day_1_input), "--dataset", DATASET,
        "--run-date", DAY_1, "--out", str(run_dir),
    )
    first = verify_result(run_dir, DAY_1, rows, "OK")
    if any((run_dir / "notifications").glob("*")):
        raise DemoError(f"Clean batch unexpectedly generated notifications: {run_dir}.")
    stage(
        "run_day2", 2, "check", "--input", str(day_2_input), "--dataset", DATASET,
        "--run-date", DAY_2, "--out", str(run_dir),
    )
    second = verify_result(run_dir, DAY_2, defective_rows, "FAIL")
    stage("benchmark", 0, "benchmark", "--rows", str(bench_rows), "--out", str(run_dir / "benchmark"))

    artifacts = {
        "run_day1.json": first,
        "run_day2.json": second,
        "teams_payload_example.json": require_one(run_dir / "notifications", "teams_*.json"),
        "email_example.eml": require_one(run_dir / "notifications", "email_*.eml"),
        "bigtable_dq_metrics_example.csv": require_one(run_dir / "bigtable", f"{DATASET}-{DAY_2}-*.csv"),
        "dashboard.html": run_dir / "dashboard.html",
        "benchmark.md": run_dir / "benchmark" / "benchmark.md",
        "plans.txt": run_dir / "benchmark" / "plans.txt",
    }
    for name, source in artifacts.items():
        if not source.is_file():
            raise DemoError(f"Missing verification artifact: {source}")
        shutil.copyfile(source, evidence / name)
    summary = {
        "status": "passed",
        "scope": "local synthetic Spark demo",
        "cloud_deployment_verified": False,
        "notifications": "dry-run only",
        "rows": rows,
        "defective_rows": defective_rows,
        "benchmark_rows": bench_rows,
        "stages": stages,
    }
    (evidence / "verification-summary.json").write_text(
        json.dumps(summary, indent=2) + "\n", encoding="utf-8"
    )
    return run_dir


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=os.environ.get("ROWS", "200000"))
    parser.add_argument("--bench-rows", type=int, default=os.environ.get("BENCH_ROWS", "2000000"))
    parser.add_argument("--master", default="local[2]")
    parser.add_argument("--spark-submit", help="Path to a local Spark submit executable")
    args = parser.parse_args(argv)
    try:
        folder = run_demo(
            ROOT,
            find_spark_submit(args.spark_submit),
            rows=args.rows,
            bench_rows=args.bench_rows,
            master=args.master,
        )
    except (DemoError, OSError) as error:
        print(f"Demo stopped: {error}", file=sys.stderr)
        return 1
    print(f"Demo passed. New evidence: {folder / 'evidence'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
