#!/usr/bin/env python3
"""Coordinate fresh, instance-serial qualification shards for Issue #83.

Every Live/Recovery suite runs in its own fresh shard directory through
qualify.ps1 -LiveShard. The scheduler only launches suites whose database
instances are currently free. After all suites pass, a fresh master run
(qualify.ps1 -ImportLiveShardDirectory) performs the offline phase, imports
the fresh shard evidence, and produces the authoritative summary/audits.
No -Resume and no stale logs/evidence are used.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MATRIX = ROOT / "scripts" / "test-matrix.json"
QUALIFY = ROOT / "scripts" / "qualify.ps1"
CONFIG = ROOT / "scripts" / "test.txt"
MASTER = ROOT / "scripts" / "qualify-master.ps1"
ALL_DATABASES = {
    "mysql_5_7",
    "mysql_8_0",
    "mysql_8_4",
    "postgresql_15",
    "postgresql_16",
    "postgresql_17",
}
TUNNEL_STATUS = ROOT / "scripts" / "tunnel" / "status.json"
TRANSIENT_FAILURE_MARKERS = (
    "target_apply.connection_failed",
    "the target connection failed before",
    "connection refused",
    "connection reset",
    "connection closed",
    "connection lost",
    "lost connection",
    "broken pipe",
    "unexpected eof",
    "server closed the connection",
    "connection timed out",
    "timed out",
    "pool timed out",
    "pooltimedout",
    "os error 10053",
    "os error 10054",
    "os error 10060",
    "读取唯一索引失败",
    "璇诲彇鍞竴绱㈠紩澶辫触",
)


def lock_databases(suite: dict) -> set:
    """Return every database instance the suite may touch.

    The matrix databases list describes the qualified components, but two
    suites use additional live instances internally:
    - mysql_*.all_types_capture applies captured transactions to all six
      sinks through apply_all_mysql_type_transactions_to_sinks.
    - postgresql_15.capture_to_mysql reads PG15 and writes all three MySQL
      sinks, while the matrix lists only the MySQL component.
    Over-locking these suites is required for instance serial execution.
    """
    suite_id = suite["id"]
    databases = set(suite.get("databases") or [])
    if re.fullmatch(r"mysql_(5_7|8_0|8_4)\.all_types_capture", suite_id):
        return set(ALL_DATABASES)
    if suite_id == "postgresql_15.capture_to_mysql":
        return {"postgresql_15", "mysql_5_7", "mysql_8_0", "mysql_8_4"}
    return databases


def now() -> str:
    return datetime.now().strftime("%H:%M:%S")


def safe_name(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]", "_", value)


def tunnels_ready() -> bool:
    """Read the local watchdog's machine-readable state; fail closed."""
    try:
        state = json.loads(TUNNEL_STATUS.read_text(encoding="utf-8-sig"))
        tunnels = state.get("tunnels") or []
        return bool(state.get("ready")) and len(tunnels) == len(ALL_DATABASES) and all(
            bool(tunnel.get("ready")) for tunnel in tunnels
        )
    except Exception:  # noqa: BLE001
        return False


def is_transient_failure(shard: Path, suite_id: str, runner_log: Path) -> bool:
    """Recognize transport failures consistent with an SSH tunnel outage."""
    candidates = [shard / (safe_name(suite_id) + ".log"), runner_log]
    combined = "\n".join(
        path.read_text(encoding="utf-8", errors="replace")
        for path in candidates
        if path.exists()
    ).lower()
    return any(marker in combined for marker in TRANSIENT_FAILURE_MARKERS)


def estimate_seconds(suite: dict) -> int:
    sid = suite["id"]
    category = suite.get("category", "")
    databases = suite.get("databases") or []
    if "web_all_builtin_types" in sid:
        return 4500
    if "web_all_native_types" in sid:
        return 1200
    if "web_dynamic_types_all_sinks" in sid:
        return 1800
    if "web_sink_parameter_boundaries" in sid:
        return 1500
    if "web_dynamic_enum" in sid:
        return 360
    if "web_boolean" in sid:
        return 360
    if len(databases) >= 5:
        return 900
    if category in ("v04_web_preview", "route_smoke"):
        return 420
    if category == "transaction_recovery" or "recovery" in sid or "commit" in sid:
        return 300
    if "all_builtin" in sid or "all_native" in sid or "all_types" in sid:
        return 600
    if category in ("source", "sink"):
        return 180
    return 240


def build_env() -> dict:
    env = os.environ.copy()
    for key in (
        "CDC_PREVIEW_PROFILE",
        "CDC_QUALIFICATION_REPORT",
        "CDC_QUALIFICATION_RECOVERY_REPORT",
        "CDC_TEST_ARTIFACT_DIR",
        "CDC_TYPE_QUALIFICATION_ARTIFACT_DIR",
        "CDC_PG_CATALOG_ROUTE_AUDIT",
        "CDC_LIVE_V04_READ_TIMEOUT_SECS",
        "CDC_WEB_PREVIEW_BATCH_SIZE",
    ):
        env.pop(key, None)
    env["CARGO_PROFILE_TEST_OPT_LEVEL"] = "2"
    env["CARGO_PROFILE_TEST_DEBUG"] = "0"
    env["CARGO_BUILD_JOBS"] = "2"
    env["CDC_WEB_PREVIEW_BATCH_SIZE"] = "16"
    return env


def master_env() -> dict:
    env = os.environ.copy()
    for key in (
        "CDC_PREVIEW_PROFILE",
        "CDC_WEB_PREVIEW_BATCH_SIZE",
        "CDC_QUALIFICATION_REPORT",
        "CDC_QUALIFICATION_RECOVERY_REPORT",
        "CDC_TEST_ARTIFACT_DIR",
        "CDC_TYPE_QUALIFICATION_ARTIFACT_DIR",
        "CDC_PG_CATALOG_ROUTE_AUDIT",
    ):
        env.pop(key, None)
    env["CARGO_BUILD_JOBS"] = "2"
    env["CARGO_PROFILE_TEST_OPT_LEVEL"] = "2"
    env["CARGO_PROFILE_TEST_DEBUG"] = "0"
    return env


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--shards-dir", required=True)
    parser.add_argument("--max-parallel", type=int, default=8)
    parser.add_argument("--no-master", action="store_true")
    parser.add_argument("--only", default="", help="comma-separated suite id filter for a smoke run")
    parser.add_argument("--max-attempts", type=int, default=4)
    parser.add_argument("--retry-delay-seconds", type=int, default=10)
    args = parser.parse_args()

    pwsh = shutil.which("pwsh") or shutil.which("powershell.exe")
    if not pwsh:
        raise SystemExit("PowerShell executable not found")

    suites = [
        suite
        for suite in json.loads(MATRIX.read_text(encoding="utf-8-sig"))["suites"]
        if suite.get("mode") in ("Live", "Recovery")
    ]
    if args.only:
        wanted = set(args.only.split(","))
        suites = [suite for suite in suites if suite["id"] in wanted]
        missing = wanted - {suite["id"] for suite in suites}
        if missing:
            raise SystemExit(f"unknown suite ids: {sorted(missing)}")
    by_id = {suite["id"]: suite for suite in suites}

    shards_root = (ROOT / args.shards_dir).resolve()
    if shards_root.exists():
        raise SystemExit(f"shard root already exists (fresh run required): {shards_root}")
    shards_root.mkdir(parents=True)
    scheduler_logs = shards_root / "_scheduler"
    scheduler_logs.mkdir()
    env = build_env()

    pending = sorted(suites, key=lambda s: (-estimate_seconds(s), s["id"]))
    running: dict[int, dict] = {}
    used_databases: set[str] = set()
    results = {}
    attempts: dict[str, int] = {}
    retry_after: dict[str, float] = {}
    retry_history: list[dict] = []
    total = len(suites)
    started_at = time.monotonic()
    failed = False

    def reap(tunnels_ok: bool) -> None:
        nonlocal failed
        for pid in list(running):
            item = running[pid]
            code = item["process"].poll()
            if code is None:
                continue
            del running[pid]
            used_databases.difference_update(item["databases"])
            suite_id = item["suite"]["id"]
            elapsed = time.monotonic() - item["started"]
            result_path = item["shard"] / "runner-state" / "suite-results" / (safe_name(suite_id) + ".json")
            status = "ERROR"
            detail = ""
            if result_path.exists():
                try:
                    state = json.loads(result_path.read_text(encoding="utf-8-sig"))
                    status = str(state.get("status", "ERROR"))
                    detail = str(state.get("detail", ""))
                except Exception as error:  # noqa: BLE001
                    detail = f"result parse failed: {error}"
            results[suite_id] = {
                "status": status,
                "exit_code": code,
                "elapsed": round(elapsed, 1),
                "shard": str(item["shard"]),
                "detail": detail,
            }
            optional_skip = status == "REQUIRES_LIVE" and not bool(item["suite"].get("required_for_live_qualified"))
            accepted = (status == "PASS" or optional_skip) and code == 0
            if accepted:
                print(f"[{now()}] {status} {suite_id} elapsed={elapsed:.1f}s exit={code} done={len(results)}/{total}", flush=True)
                continue
            del results[suite_id]
            attempt = item["attempt"]
            transient = is_transient_failure(item["shard"], suite_id, item["out"]) or not tunnels_ok
            if transient and attempt < args.max_attempts:
                archive = (
                    ROOT
                    / "target"
                    / "qualification"
                    / "_failed-attempts"
                    / shards_root.name
                    / f"attempt-{attempt}"
                    / safe_name(suite_id)
                )
                archive.mkdir(parents=True, exist_ok=True)
                if item["shard"].exists():
                    shutil.move(str(item["shard"]), str(archive / "shard"))
                if item["out"].exists():
                    shutil.move(str(item["out"]), str(archive / "scheduler-runner.log"))
                attempts[suite_id] = attempt + 1
                delay = args.retry_delay_seconds * attempt
                retry_after[suite_id] = time.monotonic() + delay
                retry_history.append(
                    {
                        "suite_id": suite_id,
                        "attempt": attempt,
                        "status": status,
                        "exit_code": code,
                        "elapsed": round(elapsed, 1),
                        "reason": "transient transport failure",
                        "archive": str(archive),
                    }
                )
                pending.append(item["suite"])
                pending.sort(key=lambda s: (-estimate_seconds(s), s["id"]))
                print(
                    f"[{now()}] RETRY {suite_id} attempt={attempt + 1}/{args.max_attempts} "
                    f"after={delay}s transient={transient} elapsed={elapsed:.1f}s archive={archive}",
                    flush=True,
                )
            else:
                results[suite_id] = {
                    "status": status,
                    "exit_code": code,
                    "elapsed": round(elapsed, 1),
                    "shard": str(item["shard"]),
                    "detail": detail,
                }
                failed = True
                print(
                    f"[{now()}] FAILURE for {suite_id}: attempt={attempt} transient={transient} "
                    f"detail={detail!r}; shard={item['shard']}",
                    flush=True,
                )

    last_tunnels_ok = None
    while pending or running:
        tunnels_ok = tunnels_ready()
        if tunnels_ok != last_tunnels_ok:
            print(f"[{now()}] TUNNELS ready={tunnels_ok}", flush=True)
            last_tunnels_ok = tunnels_ok
        reap(tunnels_ok)
        if failed:
            pending.clear()
        if not failed:
            for suite in list(pending):
                databases = lock_databases(suite)
                if retry_after.get(suite["id"], 0.0) > time.monotonic():
                    continue
                if not tunnels_ok:
                    break
                if len(running) >= args.max_parallel:
                    break
                if databases & used_databases:
                    continue
                pending.remove(suite)
                suite_id = suite["id"]
                shard = shards_root / safe_name(suite_id)
                command = [
                    pwsh,
                    "-NoProfile",
                    "-NonInteractive",
                    "-ExecutionPolicy",
                    "Bypass",
                    "-File",
                    str(QUALIFY),
                    "-Live",
                    "-ConfigFile",
                    str(CONFIG),
                    "-OutputDirectory",
                    str(shard),
                    "-LiveShard",
                    "-OnlySuiteIds",
                    suite_id,
                ]
                out_path = scheduler_logs / (safe_name(suite_id) + ".runner.log")
                out_file = open(out_path, "w", encoding="utf-8")
                process = subprocess.Popen(
                    command,
                    cwd=str(ROOT),
                    env=env,
                    stdout=out_file,
                    stderr=subprocess.STDOUT,
                    creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
                )
                out_file.close()
                used_databases.update(databases)
                running[process.pid] = {
                    "process": process,
                    "suite": suite,
                    "databases": databases,
                    "shard": shard,
                    "started": time.monotonic(),
                    "out": out_path,
                    "attempt": attempts.get(suite_id, 1),
                }
                print(
                    f"[{now()}] START {suite_id} attempt={attempts.get(suite_id, 1)}/{args.max_attempts} "
                    f"dbs={','.join(sorted(databases))} running={len(running)} pending={len(pending)}",
                    flush=True,
                )
        time.sleep(1.0)

    elapsed = time.monotonic() - started_at
    passed = sum(1 for value in results.values() if value["status"] == "PASS")
    skipped = sum(1 for value in results.values() if value["status"] == "REQUIRES_LIVE")
    print(f"[{now()}] SHARDS FINISHED passed={passed}/{total} elapsed={elapsed:.1f}s", flush=True)
    summary_file = shards_root / "_scheduler" / "scheduler-summary.json"
    summary_file.write_text(
        json.dumps(
            {
                "run_id": args.run_id,
                "passed": passed,
                "requires_live_optional": skipped,
                "total": total,
                "results": results,
                "retries": retry_history,
            },
            indent=2,
        ),
        encoding="utf-8",
    )

    if failed:
        print(f"[{now()}] Not starting master because at least one shard failed.", flush=True)
        return 1
    if args.no_master:
        print(f"[{now()}] --no-master requested; shard directories under {shards_root}", flush=True)
        return 0

    final_dir = ROOT / "target" / "qualification" / args.run_id
    if final_dir.exists():
        print(f"ERROR: master OutputDirectory already exists: {final_dir}", flush=True)
        return 1
    print(f"[{now()}] START MASTER fresh={final_dir}", flush=True)
    master_log = shards_root / "_scheduler" / "master.log"
    master_command = [
        pwsh,
        "-NoProfile",
        "-NonInteractive",
        "-ExecutionPolicy",
        "Bypass",
        "-File",
        str(MASTER),
        "-RunId",
        args.run_id,
        "-ShardsRoot",
        str(shards_root),
    ]
    if args.only:
        master_command.extend(["-OnlySuiteIds", args.only])
    with open(master_log, "w", encoding="utf-8") as log_file:
        completed = subprocess.run(
            master_command,
            cwd=str(ROOT),
            env=master_env(),
            stdout=log_file,
            stderr=subprocess.STDOUT,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
    print(f"[{now()}] MASTER FINISHED exit={completed.returncode} log={master_log}", flush=True)
    if completed.returncode != 0:
        return completed.returncode
    summary = final_dir / "summary.json"
    if not summary.exists():
        print("ERROR: master returned success but summary.json is missing", flush=True)
        return 1
    print(f"[{now()}] SUMMARY {summary}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
