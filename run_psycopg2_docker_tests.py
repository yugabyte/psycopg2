#!/usr/bin/env python3
"""
Psycopg2 Two-Container Docker Test Runner
-----------------------------------------
Runs YugabyteDB in one container and psycopg2 tests in another by executing
Docker commands step-by-step. All logic (build image, test steps) is in this
file; no external Dockerfile or entrypoint script. Test output streams to your
terminal and is written to a log file.

- YSQL Connection Manager is OFF by default (YB_ENABLE_YSQL_CONN_MGR=0). Set to 1 to test with
  connection manager enabled.
- Full test suite runs; only tests that would stop the run (segfault or hang) are excluded
  so the rest can complete (TestConnectionInfo, test_serialisation_failure,
  test_isolation_level_read_committed, test_isolation_level_serializable). No skip_if_crdb logic.
- Full test output is saved to PSYCOPG2_TEST_OUTPUT_LOG (default: psycopg2_test_output.log in repo).
- Run from the psycopg2 repo root, or set PSYCOPG2_DIR to the repo path.
- Setup follows the YugabyteDB psycopg2 fork: YSQL port 5433, user yugabyte, env vars
  per tests/testconfig.py (PSYCOPG2_TESTDB*, PG*). A fresh test DB is used each run
  (drop + create) to avoid DuplicateTable from leftover tables.

Environment variables:
  PSYCOPG2_DIR          Repo root (default: directory of this script).
  PSYCOPG2_TEST_OUTPUT_LOG  Log file path (default: psycopg2_test_output.log in repo).
  NETWORK_NAME          Docker network name (default: psycopg2-test-net).
  YB_CONTAINER          YugabyteDB container name (default: yugabytedb).
  YB_IMAGE              YugabyteDB image (default: yugabytedb/yugabyte:latest).
  YB_WAIT_SEC           Initial wait before checking YSQL (default: 55).
  YB_VERIFY_RETRIES     Retries when checking YSQL (default: 24).
  YB_ENABLE_YSQL_CONN_MGR  Set to 1/true/yes to enable YSQL connection manager (default: 0).
  TEST_TIMEOUT_SEC      Max seconds for test run; 0 = no timeout (default: 600).

Usage: python run_psycopg2_docker_tests.py
       YB_ENABLE_YSQL_CONN_MGR=1 python run_psycopg2_docker_tests.py   # with connection manager
       TEST_TIMEOUT_SEC=300 python run_psycopg2_docker_tests.py       # 5 min timeout
"""

import os
import re
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

# Embedded Dockerfile and entrypoint (no external Dockerfile.test / entrypoint.sh)
DOCKERFILE_CONTENT = r"""
FROM python:3.10-slim

RUN apt-get update && apt-get install -y \
    gcc make libpq-dev python3-dev git postgresql-client \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

RUN git clone https://github.com/yugabyte/psycopg2.git

WORKDIR /app
COPY entrypoint.sh /app/entrypoint.sh
RUN chmod +x /app/entrypoint.sh

ENTRYPOINT ["/app/entrypoint.sh"]
"""

ENTRYPOINT_CONTENT = r"""#!/bin/bash
set -e
cd /app/psycopg2

# YugabyteDB psycopg2 test setup: fresh DB so tests don't see leftover tables (DuplicateTable).
echo "=== Preparing fresh test database (YugabyteDB psycopg2) ==="
PGPASSWORD="$PSYCOPG2_TESTDB_PASSWORD" psql -h "$PSYCOPG2_TESTDB_HOST" -p "$PSYCOPG2_TESTDB_PORT" -U "$PSYCOPG2_TESTDB_USER" -d yugabyte -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = 'psycopg2_test' AND pid <> pg_backend_pid();" 2>/dev/null || true
PGPASSWORD="$PSYCOPG2_TESTDB_PASSWORD" psql -h "$PSYCOPG2_TESTDB_HOST" -p "$PSYCOPG2_TESTDB_PORT" -U "$PSYCOPG2_TESTDB_USER" -d yugabyte -c "DROP DATABASE IF EXISTS psycopg2_test;" 2>/dev/null || true
PGPASSWORD="$PSYCOPG2_TESTDB_PASSWORD" psql -h "$PSYCOPG2_TESTDB_HOST" -p "$PSYCOPG2_TESTDB_PORT" -U "$PSYCOPG2_TESTDB_USER" -d yugabyte -c "CREATE DATABASE psycopg2_test;" || echo "Create failed, continuing..."
# Enable hstore so HstoreTestCase (test_types_extras) can run; repo does this in scripts/build/appveyor.py.
PGPASSWORD="$PSYCOPG2_TESTDB_PASSWORD" psql -h "$PSYCOPG2_TESTDB_HOST" -p "$PSYCOPG2_TESTDB_PORT" -U "$PSYCOPG2_TESTDB_USER" -d psycopg2_test -c "CREATE EXTENSION IF NOT EXISTS hstore;" 2>/dev/null || echo "hstore extension not available, hstore tests may skip."

# Unset PYTHON_VERSION so the Makefile does not use the image's 3.10.20 (python3.10.20 not found).
unset PYTHON_VERSION

echo "=== Building psycopg2 C extension ==="
make

echo "=== Running full test suite (excluding only tests that segfault/hang so the run completes) ==="
# Exclude tests that stop further execution: TestConnectionInfo (segfault), test_serialisation_failure (hang),
# test_isolation_level_read_committed / test_isolation_level_serializable (can hang on YugabyteDB).
BUILD_DIR="build/lib.$(python3 -c 'import sys; print("%d.%d" % sys.version_info[:2])')"
PYTHONPATH="$BUILD_DIR:." python3 -c '
import sys
import unittest
import tests
suite = tests.test_suite()

def filter_suite(suite, exclude_substrings):
    out = unittest.TestSuite()
    for item in suite:
        if hasattr(item, "_tests"):
            out.addTests(filter_suite(item, exclude_substrings))
        else:
            tid = getattr(item, "id", lambda: str(item))()
            if not any(ex in tid for ex in exclude_substrings):
                out.addTest(item)
    return out

EXCLUDE = [
    "TestConnectionInfo",
    "test_serialisation_failure",
    "test_isolation_level_read_committed",
    "test_isolation_level_serializable",
]
suite = filter_suite(suite, EXCLUDE)
result = unittest.TextTestRunner(verbosity=2).run(suite)
sys.exit(0 if result.wasSuccessful() else 1)
'
"""


def extract_failures_from_output(output: str) -> list[tuple[str, str]]:
    """
    Parse unittest verbose output; return list of (test_id, message) for each FAIL/ERROR.
    Only the failed test name is used; we do not use preceding lines as "context" (those
    are other test results and would be misleading). If there are traceback/error lines
    immediately after the FAIL/ERROR, we capture those; otherwise message is empty.
    """
    failures: list[tuple[str, str]] = []
    lines = output.splitlines()

    i = 0
    while i < len(lines):
        line = lines[i]
        # unittest verbose: "test_foo (tests.test_connection.ConnectionTests) ... FAIL"
        fail_match = re.match(
            r"^(\S+)\s+\(([^)]+)\)\s+\.\.\.\s+(FAIL|ERROR)\s*$",
            line.strip(),
        )
        if fail_match:
            test_id = f"{fail_match.group(1)} ({fail_match.group(2)})"
            # Collect any traceback/error lines that follow (indented or Traceback/Error)
            i += 1
            context_lines: list[str] = []
            while i < len(lines):
                next_line = lines[i]
                stripped = next_line.strip()
                if not stripped:
                    i += 1
                    continue
                if re.match(r"^test_\w+\s+\([^)]+\)\s+\.\.\.", next_line):
                    break
                if next_line.startswith(" ") or stripped.startswith("File ") or "Error" in stripped or "Traceback" in stripped or "Exception" in stripped:
                    context_lines.append(next_line.rstrip())
                    i += 1
                else:
                    break
            msg = "\n".join(context_lines).strip() if context_lines else ""
            failures.append((test_id, msg))
            continue
        i += 1

    return failures


def run(cmd: list[str], *, check: bool = True, capture: bool = False) -> subprocess.CompletedProcess:
    """Run a command. By default, fail on non-zero exit and stream output."""
    return subprocess.run(
        cmd,
        check=check,
        capture_output=capture,
        text=True,
    )


def run_ignore_failure(cmd: list[str]) -> None:
    """Run a command and ignore failures (e.g. cleanup when container may not exist)."""
    subprocess.run(cmd, capture_output=True, text=True)


def main() -> int:
    # Config (override via env)
    psycopg2_dir = Path(os.environ.get("PSYCOPG2_DIR", str(Path(__file__).resolve().parent)))
    log_file_path = os.environ.get(
        "PSYCOPG2_TEST_OUTPUT_LOG",
        str(psycopg2_dir / "psycopg2_test_output.log"),
    )
    network_name = os.environ.get("NETWORK_NAME", "psycopg2-test-net")
    yb_container = os.environ.get("YB_CONTAINER", "yugabytedb")
    yb_image = os.environ.get("YB_IMAGE", "yugabytedb/yugabyte:latest")
    yb_wait_sec = int(os.environ.get("YB_WAIT_SEC", "55"))
    yb_verify_retries = int(os.environ.get("YB_VERIFY_RETRIES", "24"))
    test_timeout_sec = int(os.environ.get("TEST_TIMEOUT_SEC", "600"))  # 0 = no timeout
    enable_conn_mgr = os.environ.get("YB_ENABLE_YSQL_CONN_MGR", "0").lower() in ("1", "true", "yes")

    print("=== Psycopg2 Docker Test Runner ===")
    print(f"PSYCOPG2_DIR={psycopg2_dir}")
    print(f"Log file: {log_file_path}")
    print(f"Connection manager (YB_ENABLE_YSQL_CONN_MGR): {'enabled' if enable_conn_mgr else 'disabled'}")
    if test_timeout_sec > 0:
        print(f"Test timeout: {test_timeout_sec}s (set TEST_TIMEOUT_SEC=0 for no timeout)")
    print()

    # --- Step 0: Cleanup any previous run ---
    print("[0/7] Cleaning up any existing containers/network...")
    run_ignore_failure(["docker", "rm", "-f", "psycopg2-test-runner", yb_container])
    run_ignore_failure(["docker", "network", "rm", network_name])
    print()

    # --- Step 1: Create network ---
    print(f"[1/7] Creating Docker network: {network_name}")
    run(["docker", "network", "create", network_name])
    print()

    # --- Step 2: Start YugabyteDB (with optional connection manager) ---
    yugabyted_args = ["bin/yugabyted", "start", "--background=false"]
    if enable_conn_mgr:
        yugabyted_args.append("--tserver_flags=enable_ysql_conn_mgr=true")
        print("[2/7] Starting YugabyteDB (YSQL Connection Manager enabled)...")
    else:
        print("[2/7] Starting YugabyteDB (YSQL Connection Manager disabled)...")
    run([
        "docker", "run", "-d",
        "--name", yb_container,
        "--network", network_name,
        "-p", "5433:5433", "-p", "7000:7000", "-p", "9000:9000",
        yb_image,
        *yugabyted_args,
    ])
    print()

    # --- Step 3: Wait for YugabyteDB YSQL ---
    print(f"[3/7] Waiting {yb_wait_sec}s for YugabyteDB, then verifying YSQL (up to {yb_verify_retries} retries)...")
    time.sleep(yb_wait_sec)
    for attempt in range(1, yb_verify_retries + 1):
        result = subprocess.run(
            [
                "docker", "exec", yb_container,
                "/home/yugabyte/bin/ysqlsh", "-h", yb_container, "-p", "5433",
                "-U", "yugabyte", "-c", "SELECT 1;",
            ],
            capture_output=True,
            text=True,
        )
        if result.returncode == 0:
            print("YSQL is ready.")
            break
        if attempt < yb_verify_retries:
            print(f"  YSQL not ready yet ({attempt}/{yb_verify_retries}), retrying in 5s...")
            time.sleep(5)
        else:
            print("YugabyteDB YSQL did not become ready. Try increasing YB_WAIT_SEC or YB_VERIFY_RETRIES.")
            print(result.stderr or result.stdout)
            print("  Check: docker logs", yb_container)
            run_ignore_failure(["docker", "rm", "-f", yb_container])
            run_ignore_failure(["docker", "network", "rm", network_name])
            return 1
    print()

    # --- Step 4: Fresh test database (drop + create, per YugabyteDB psycopg2 test setup) ---
    # A clean DB avoids DuplicateTable (e.g. testfast, scrollable) from previous runs.
    print("[4/7] Preparing fresh psycopg2_test database (drop if exists, then create)...")
    run_ignore_failure([
        "docker", "exec", yb_container,
        "/home/yugabyte/bin/ysqlsh", "-h", yb_container, "-p", "5433",
        "-U", "yugabyte", "-d", "yugabyte",
        "-c", "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = 'psycopg2_test' AND pid <> pg_backend_pid();",
    ])
    run_ignore_failure([
        "docker", "exec", yb_container,
        "/home/yugabyte/bin/ysqlsh", "-h", yb_container, "-p", "5433",
        "-U", "yugabyte", "-d", "yugabyte",
        "-c", "DROP DATABASE IF EXISTS psycopg2_test;",
    ])
    run([
        "docker", "exec", yb_container,
        "/home/yugabyte/bin/ysqlsh", "-h", yb_container, "-p", "5433",
        "-U", "yugabyte", "-d", "yugabyte",
        "-c", "CREATE DATABASE psycopg2_test;",
    ])
    # Enable hstore in test DB (repo does this in scripts/build/appveyor.py); ignore if not supported.
    run_ignore_failure([
        "docker", "exec", yb_container,
        "/home/yugabyte/bin/ysqlsh", "-h", yb_container, "-p", "5433",
        "-U", "yugabyte", "-d", "psycopg2_test",
        "-c", "CREATE EXTENSION IF NOT EXISTS hstore;",
    ])
    print()

    # --- Step 5: Build test-runner image (Dockerfile and entrypoint embedded in this script) ---
    print("[5/7] Building psycopg2 test-runner image...")
    with tempfile.TemporaryDirectory(prefix="psycopg2_docker_") as build_dir:
        build_path = Path(build_dir)
        (build_path / "Dockerfile").write_text(DOCKERFILE_CONTENT.strip(), encoding="utf-8")
        (build_path / "entrypoint.sh").write_text(ENTRYPOINT_CONTENT.strip(), encoding="utf-8")
        run([
            "docker", "build",
            "-f", str(build_path / "Dockerfile"),
            "-t", "psycopg2-test-runner",
            str(build_path),
        ])
    print()

    # --- Step 6: Run tests (stream output, optional timeout) ---
    print("[6/7] Running psycopg2 tests (output below; full log written to file)...")
    print()
    # YugabyteDB psycopg2: testconfig.py uses PSYCOPG2_TESTDB* with PG* fallbacks.
    test_env = [
        ("PSYCOPG2_TESTDB", "psycopg2_test"),
        ("PSYCOPG2_TESTDB_HOST", yb_container),
        ("PSYCOPG2_TESTDB_PORT", "5433"),
        ("PSYCOPG2_TESTDB_USER", "yugabyte"),
        ("PSYCOPG2_TESTDB_PASSWORD", ""),
        ("PGHOST", yb_container),
        ("PGPORT", "5433"),
        ("PGUSER", "yugabyte"),
        ("PGPASSWORD", ""),
    ]
    cmd = [
        "docker", "run", "--rm",
        "--name", "psycopg2-test-runner",
        "--network", network_name,
        *[arg for pair in test_env for arg in ("-e", f"{pair[0]}={pair[1]}")],
        "psycopg2-test-runner",
    ]
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )
    result: int = 1

    def stream_output():
        with open(log_file_path, "w", encoding="utf-8") as logf:
            for line in proc.stdout:
                logf.write(line)
                logf.flush()
                print(line, end="")

    reader = threading.Thread(target=stream_output, daemon=True)
    reader.start()
    try:
        if test_timeout_sec > 0:
            proc.wait(timeout=test_timeout_sec)
            result = proc.returncode
        else:
            result = proc.wait()
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()
        print()
        print(f"Tests timed out after {test_timeout_sec}s (e.g. test_isolation_level_read_committed may hang).")
        print(f"See full output in: {log_file_path}")
        result = -1
    except KeyboardInterrupt:
        proc.terminate()
        proc.wait()
        result = -1
    reader.join(timeout=5)

    # Failure summary from log file
    try:
        with open(log_file_path, encoding="utf-8") as f:
            captured = f.read()
    except OSError:
        captured = ""
    failures = extract_failures_from_output(captured)
    print()
    print("=" * 70)
    print(f"Full test log saved to: {log_file_path}")
    print("=" * 70)
    if failures:
        print()
        print("FAILURE SUMMARY")
        print("-" * 70)
        for idx, (test_id, msg) in enumerate(failures, 1):
            print(f"  {idx}. {test_id}")
            if msg.strip():
                for m in msg.splitlines():
                    print(f"     {m}")
            else:
                print("     (see log file for details)")
        print()
        print("-" * 70)
        print(f"Total failures: {len(failures)} — see log file for full output.")
    print()

    # --- Step 7: Cleanup ---
    print("[7/7] Cleaning up containers and network...")
    run_ignore_failure(["docker", "rm", "-f", yb_container])
    run_ignore_failure(["docker", "network", "rm", network_name])
    print("Done.")

    return result if result is not None else 0


if __name__ == "__main__":
    sys.exit(main())
