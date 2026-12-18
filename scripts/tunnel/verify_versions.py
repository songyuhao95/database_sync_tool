#!/usr/bin/env python3
"""End-to-end version probe for the six CDC test tunnels.

Connects only to 127.0.0.1 local forward ports. MySQL versions are read from
the unauthenticated server handshake; PostgreSQL versions are queried with
psycopg using the test accounts already declared in scripts/test.txt.
No credentials, hostnames or connection details are printed or written.
"""
from __future__ import annotations

import socket
import struct
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
TEST_CONFIG = REPO_ROOT / "scripts" / "test.txt"

MYSQL_TARGETS = [
    (33061, "MySQL", "5.7"),
    (33062, "MySQL", "8.0"),
    (33063, "MySQL", "8.4"),
]
PG_TARGETS = [
    (54321, "PostgreSQL", "15", ""),
    (54322, "PostgreSQL", "16", "16"),
    (54323, "PostgreSQL", "17", "17"),
]


def load_test_config() -> dict[str, str]:
    values: dict[str, str] = {}
    for raw in TEST_CONFIG.read_text(encoding="utf-8-sig").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        if key:
            values[key] = value
    return values


def recv_exact(sock: socket.socket, count: int) -> bytes:
    chunks: list[bytes] = []
    remaining = count
    while remaining > 0:
        chunk = sock.recv(remaining)
        if not chunk:
            raise ConnectionError("connection closed before handshake completed")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def probe_mysql(port: int, timeout: float = 8.0) -> str:
    """Read the server greeting packet (protocol 10) and return its version string."""
    with socket.create_connection(("127.0.0.1", port), timeout=timeout) as sock:
        sock.settimeout(timeout)
        header = recv_exact(sock, 4)
        payload_len = header[0] | (header[1] << 8) | (header[2] << 16)
        payload = recv_exact(sock, payload_len)
        if not payload or payload[0] != 0x0A:
            raise ValueError("unexpected MySQL greeting packet")
        end = payload.index(0, 1)
        return payload[1:end].decode("ascii", "replace")


def probe_pg(port: int, env: dict[str, str], suffix: str) -> tuple[str, str, str | None]:
    """Return (version, role_used, error_class_or_None) using psycopg."""
    import psycopg  # imported lazily so MySQL probes still work without it

    roles = [
        ("admin", f"PG_CDC{suffix}_ADMIN_USER"),
        ("reader", f"PG_CDC{suffix}_READER_USER"),
        ("writer", f"PG_CDC{suffix}_WRITER_USER"),
    ]
    password_key = f"PG_CDC{suffix}_TEST_PASSWORD"
    password = env.get(password_key, "")
    errors: list[str] = []
    for role, user_key in roles:
        user = env.get(user_key, "")
        if not user:
            continue
        try:
            with psycopg.connect(
                host="127.0.0.1",
                port=port,
                user=user,
                password=password,
                dbname="postgres",
                connect_timeout=8,
                application_name="cdc_tunnel_version_probe",
            ) as conn:
                with conn.cursor() as cur:
                    cur.execute("SHOW server_version")
                    row = cur.fetchone()
                    version = str(row[0]) if row and row[0] is not None else ""
                    conn.rollback()
                return version, role, None
        except Exception as exc:  # noqa: BLE001 - only safe class/sqlstate are reported
            sqlstate = getattr(exc, "sqlstate", None)
            errors.append(f"{role}:{type(exc).__name__}" + (f"/{sqlstate}" if sqlstate else ""))
    return "", "-", ";".join(errors) if errors else "no-candidate-account"


def version_matches(observed: str, expected: str) -> bool:
    parts = expected.split(".")
    prefix = tuple(int(p) for p in parts)
    nums: list[int] = []
    for token in observed.split("-", 1)[0].split("."):
        digits = ""
        for ch in token:
            if ch.isdigit():
                digits += ch
            else:
                break
        if not digits:
            break
        nums.append(int(digits))
    return tuple(nums[: len(prefix)]) == prefix


def main() -> int:
    env = load_test_config()
    failures = 0
    print("localPort  engine      expected  observed                          match  detail")
    for port, engine, expected in MYSQL_TARGETS:
        try:
            observed = probe_mysql(port)
            ok = version_matches(observed, expected)
            detail = "handshake"
        except Exception as exc:  # noqa: BLE001
            observed = "-"
            ok = False
            detail = type(exc).__name__
        if not ok:
            failures += 1
        print(f"{port:<10} {engine:<11} {expected:<9} {observed:<33} {str(ok):<6} {detail}")
    for port, engine, expected, suffix in PG_TARGETS:
        try:
            observed, role, err = probe_pg(port, env, suffix)
            ok = version_matches(observed, expected)
            detail = f"role={role}" if err is None else f"role={role} errors={err}"
        except Exception as exc:  # noqa: BLE001
            observed = "-"
            ok = False
            detail = f"driver:{type(exc).__name__}"
        if not ok:
            failures += 1
        print(f"{port:<10} {engine:<11} {expected:<9} {observed:<33} {str(ok):<6} {detail}")
    print(f"RESULT: {'PASS' if failures == 0 else 'FAIL'} (matched {6 - failures}/6)")
    return 0 if failures == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
