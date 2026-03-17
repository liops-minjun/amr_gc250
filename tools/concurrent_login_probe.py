#!/usr/bin/env python3
"""
Concurrent Concert login probe.

Purpose:
- Simulate multiple clients logging in at the same time via req_login_api
- Measure success/failure rate and error codes (e.g. SAS0014)

Example:
  python3 tools/concurrent_login_probe.py \
    --concert-ip 192.168.0.134 \
    --concert-port 20002 \
    --api-key <API_KEY> \
    --clients 2 \
    --rounds 50 \
    --hold-ms 150
"""

from __future__ import annotations

import argparse
import json
import threading
import time
import uuid
from collections import Counter, defaultdict
from dataclasses import dataclass
from typing import Any, Dict, List, Tuple

import websocket


@dataclass
class AttemptResult:
    round_idx: int
    client_idx: int
    ok: bool
    code: str
    message: str
    elapsed_ms: float


def _as_text(v: Any) -> str:
    if v is None:
        return ""
    if isinstance(v, str):
        return v.strip()
    return str(v).strip()


def _extract_error(resp: Dict[str, Any] | None, exc: Exception | None = None) -> Tuple[str, str]:
    if exc is not None:
        return "EXCEPTION", _as_text(exc)
    if not isinstance(resp, dict):
        return "NO_RESPONSE", "response is not dict"

    err = resp.get("error")
    if isinstance(err, dict):
        code = _as_text(err.get("code")) or "NO_CODE"
        msg = _as_text(err.get("message") or err.get("description") or err)
        return code, msg or "unknown error"
    if err is not None:
        return "NO_CODE", _as_text(err) or "unknown error"

    return "UNKNOWN", "request failed without error payload"


def _login_once(uri: str, api_key: str, timeout: float, hold_sec: float) -> Tuple[bool, str, str, float]:
    ws = None
    t0 = time.time()
    try:
        ws = websocket.create_connection(uri, timeout=timeout)
        ws.settimeout(timeout)
        req_id = f"login_{uuid.uuid4()}"
        msg = {
            "uuid": req_id,
            "method": "req_login_api",
            "params": {"apikey": api_key},
            "timestamp": 0,
        }
        ws.send(json.dumps(msg, ensure_ascii=False))

        while True:
            raw = ws.recv()
            data = json.loads(raw)
            if data.get("uuid") != req_id:
                continue

            elapsed_ms = (time.time() - t0) * 1000.0
            if data.get("isSuccess", False):
                if hold_sec > 0:
                    time.sleep(hold_sec)
                return True, "OK", "", elapsed_ms

            code, message = _extract_error(data)
            return False, code, message, elapsed_ms

    except Exception as exc:
        elapsed_ms = (time.time() - t0) * 1000.0
        code, message = _extract_error(None, exc)
        return False, code, message, elapsed_ms
    finally:
        try:
            if ws is not None:
                ws.close()
        except Exception:
            pass


def _worker(
    client_idx: int,
    rounds: int,
    uri: str,
    api_key: str,
    timeout: float,
    hold_sec: float,
    start_barrier: threading.Barrier,
    out: List[AttemptResult],
    out_lock: threading.Lock,
) -> None:
    for r in range(1, rounds + 1):
        # all clients start each round together
        start_barrier.wait()
        ok, code, msg, elapsed = _login_once(uri, api_key, timeout, hold_sec)
        item = AttemptResult(
            round_idx=r,
            client_idx=client_idx,
            ok=ok,
            code=code,
            message=msg,
            elapsed_ms=elapsed,
        )
        with out_lock:
            out.append(item)


def main() -> int:
    p = argparse.ArgumentParser(description="Concurrent req_login_api probe")
    p.add_argument("--concert-ip", required=True, help="Concert websocket IP")
    p.add_argument("--concert-port", type=int, default=20002, help="Concert websocket port")
    p.add_argument("--api-key", required=True, help="Concert API key for req_login_api")
    p.add_argument("--clients", type=int, default=2, help="Concurrent client count")
    p.add_argument("--rounds", type=int, default=20, help="Number of synchronized rounds")
    p.add_argument("--timeout", type=float, default=5.0, help="Per-attempt socket timeout (sec)")
    p.add_argument("--hold-ms", type=int, default=0, help="Keep socket open after success (ms)")
    args = p.parse_args()

    uri = f"ws://{args.concert_ip}:{args.concert_port}"
    hold_sec = max(0.0, args.hold_ms / 1000.0)

    print("=" * 96)
    print("Concurrent Concert Login Probe")
    print(f"target={uri} clients={args.clients} rounds={args.rounds} timeout={args.timeout}s hold={args.hold_ms}ms")
    print("=" * 96)

    results: List[AttemptResult] = []
    lock = threading.Lock()
    barrier = threading.Barrier(args.clients)

    threads = [
        threading.Thread(
            target=_worker,
            args=(i + 1, args.rounds, uri, args.api_key, args.timeout, hold_sec, barrier, results, lock),
            daemon=True,
        )
        for i in range(args.clients)
    ]

    t0 = time.time()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    total_ms = (time.time() - t0) * 1000.0

    # sort output for readability
    results.sort(key=lambda x: (x.round_idx, x.client_idx))

    # per attempt output
    for r in results:
        state = "OK" if r.ok else "FAIL"
        tail = "" if r.ok else f" code={r.code} msg={r.message}"
        print(f"[round {r.round_idx:03d}] client#{r.client_idx:02d} {state} {r.elapsed_ms:.1f}ms{tail}")

    total = len(results)
    success = sum(1 for r in results if r.ok)
    fail = total - success
    err_codes = Counter(r.code for r in results if not r.ok)
    err_msgs = Counter(r.message for r in results if not r.ok)
    per_client = defaultdict(lambda: {"ok": 0, "fail": 0})
    for r in results:
        if r.ok:
            per_client[r.client_idx]["ok"] += 1
        else:
            per_client[r.client_idx]["fail"] += 1

    print("\n" + "=" * 96)
    print("SUMMARY")
    print("=" * 96)
    print(f"total={total}, success={success}, fail={fail}, elapsed={total_ms:.1f}ms")
    for cid in sorted(per_client):
        c = per_client[cid]
        print(f"- client#{cid:02d}: success={c['ok']} fail={c['fail']}")

    if fail:
        print("error codes:")
        for code, cnt in err_codes.most_common():
            print(f"  - {code}: {cnt}")
        print("sample messages:")
        for msg, cnt in err_msgs.most_common(10):
            print(f"  - ({cnt}) {msg}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
