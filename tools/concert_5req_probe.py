#!/usr/bin/env python3
"""
Probe 5 Concert websocket requests N times and print failure statistics.

Target requests:
  1) req_login_api
  2) req_get_worker
  3) req_get_resource
  4) req_compose_job
  5) req_get_report

Usage example:
  python3 tools/concert_5req_probe.py \
    --concert-ip 192.168.0.134 --concert-port 20002 \
    --api-key <API_KEY> \
    --worker-name GC250-02 \
    --resource-name cnc01 \
    --task-name MOMA_liops \
    --iterations 10

NOTE:
  req_compose_job will create real jobs unless you pass --skip-compose.
"""

from __future__ import annotations

import argparse
import copy
import datetime as dt
import json
import sys
import time
import uuid
from collections import Counter
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Optional, Tuple

import websocket


def as_text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value.strip()
    return str(value).strip()


class ConcertClient:
    def __init__(self, ip: str, port: int, timeout: float):
        self._uri = f"ws://{ip}:{port}"
        self._timeout = timeout
        self._ws: Optional[websocket.WebSocket] = None

    def connect(self) -> None:
        self._ws = websocket.create_connection(self._uri, timeout=self._timeout)
        self._ws.settimeout(self._timeout)

    def close(self) -> None:
        if self._ws is not None:
            try:
                self._ws.close()
            except Exception:
                pass
            self._ws = None

    def request(self, method: str, params: Optional[Dict[str, Any]] = None, timeout: Optional[float] = None) -> Dict[str, Any]:
        if self._ws is None:
            raise RuntimeError("websocket not connected")

        req_id = str(uuid.uuid4())
        msg = {
            "uuid": req_id,
            "method": method,
            "params": params or {},
            "timestamp": 0,
        }
        self._ws.send(json.dumps(msg))

        deadline = time.time() + (timeout if timeout is not None else self._timeout)
        while time.time() < deadline:
            remain = max(0.05, deadline - time.time())
            self._ws.settimeout(remain)
            raw = self._ws.recv()
            try:
                data = json.loads(raw)
            except Exception:
                continue
            if data.get("uuid") == req_id:
                return data

        raise TimeoutError(f"timeout waiting response for {method}")


@dataclass
class MethodStats:
    name: str
    success: int = 0
    fail: int = 0
    codes: Counter = field(default_factory=Counter)
    messages: Counter = field(default_factory=Counter)


class ProbeRunner:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.latest_worker_id: Optional[str] = None
        self.latest_resource_id: Optional[str] = None
        self.latest_report_id: Optional[str] = as_text(args.report_id) or None
        self.stats: Dict[str, MethodStats] = {}

    @staticmethod
    def _extract_error(resp: Optional[Dict[str, Any]], exc: Optional[Exception] = None) -> Tuple[str, str]:
        if exc is not None:
            return "EXCEPTION", as_text(exc)
        if not isinstance(resp, dict):
            return "NO_RESPONSE", "response is not dict"

        err = resp.get("error")
        if isinstance(err, dict):
            code = as_text(err.get("code")) or "NO_CODE"
            msg = as_text(err.get("message") or err.get("description") or err)
            return code, msg or "unknown error"
        if err is not None:
            return "NO_CODE", as_text(err) or "unknown error"
        return "UNKNOWN", "request failed without error payload"

    def _call_with_session(self, method: str, params: Dict[str, Any]) -> Tuple[bool, Optional[Dict[str, Any]], str, str]:
        client = ConcertClient(self.args.concert_ip, self.args.concert_port, self.args.request_timeout)
        try:
            client.connect()
            if method != "req_login_api":
                login_resp = client.request("req_login_api", {"apikey": self.args.api_key}, timeout=10.0)
                if not login_resp.get("isSuccess", False):
                    code, msg = self._extract_error(login_resp)
                    return False, None, f"LOGIN_{code}", f"login failed before {method}: {msg}"
            resp = client.request(method, params)
            if resp.get("isSuccess", False):
                return True, resp, "", ""
            code, msg = self._extract_error(resp)
            return False, resp, code, msg
        except Exception as exc:
            code, msg = self._extract_error(None, exc)
            return False, None, code, msg
        finally:
            client.close()

    def _ensure_stats(self, method: str) -> MethodStats:
        if method not in self.stats:
            self.stats[method] = MethodStats(name=method)
        return self.stats[method]

    def _record(self, method: str, ok: bool, code: str = "", msg: str = "") -> None:
        st = self._ensure_stats(method)
        if ok:
            st.success += 1
        else:
            st.fail += 1
            st.codes[code or "UNKNOWN"] += 1
            if msg:
                st.messages[msg] += 1

    @staticmethod
    def _deep_replace(obj: Any, repl: Dict[str, str]) -> Any:
        if isinstance(obj, dict):
            return {k: ProbeRunner._deep_replace(v, repl) for k, v in obj.items()}
        if isinstance(obj, list):
            return [ProbeRunner._deep_replace(v, repl) for v in obj]
        if isinstance(obj, str):
            out = obj
            for key, val in repl.items():
                out = out.replace(key, val)
            return out
        return obj

    def _parse_compose_args(self) -> Dict[str, Any]:
        raw = self.args.compose_args_json
        try:
            base = json.loads(raw)
        except Exception as exc:
            raise RuntimeError(f"invalid --compose-args-json: {exc}")
        if not isinstance(base, dict):
            raise RuntimeError("--compose-args-json must be a JSON object")

        repl = {
            "__RESOURCE_NAME__": as_text(self.args.resource_name),
            "__RESOURCE_ID__": as_text(self.latest_resource_id or ""),
            "__WORKER_ID__": as_text(self.latest_worker_id or ""),
            "__TASK_NAME__": as_text(self.args.task_name),
            "__LOGIN_ID__": as_text(self.args.worker_name),
        }
        return self._deep_replace(base, repl)

    def run_login(self) -> None:
        m = "req_login_api"
        for i in range(1, self.args.iterations + 1):
            ok, _, code, msg = self._call_with_session(m, {"apikey": self.args.api_key})
            self._record(m, ok, code, msg)
            if ok:
                print(f"[{m} #{i:02d}] OK")
            else:
                print(f"[{m} #{i:02d}] FAIL code={code} msg={msg}")

    def run_get_worker(self) -> None:
        m = "req_get_worker"
        for i in range(1, self.args.iterations + 1):
            ok, resp, code, msg = self._call_with_session(m, {"name": self.args.worker_name})
            if ok and isinstance(resp, dict):
                payload = resp.get("payload") or {}
                wid = payload.get("id") or payload.get("_id")
                if wid:
                    self.latest_worker_id = as_text(wid)
            self._record(m, ok, code, msg)
            if ok:
                print(f"[{m} #{i:02d}] OK worker_id={self.latest_worker_id or '-'}")
            else:
                print(f"[{m} #{i:02d}] FAIL code={code} msg={msg}")

    def run_get_resource(self) -> None:
        m = "req_get_resource"
        for i in range(1, self.args.iterations + 1):
            ok, resp, code, msg = self._call_with_session(m, {"name": self.args.resource_name})
            if ok and isinstance(resp, dict):
                payload = resp.get("payload") or {}
                rid = payload.get("id") or payload.get("_id")
                if rid:
                    self.latest_resource_id = as_text(rid)
            self._record(m, ok, code, msg)
            if ok:
                print(f"[{m} #{i:02d}] OK resource_id={self.latest_resource_id or '-'}")
            else:
                print(f"[{m} #{i:02d}] FAIL code={code} msg={msg}")

    def run_compose(self) -> None:
        m = "req_compose_job"
        if self.args.skip_compose:
            print(f"[{m}] SKIPPED (--skip-compose)")
            return

        for i in range(1, self.args.iterations + 1):
            if not self.latest_worker_id:
                # try resolve once quickly
                ok_w, resp_w, code_w, msg_w = self._call_with_session("req_get_worker", {"name": self.args.worker_name})
                if ok_w and isinstance(resp_w, dict):
                    payload_w = resp_w.get("payload") or {}
                    wid = payload_w.get("id") or payload_w.get("_id")
                    if wid:
                        self.latest_worker_id = as_text(wid)
                else:
                    self._record(m, False, f"PREP_{code_w}", msg_w)
                    print(f"[{m} #{i:02d}] FAIL code=PREP_{code_w} msg={msg_w}")
                    continue

            try:
                compose_args = self._parse_compose_args()
            except Exception as exc:
                self._record(m, False, "BAD_COMPOSE_ARGS", as_text(exc))
                print(f"[{m} #{i:02d}] FAIL code=BAD_COMPOSE_ARGS msg={exc}")
                continue

            params = {
                "title": f"probe_compose_{int(time.time())}_{i}",
                "worker": self.latest_worker_id,
                "task": self.args.task_name,
                "instructions": [
                    {
                        "id": str(uuid.uuid4()),
                        "func_name": self.args.compose_func,
                        "args": compose_args,
                    }
                ],
                "priority": -1,
            }
            ok, resp, code, msg = self._call_with_session(m, params)
            if ok and isinstance(resp, dict):
                payload = resp.get("payload") or {}
                rid = payload.get("id") or payload.get("_id") or payload.get("report_id")
                if rid:
                    self.latest_report_id = as_text(rid)
            self._record(m, ok, code, msg)
            if ok:
                print(f"[{m} #{i:02d}] OK report_id={self.latest_report_id or '-'}")
            else:
                print(f"[{m} #{i:02d}] FAIL code={code} msg={msg}")

    def _resolve_report_id_for_probe(self) -> Optional[str]:
        if self.latest_report_id:
            return self.latest_report_id

        # try latest report today for this worker
        if not self.latest_worker_id:
            return None
        yyyymmdd = dt.datetime.now().strftime("%Y%m%d")
        ok, resp, _, _ = self._call_with_session("req_get_reports", {"yyyymmdd": yyyymmdd})
        if not ok or not isinstance(resp, dict):
            return None
        payload = resp.get("payload") or []
        if not isinstance(payload, list):
            return None

        target_reports = [
            r for r in payload
            if isinstance(r, dict) and as_text(r.get("worker")) == as_text(self.latest_worker_id)
        ]
        if not target_reports:
            return None

        target_reports.sort(
            key=lambda r: as_text(r.get("finished_at") or r.get("updated_at") or r.get("created_at")),
            reverse=True,
        )
        rid = target_reports[0].get("id") or target_reports[0].get("_id")
        return as_text(rid) or None

    def run_get_report(self) -> None:
        m = "req_get_report"
        report_id = self._resolve_report_id_for_probe()
        if not report_id:
            for i in range(1, self.args.iterations + 1):
                self._record(m, False, "NO_REPORT_ID", "report_id is not available")
                print(f"[{m} #{i:02d}] FAIL code=NO_REPORT_ID msg=report_id is not available")
            return

        for i in range(1, self.args.iterations + 1):
            ok, _, code, msg = self._call_with_session(m, {"id": report_id})
            self._record(m, ok, code, msg)
            if ok:
                print(f"[{m} #{i:02d}] OK report_id={report_id}")
            else:
                print(f"[{m} #{i:02d}] FAIL code={code} msg={msg}")

    def print_summary(self) -> None:
        print("\n" + "=" * 90)
        print("SUMMARY")
        print("=" * 90)
        ordered = [
            "req_login_api",
            "req_get_worker",
            "req_get_resource",
            "req_compose_job",
            "req_get_report",
        ]
        for name in ordered:
            st = self.stats.get(name)
            if st is None:
                print(f"- {name}: not executed")
                continue
            total = st.success + st.fail
            print(f"- {name}: total={total}, success={st.success}, fail={st.fail}")
            if st.fail:
                print("    error_codes:")
                for code, cnt in st.codes.most_common():
                    print(f"      {code}: {cnt}")
                print("    sample_messages:")
                for msg, cnt in st.messages.most_common(5):
                    print(f"      ({cnt}) {msg}")
        print("=" * 90)


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Probe Concert 5 requests repeatedly")
    p.add_argument("--concert-ip", default="192.168.0.134")
    p.add_argument("--concert-port", type=int, default=20002)
    p.add_argument("--api-key", required=True)
    p.add_argument("--worker-name", required=True)
    p.add_argument("--resource-name", required=True)
    p.add_argument("--task-name", required=True)
    p.add_argument("--report-id", default="")
    p.add_argument("--iterations", type=int, default=10)
    p.add_argument("--request-timeout", type=float, default=10.0)
    p.add_argument("--compose-func", default="park")
    p.add_argument(
        "--compose-args-json",
        default='{"resource":"__RESOURCE_NAME__","method":"station","direction":"backward","move_direction":"backward","finishing_timeout":-1,"do_move":true}',
        help="JSON object for instruction args (supports placeholders: __RESOURCE_NAME__, __RESOURCE_ID__, __WORKER_ID__, __TASK_NAME__, __LOGIN_ID__)",
    )
    p.add_argument("--skip-compose", action="store_true", help="Skip req_compose_job probe (safer)")
    return p


def main() -> int:
    args = build_arg_parser().parse_args()
    if args.iterations <= 0:
        print("--iterations must be > 0", file=sys.stderr)
        return 2

    print("=" * 90)
    print("Concert 5-request probe start")
    print(f"target={args.concert_ip}:{args.concert_port}, iterations={args.iterations}")
    print(f"worker={args.worker_name}, resource={args.resource_name}, task={args.task_name}")
    if not args.skip_compose:
        print("WARNING: req_compose_job probe is ENABLED (real jobs may be created).")
    print("=" * 90)

    runner = ProbeRunner(args)
    runner.run_login()
    runner.run_get_worker()
    runner.run_get_resource()
    runner.run_compose()
    runner.run_get_report()
    runner.print_summary()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
