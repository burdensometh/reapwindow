"""End-to-end checks for failure_mode "stop" scheduling and crash recovery."""

import argparse
from contextlib import contextmanager
import json
from pathlib import Path
import select
import signal
import subprocess
import tempfile
import time
import urllib.error
import urllib.request


SOURCE = Path(__file__).resolve().parents[1]


@contextmanager
def serve(binary, state, parallel=2, poll_ms=15):
    proc = subprocess.Popen(
        [str(binary), "serve", "-listen", "127.0.0.1:0", "-state", str(state),
         "-parallel", str(parallel), "-poll", f"{poll_ms}ms"],
        stdout=subprocess.PIPE,
    )
    try:
        ready, _, _ = select.select([proc.stdout], [], [], 6)
        assert ready, "listener did not start"
        line = proc.stdout.readline().decode().strip()
        assert line.startswith("REAPWINDOW_LISTEN "), line
        yield proc, line.split()[1]
    finally:
        if proc.poll() is None:
            proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
        finally:
            proc.stdout.close()


def request(base, path, data=None, *, method="GET", status=200):
    payload = None if data is None else json.dumps(data).encode()
    req = urllib.request.Request(base + path, data=payload, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        response = urllib.request.urlopen(req, timeout=8)
    except urllib.error.HTTPError as caught:
        response = caught
    with response:
        body = response.read()
        assert response.status == status, (path, response.status, body[:800])
        if "application/json" in response.headers.get("Content-Type", ""):
            body = json.loads(body)
        return body


def read(base, path):
    return request(base, path)


def line(receipt, key):
    return next(row for row in receipt["stages"] if row["outcome"]["key"] == key)


def submit(base, spec):
    receipt = request(base, "/v1/runs", spec, method="POST", status=202)
    return receipt["id"]


def wait_durable(base, rid, timeout=12):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        current = read(base, f"/v1/runs/{rid}")
        if current["durable"]:
            return read(base, f"/v1/receipts/{rid}")
        assert not current.get("error"), current["error"]
        time.sleep(0.02)
    raise AssertionError("run never became durable")


def wait_event(base, rid, stage, kind, status=None, timeout=8):
    deadline = time.monotonic() + timeout
    after = 0
    while time.monotonic() < deadline:
        page = read(base, f"/v1/runs/{rid}/events?after={after}&wait_ms=500")
        for event in page["items"]:
            after = event["seq"]
            if event.get("stage") == stage and event["kind"] == kind and (status is None or event.get("status") == status):
                return event
        if page["closed"]:
            raise AssertionError(f"run closed before {kind}/{status} for {stage}")
    raise AssertionError("timed out waiting for event")


def stop_mode_spec():
    return {
        "name": "stop-demo",
        "parallel": 3,
        "failure_mode": "stop",
        "labels": {"team": "demo"},
        "stages": [
            # First three become reserved immediately; the service only has two
            # shared slots, so "queued" holds a reservation without a worker.
            {"key": "slow", "recipe": {"mode": "emit", "delay_ms": 800, "stdout_bytes": 256, "marker": "slow"}},
            {"key": "boom", "recipe": {"mode": "emit", "delay_ms": 150, "exit_code": 7, "marker": "boom"}},
            {"key": "queued", "recipe": {"mode": "emit", "marker": "queued"}},
            {"key": "after-boom", "depends_on": ["boom"], "recipe": {"mode": "emit"}},
            {"key": "chain", "depends_on": ["after-boom"], "recipe": {"mode": "emit"}},
            # Fourth ready stage stays pending until failure stops scheduling.
            {"key": "independent-late", "recipe": {"mode": "emit"}},
        ],
    }


def check_stop_mode(binary):
    with tempfile.TemporaryDirectory(prefix="reapwindow-stop-") as dirpath:
        state = Path(dirpath) / "state"
        with serve(binary, state, parallel=2) as (_, base):
            rid = submit(base, stop_mode_spec())

            # The failure is confirmed first; everything unlaunched stops after it.
            wait_event(base, rid, "boom", "stage_closed", "failed")
            receipt = wait_durable(base, rid)

            assert receipt["status"] == "failed", receipt["status"]
            assert receipt["first_failure_stage"] == "boom", receipt.get("first_failure_stage")
            assert not receipt["first_failure_at"].endswith("T00:00:00Z")

            outcomes = {row["outcome"]["key"]: row["outcome"] for row in receipt["stages"]}

            # In-flight stages still run to completion and keep full evidence.
            slow = outcomes["slow"]
            assert slow["status"] == "succeeded", slow
            assert slow.get("pid", 0) > 0 and slow["exit"]["code"] == 0 and slow["exited_at"]
            slow_line = line(receipt, "slow")
            assert slow_line["artifact"]["stdout"]["sha256"]

            boom = outcomes["boom"]
            assert boom["status"] == "failed" and boom["exit"]["code"] == 7

            # Reserved-but-unlaunched stage never acquired a process.
            queued = outcomes["queued"]
            assert queued["status"] == "canceled", queued
            assert queued.get("pid", 0) == 0 and "exit" not in queued, queued
            assert "stopped scheduling" in queued["reason"], queued["reason"]
            assert line(receipt, "queued")["usage"]["user_ns"] == 0

            # Pending, independent stage is stopped with the same policy reason.
            late = outcomes["independent-late"]
            assert late["status"] == "canceled" and late.get("pid", 0) == 0, late
            assert late["reason"], "canceled stage must carry a reason"

            # Blocked branches identify the stage that blocked them; the chain
            # reaches back to the failed stage through blocked_by links.
            after_boom = outcomes["after-boom"]
            assert after_boom["status"] == "blocked" and after_boom["blocked_by"] == ["boom"], after_boom
            assert after_boom["reason"], "blocked stage must carry a reason"
            chain = outcomes["chain"]
            assert chain["status"] == "blocked" and chain["blocked_by"] == ["after-boom"], chain
            assert chain["reason"], "blocked stage must carry a reason"

            kinds = {(e.get("stage", ""), e["kind"]) for e in receipt["events"]}
            assert ("queued", "stage_skipped") in kinds
            assert ("independent-late", "stage_skipped") in kinds
            assert ("after-boom", "predecessor_blocked") in kinds

            # Observability endpoints still reconcile on the stopped run.
            timeline = read(base, f"/v1/runs/{rid}/timeline")
            assert timeline["process_sum_ns"] > 0
            meter = read(base, f"/v1/runs/{rid}/meter")
            assert meter["durable"]
            assert read(base, f"/v1/receipts/{rid}/audit")["ok"]
            evidence = read(base, f"/v1/receipts/{rid}/evidence")
            assert evidence["terminal_state"] == "failed"
            assert evidence["last_event"]["kind"] == "run_closed"

            # The retained stream of the settled stage is still served.
            raw = request(base, f"/v1/runs/{rid}/output/slow/stdout", status=200)
            assert b"stage:slow:0" in raw
        print("REAPWINDOW_STOP_MODE_OK", flush=True)


def check_parallel_failure_ordering(binary):
    with tempfile.TemporaryDirectory(prefix="reapwindow-order-") as dirpath:
        state = Path(dirpath) / "state"
        with serve(binary, state, parallel=2) as (_, base):
            spec = {
                "name": "parallel-order",
                "parallel": 2,
                "failure_mode": "stop",
                "stages": [
                    {"key": "fail-a", "recipe": {"mode": "emit", "delay_ms": 350, "exit_code": 5}},
                    {"key": "fail-b", "recipe": {"mode": "emit", "delay_ms": 120, "exit_code": 6}},
                ],
            }
            rid = submit(base, spec)
            receipt = wait_durable(base, rid)
            assert receipt["first_failure_stage"] == "fail-b", receipt.get("first_failure_stage")
            closed = [e for e in receipt["events"] if e["kind"] == "stage_closed"]
            assert closed[0]["stage"] == "fail-b", closed
            assert line(receipt, "fail-a")["outcome"]["exit"]["code"] == 5
            assert line(receipt, "fail-b")["outcome"]["exit"]["code"] == 6
        print("REAPWINDOW_PARALLEL_ORDER_OK", flush=True)


def check_recovery_after_kill(binary):
    with tempfile.TemporaryDirectory(prefix="reapwindow-crash-") as dirpath:
        state = Path(dirpath) / "state"
        spec = {
            "name": "crash-stop",
            "parallel": 3,
            "failure_mode": "stop",
            "stages": [
                {"key": "slow", "recipe": {"mode": "emit", "delay_ms": 2500, "stdout_bytes": 128}},
                {"key": "boom", "recipe": {"mode": "emit", "delay_ms": 120, "exit_code": 7, "stdout_bytes": 64}},
                {"key": "queued", "recipe": {"mode": "emit"}},
                {"key": "after-boom", "depends_on": ["boom"], "recipe": {"mode": "emit"}},
            ],
        }
        with serve(binary, state, parallel=2) as (proc, base):
            rid = submit(base, spec)
            wait_event(base, rid, "boom", "stage_closed", "failed")
            # Give the skip/checkpoint write a moment to land.
            time.sleep(0.15)
            proc.send_signal(signal.SIGKILL)
            proc.wait(timeout=10)

        # Reopen the same state directory: the checkpoint must drive recovery.
        with serve(binary, state, parallel=2) as (_, base):
            receipt = read(base, f"/v1/receipts/{rid}")
            assert receipt["status"] == "failed", receipt["status"]
            assert receipt["first_failure_stage"] == "boom", receipt.get("first_failure_stage")
            assert not receipt["first_failure_at"].startswith("0001-")

            outcomes = {row["outcome"]["key"]: row["outcome"] for row in receipt["stages"]}
            boom = outcomes["boom"]
            assert boom["status"] == "failed" and boom["exit"]["code"] == 7 and boom.get("pid", 0) > 0, boom
            boom_line = line(receipt, "boom")
            assert boom_line["artifact"]["stdout"]["sha256"], "settled output descriptor must survive"
            raw = request(base, f"/v1/runs/{rid}/output/boom/stdout", status=200)
            assert len(raw) == 64

            # Stages still in flight or unlaunched at the kill are interrupted;
            # stages whose skip was already checkpointed keep that terminal
            # state and its reason, because the durable record is authoritative.
            assert outcomes["slow"]["status"] == "interrupted", outcomes["slow"]
            assert outcomes["slow"]["reason"], "interrupted stage needs a reason"
            queued = outcomes["queued"]
            assert queued["status"] in ("interrupted", "canceled"), queued
            assert queued["reason"], queued
            assert queued.get("pid", 0) == 0, "queued stage never launched"
            assert outcomes["after-boom"]["status"] in ("interrupted", "blocked"), outcomes["after-boom"]
            assert outcomes["after-boom"]["reason"]

            # The original event order survives, with a recovery marker appended.
            kinds = [e["kind"] for e in receipt["events"]]
            assert kinds[-1] == "recovered"
            closed = [e for e in receipt["events"] if e["kind"] == "stage_closed"]
            assert closed and closed[0]["stage"] == "boom"
            for i, event in enumerate(receipt["events"]):
                assert event["seq"] == i + 1

            assert read(base, f"/v1/receipts/{rid}/audit")["ok"]
            evidence = read(base, f"/v1/receipts/{rid}/evidence")
            assert evidence["receipt_sha256"]
            assert read(base, "/v1/ledger")["receipts"] == 1

            # The recovered run is excluded from the open-admission set.
            inflight = request(base, f"/v1/ledger/inflight/{rid}", status=404)
            assert inflight
        print("REAPWINDOW_RECOVERY_OK", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True, type=Path)
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    check_stop_mode(binary)
    check_parallel_failure_ordering(binary)
    check_recovery_after_kill(binary)
    print("REAPWINDOW_FAILFAST_ALL_OK", flush=True)
