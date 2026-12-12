"""Baseline smoke check using the documented HTTP service as a regular client."""

import argparse
from contextlib import contextmanager
import hashlib
import json
from pathlib import Path
import select
import subprocess
import tempfile
import time
import urllib.error
import urllib.request


SOURCE = Path(__file__).resolve().parents[1]


@contextmanager
def serve(binary, state, poll="30ms"):
    proc = subprocess.Popen([str(binary), "serve", "-listen", "127.0.0.1:0", "-state", str(state),
                             "-poll", poll],
                            stdout=subprocess.PIPE)
    try:
        ready, _, _ = select.select([proc.stdout], [], [], 6)
        assert ready, "listener did not start"
        line = proc.stdout.readline().decode().strip()
        assert line.startswith("REAPWINDOW_LISTEN "), line
        yield line.split()[1]
    finally:
        if proc.poll() is None:
            proc.terminate()
        try:
            code = proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
            raise
        finally:
            proc.stdout.close()
        assert code == 0, code


def request(base, path, data=None, *, method="GET", status=200, headers=None):
    payload = None if data is None else json.dumps(data).encode()
    h = {"Content-Type": "application/json"}
    h.update(headers or {})
    req = urllib.request.Request(base+path, data=payload, method=method, headers=h)
    try:
        response = urllib.request.urlopen(req, timeout=5)
    except urllib.error.HTTPError as caught:
        response = caught
    with response:
        body = response.read()
        assert response.status == status, (path, response.status, body[:800])
        if "application/json" in response.headers.get("Content-Type", ""):
            body = json.loads(body)
        return body, response.headers


def read(base, path):
    return request(base, path)[0]


def submit(base, fixture):
    data = json.loads((SOURCE/"examples"/fixture).read_text())
    receipt, header = request(base, "/v1/runs", data, method="POST", status=202)
    assert header["Location"] == f"/v1/runs/{receipt['id']}"
    return receipt["id"]


def line(receipt, key):
    return next(row for row in receipt["stages"] if row["outcome"]["key"] == key)


def close(base, rid):
    deadline = time.monotonic()+10
    while time.monotonic() < deadline:
        current = read(base, f"/v1/runs/{rid}")
        if current["durable"]:
            return read(base, f"/v1/receipts/{rid}")
        assert not current.get("error"), current["error"]
        time.sleep(.015)
    raise AssertionError("terminal receipt was not made durable")


def evidence_check(binary):
    """A short stage that exits before its first sample must report unknown I/O.

    The same receipt must stay byte-identical after later samples, and a quote
    under an old rate must not settle the unobserved write at zero.
    """
    with tempfile.TemporaryDirectory(prefix="reapwindow-evidence-") as dirpath:
        state = Path(dirpath)/"state"
        # A long poll interval guarantees the stage exits before any sample.
        with serve(binary, state, poll="8s") as base:
            spec = {"name": "short-write", "parallel": 1, "stages": [
                {"key": "w", "recipe": {"mode": "persist", "write_bytes": 5000}}]}
            rid = request(base, "/v1/runs", spec, method="POST", status=202)[0]["id"]
            receipt = close(base, rid)
            stage = line(receipt, "w")
            assert stage["usage"]["io_origin"] == "unavailable", stage["usage"]
            assert stage["usage"]["read_basis"] == "unknown", stage["usage"]
            assert stage["usage"]["write_basis"] == "unknown", stage["usage"]
            assert stage["usage"]["cpu_origin"] == "wait", stage["usage"]
            assert stage["usage"]["cpu_basis"] == "observed", stage["usage"]
            charge = stage["charge"]
            assert charge["complete"] is False, charge
            assert sorted(charge["unpriced"]) == ["read", "write"], charge
            assert charge["cpu_units"] > 0 and charge["total_units"] == charge["cpu_units"], charge
            assert receipt["totals"]["complete"] is False, receipt["totals"]
            assert receipt["totals"]["unknown_io_readings"] == 1, receipt["totals"]

            before = read(base, f"/v1/receipts/{rid}")
            for _ in range(3):
                request(base, f"/v1/runs/{rid}/sample", method="POST")
            after = read(base, f"/v1/receipts/{rid}")
            assert before == after, "sealed receipt changed after a later sample"

            quote = read(base, f"/v1/runs/{rid}/quote?version=1")
            assert quote["complete"] is False, quote
            assert quote["stages"][0]["quoted"]["write_units"] == 0, quote
            assert quote["stages"][0]["quoted"]["cpu_units"] > 0, quote

            audit = read(base, f"/v1/receipts/{rid}/audit")
            assert audit["ok"] is True and audit["usage_complete"] is False, audit
            assert audit["unpriced_components"] == 2, audit

            meter = read(base, f"/v1/runs/{rid}/meter")["stages"][0]["io"]
            assert meter["read_basis"] == "unknown" and meter["write_basis"] == "unknown", meter
            assert meter["wait_blocks_out"] >= 0, meter

        # A canceled run and a sampled stage explain the same evidence boundary.
        with serve(binary, state, poll="30ms") as base:
            # A stage that is sampled while alive proves zero, not unknown.
            calm = {"name": "sampled-zero", "parallel": 1, "stages": [
                {"key": "q", "recipe": {"mode": "emit", "delay_ms": 300, "stdout_bytes": 32}}]}
            calm_id = request(base, "/v1/runs", calm, method="POST", status=202)[0]["id"]
            calm_receipt = close(base, calm_id)
            calm_line = line(calm_receipt, "q")
            assert calm_line["usage"]["write_basis"] == "zero", calm_line["usage"]
            assert calm_line["charge"]["complete"] is True, calm_line["charge"]

            slow = {"name": "cancel-write", "parallel": 1, "stages": [
                {"key": "w", "recipe": {"mode": "persist", "delay_ms": 3000, "write_bytes": 8192}}]}
            rid = request(base, "/v1/runs", slow, method="POST", status=202)[0]["id"]
            time.sleep(.1)
            request(base, f"/v1/runs/{rid}/cancel", method="POST", status=202)
            receipt = close(base, rid)
            assert receipt["status"] == "canceled", receipt["status"]
            stage = line(receipt, "w")
            assert stage["outcome"]["status"] == "canceled", stage["outcome"]
            assert stage["usage"]["cpu_basis"] == "observed", stage["usage"]
            for key in ("read_basis", "write_basis"):
                assert stage["usage"][key] in ("zero", "unknown"), stage["usage"]
            audit = read(base, f"/v1/receipts/{rid}/audit")
            assert "usage_complete" in audit and audit["ok"] is True, audit
            assert read(base, f"/v1/runs/{rid}/quote")["stages"][0]["stage"] == "w"
        print("REAPWINDOW_EVIDENCE_BOUNDARY_OK", flush=True)


def smoke(binary):
    with tempfile.TemporaryDirectory(prefix="reapwindow-native-") as dirpath:
        state = Path(dirpath)/"state"
        with serve(binary, state) as base:
            health = read(base, "/healthz")
            assert health == {"service": "reapwindow", "ledger_version": 1}, health
            spec = json.loads((SOURCE/"examples"/"parallel.json").read_text())
            plan, _ = request(base, "/v1/plan", spec, method="POST")
            assert plan["plan"]["layers"] == [["producer", "independent"], ["consumer"]]
            request(base, "/v1/runs", {"name": "invalid", "stages": []}, method="POST", status=400)
            rid = submit(base, "parallel.json")
            failed = submit(base, "nonzero.json")
            ok = close(base, rid)
            bad = close(base, failed)
            assert ok["status"] == "succeeded" and bad["status"] == "failed"
            assert line(bad, "reject")["outcome"]["exit"]["code"] == 9
            assert line(bad, "after-reject")["outcome"]["blocked_by"] == ["reject"]
            assert line(bad, "keep")["outcome"]["status"] == "succeeded"

            raw_path = f"/v1/runs/{rid}/output/producer/stdout"
            raw, headers = request(base, raw_path)
            assert len(raw) > 700 and headers["X-ReapWindow-EOF"] == "true"
            digest = hashlib.sha256(raw).hexdigest()
            assert line(ok, "producer")["output"]["stdout"]["sha256"] == digest
            data, partial = request(base, raw_path, headers={"Range": "bytes=3-10"}, status=206)
            assert data == raw[3:11] and partial["Content-Range"] == f"bytes 3-10/{len(raw)}"
            _, _ = request(base, raw_path, headers={"If-None-Match": headers["ETag"]}, status=304)
            consumed, _ = request(base, f"/v1/runs/{rid}/output/consumer/stdout")
            assert f"input:{len(raw)}:{digest}".encode() in consumed
            assert read(base, f"/v1/receipts/{rid}/audit")["ok"]
            evidence = read(base, f"/v1/receipts/{rid}/evidence")
            record = state/"history"/f"{rid}.json"
            assert evidence["receipt_sha256"] == hashlib.sha256(record.read_bytes()).hexdigest()

            stats = read(base, "/v1/stats")
            assert stats["started_children"] == stats["reaped_children"] == 5
            events = read(base, f"/v1/runs/{rid}/events")
            assert events["closed"] and events["items"][-1]["kind"] == "run_closed"
            assert read(base, f"/v1/runs/{rid}/timeline")["process_sum_ns"] > 0
            assert read(base, f"/v1/runs/{rid}/meter")["durable"]
            rollup = read(base, "/v1/rollup?group=status")
            assert rollup["total"]["runs"] == 2 and len(rollup["rows"]) == 2
            new_rates = json.loads((SOURCE/"examples"/"rates.json").read_text())
            policy, _ = request(base, "/v1/policy", new_rates, method="PUT")
            assert policy["version"] == 2
            assert read(base, f"/v1/runs/{rid}/quote?version=1")["policy"]["version"] == 1
        with serve(binary, state) as base:
            assert read(base, f"/v1/receipts/{rid}") == ok
            assert read(base, f"/v1/receipts/{failed}") == bad
            assert read(base, "/v1/policy")["current"]["rates"] == new_rates
            assert read(base, "/v1/ledger")["receipts"] == 2
            assert read(base, "/v1/ledger/storage")["complete"]
            path = f"/v1/receipts/{rid}/compare?with={rid}"
            assert read(base, path)["spec_unchanged"]
            assert read(base, "/v1/balance?scope=history")["combined"]["runs"] == 2
            assert request(base, raw_path)[0] == raw
        print("REAPWINDOW_NATIVE_ROUND_TRIP_OK", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True, type=Path)
    binary = parser.parse_args().binary.resolve(strict=True)
    smoke(binary)
    evidence_check(binary)
