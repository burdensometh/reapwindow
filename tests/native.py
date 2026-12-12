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
def serve(binary, state):
    proc = subprocess.Popen([str(binary), "serve", "-listen", "127.0.0.1:0", "-state", str(state)],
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


def wait_running(base, rid):
    deadline = time.monotonic()+10
    while time.monotonic() < deadline:
        current = read(base, f"/v1/runs/{rid}")
        if current["status"] == "running":
            return current
        time.sleep(.01)
    raise AssertionError("run did not become observable while active")


def price_of(rates, reading):
    # Mirror usage.scale: q*rate + r*rate/unit with integer arithmetic.
    def scale(value, rate, unit):
        return value // unit * rate + (value % unit) * rate // unit

    cpu = scale(reading["user_ns"] + reading["system_ns"], rates["cpu_units_per_ms"], 1_000_000)
    read = scale(reading["read_bytes"], rates["read_units_per_kib"], 1024)
    write = scale(reading["write_bytes"], rates["write_units_per_kib"], 1024)
    return cpu, read, write, cpu + read + write


def rate_pinning(binary):
    with tempfile.TemporaryDirectory(prefix="reapwindow-pin-") as dirpath:
        state = Path(dirpath)/"state"
        v2 = {"cpu_units_per_ms": 11, "read_units_per_kib": 13, "write_units_per_kib": 17}
        with serve(binary, state) as base:
            policy = read(base, "/v1/policy")
            assert policy["current"]["version"] == 1
            v1 = policy["current"]["rates"]
            # A long first stage and a short dependent stage finishing later let
            # the rate change land while the same run is still in flight.
            spec = {
                "name": "pin-demo",
                "parallel": 2,
                "stages": [
                    {"key": "long", "recipe": {"mode": "persist", "delay_ms": 1200,
                                               "write_bytes": 65536, "marker": "long"}},
                    {"key": "late", "depends_on": ["long"],
                     "recipe": {"mode": "emit", "stdout_bytes": 256, "marker": "late"}},
                ],
            }
            admission, _ = request(base, "/v1/runs", spec, method="POST", status=202)
            rid = admission["id"]
            assert admission["policy_at_admission"] == 1
            live = wait_running(base, rid)

            # Hot-swap the rates while the run is active.
            changed, _ = request(base, "/v1/policy", v2, method="PUT")
            assert changed["version"] == 2
            assert read(base, "/v1/policy")["current"]["version"] == 2

            # Live estimates stay on the pinned revision and carry the policy
            # itself so charges can be recomputed by the client.
            live = wait_running(base, rid)
            assert live["policy_version"] == 1
            assert live["policy"]["version"] == 1
            assert live["policy"]["rates"] != v2
            meter = read(base, f"/v1/runs/{rid}/meter")
            assert all(row["charge"]["policy_version"] == 1 for row in meter["stages"])
            for row in live["stages"]:
                if row["outcome"]["status"] == "running":
                    expected = price_of(live["policy"]["rates"], row["usage"])
                    charge = row["charge"]
                    assert (charge["cpu_units"], charge["read_units"],
                            charge["write_units"], charge["total_units"]) == expected

            receipt = close(base, rid)
            assert receipt["status"] == "succeeded"
            # Every line item, including stages that finished after the change,
            # and the receipt header settle under the admission revision.
            assert receipt["policy_version"] == 1
            assert all(row["charge"]["policy_version"] == 1 for row in receipt["stages"])
            recomputed_total = 0
            for row in receipt["stages"]:
                cpu, read_units, write_units, total = price_of(v1, row["usage"])
                charge = row["charge"]
                assert (charge["cpu_units"], charge["read_units"],
                        charge["write_units"], charge["total_units"]) == (cpu, read_units, write_units, total)
                recomputed_total += total
            assert receipt["totals"]["charged_units"] == recomputed_total

            # Default quote reproduces the applied charges; an explicit newer
            # version stays available as a what-if comparison.
            quote = read(base, f"/v1/runs/{rid}/quote")
            assert quote["policy"]["version"] == 1
            assert all(row["applied"] == row["quoted"] for row in quote["stages"])
            newer = read(base, f"/v1/runs/{rid}/quote?version=2")
            assert newer["policy"]["version"] == 2
            assert any(row["applied"] != row["quoted"] for row in newer["stages"])

            # A run admitted after the change is priced on the new revision.
            new_id = submit(base, "nonzero.json")
            new_receipt = close(base, new_id)
            assert new_receipt["policy_version"] == 2
            assert all(row["charge"]["policy_version"] == 2 for row in new_receipt["stages"])

        # Reopen with the same state directory: old accounts keep their
        # revisions and remain explainable from the append-only policy history.
        with serve(binary, state) as base:
            reopened = read(base, f"/v1/receipts/{rid}")
            assert reopened == receipt
            detail = read(base, f"/v1/runs/{rid}")
            assert detail["durable"] and detail["policy_version"] == 1
            assert detail["policy"]["version"] == 1
            assert detail["policy"]["rates"] == v1
            assert read(base, f"/v1/runs/{new_id}")["policy_version"] == 2
            assert read(base, f"/v1/runs/{rid}/quote")["policy"]["version"] == 1
        print("REAPWINDOW_NATIVE_RATE_PINNING_OK", flush=True)


def recovery_keeps_admission_policy(binary):
    with tempfile.TemporaryDirectory(prefix="reapwindow-recover-") as dirpath:
        state = Path(dirpath)/"state"
        proc = subprocess.Popen([str(binary), "serve", "-listen", "127.0.0.1:0",
                                 "-state", str(state), "-poll", "250ms"],
                                stdout=subprocess.PIPE)
        try:
            ready, _, _ = select.select([proc.stdout], [], [], 6)
            assert ready, "listener did not start"
            base = proc.stdout.readline().decode().strip().split()[1]
            spec = {
                "name": "interrupted-demo",
                "stages": [
                    {"key": "work", "recipe": {"mode": "persist", "delay_ms": 3000,
                                               "write_bytes": 65536, "marker": "work"}},
                ],
            }
            admission, _ = request(base, "/v1/runs", spec, method="POST", status=202)
            rid = admission["id"]
            wait_running(base, rid)
            request(base, "/v1/policy",
                    {"cpu_units_per_ms": 5, "read_units_per_kib": 5, "write_units_per_kib": 5},
                    method="PUT")
        finally:
            # Hard stop leaves an admission record without a terminal receipt.
            proc.kill()
            proc.wait()
            proc.stdout.close()

        with serve(binary, state) as base:
            recovered = read(base, f"/v1/receipts/{rid}")
            assert recovered["status"] == "interrupted"
            # The interrupted run keeps the revision it was admitted under.
            assert recovered["policy_version"] == 1
            assert recovered["admission"]["policy_at_admission"] == 1
            line = recovered["stages"][0]
            assert line["outcome"]["status"] == "interrupted"
            assert line["charge"]["policy_version"] == 1
            # Zero-valued charge fields are omitted by JSON encoding.
            assert line["charge"].get("total_units", 0) == 0
            # No valid I/O sample existed: origins stay explicit and the line
            # remains explainable under the original (zero-charge) basis.
            assert line["usage"].get("io_origin", "unavailable") in ("", "unavailable")
            assert line["usage"].get("read_bytes", 0) == 0
            assert line["usage"].get("write_bytes", 0) == 0
            detail = read(base, f"/v1/runs/{rid}")
            assert detail["policy"]["version"] == 1
        print("REAPWINDOW_NATIVE_RECOVERY_POLICY_OK", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True, type=Path)
    binary = parser.parse_args().binary.resolve(strict=True)
    smoke(binary)
    rate_pinning(binary)
    recovery_keeps_admission_policy(binary)
