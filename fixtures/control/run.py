#!/usr/bin/env python3
# SPDX-FileCopyrightText: 2026 mimicverse.ai
# SPDX-License-Identifier: GPL-3.0-only

from contextlib import contextmanager
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import pty
from select import select
import shlex
import signal
import socket
import struct
from subprocess import Popen, STDOUT, TimeoutExpired, run
from threading import Event, Thread
from time import monotonic, sleep
import tty
import sys


def duration(ms):
    seconds, remainder = divmod(ms, 1000)
    return {"secs": seconds, "nanos": remainder * 1_000_000}


@contextmanager
def board(control, phase, state, device, evidence):
    spec = spec_from_file_location("hd1910_device", device)
    model = module_from_spec(spec)
    spec.loader.exec_module(model)
    master, slave = pty.openpty()
    tty.setraw(slave)
    events = []
    errors = []
    stopping = Event()

    def exchange():
        pending = bytearray()
        hold_readback = phase == "unknown"
        registers = {17: model.register_file(17)}
        try:
            while not stopping.is_set():
                if not select([master], [], [], 0.02)[0]:
                    continue
                pending.extend(os.read(master, 4096))
                while len(pending) >= 4 and len(pending) >= pending[3] + 4:
                    size = pending[3] + 4
                    frame = bytes(pending[:size])
                    del pending[:size]
                    if phase in ("handback-failed", "withdraw-failed-handback"):
                        if (state / "feedback.stopped").exists():
                            struct.pack_into("<H", registers[17], model.POSITION + 2, 0)
                    replies, writes = model.handle(frame, registers)
                    events.append({"tx": frame.hex(), "writes": writes})
                    if phase in ("handback-failed", "withdraw-failed-handback") and any(
                        w["register"] == model.TORQUE and w["value"] == 0 for w in writes
                    ) and not (state / "feedback.stopped").exists():
                        struct.pack_into("<H", registers[17], model.POSITION + 2, 50)
                    if (hold_readback and frame[4] in (0x02, 0x82)
                            and frame[5] == model.TORQUE and registers[17][model.TORQUE] == 1):
                        hold_readback = False
                        stopping.wait(0.65)
                    for reply in replies:
                        os.write(master, reply)
        except Exception as error:
            errors.append(error)

    receiver = Thread(target=exchange)
    receiver.start()
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as notify, (
            evidence / f"{phase}.control.log"
        ).open("w") as log:
            notify.bind(str(state / "control.notify"))
            notify.settimeout(5)
            config = control_profile(state, phase, os.ttyname(slave))
            config_path = evidence / f"{phase}.control.json"
            config_path.write_text(json.dumps(config, indent=2) + "\n")
            command = [*shlex.split(os.environ.get("CONTROL_SERVICE_RUNNER", "")), control]
            config_args = ["--config", config_path]
            deliberately_unsettled = phase == "unknown"
            env = {**os.environ, "NOTIFY_SOCKET": notify.getsockname(),
                   "RUNTIME_DIRECTORY": config["runtime_directory"],
                   "STATE_DIRECTORY": config["persistent_directory"]}
            try:
                with Popen([*command, "serve", *config_args], env=env, stdout=log, stderr=STDOUT) as server:
                    try:
                        ready = notify.recv(4096)
                        assert ready.startswith(b"READY=1\nSTATUS=Standby"), ready
                        yield config["sockets"]["skill"], events
                        if deliberately_unsettled:
                            status = run([*command, "status", *config_args], env=env,
                                         check=True, capture_output=True, text=True, timeout=5)
                            (evidence / f"{phase}.control-status.json").write_text(status.stdout)
                            assert json.loads(status.stdout)["state"] == "NeedsSettlement", status
                    finally:
                        if server.poll() is None:
                            # The unknown case intentionally leaves the isolated PTY grant fenced.
                            if deliberately_unsettled:
                                server.kill()
                            else:
                                server.terminate()
                            try:
                                server.wait(timeout=5)
                            except TimeoutExpired:
                                server.kill()
                                raise
                expected_exit = -signal.SIGKILL if deliberately_unsettled else 0
                assert server.returncode == expected_exit, log.name
            finally:
                Path(notify.getsockname()).unlink()
    finally:
        stopping.set()
        receiver.join()
        os.close(master)
        os.close(slave)
        (evidence / f"{phase}.wire.json").write_text(json.dumps({"events": events}, indent=2) + "\n")
    if errors:
        raise errors[0]


def control_profile(state, phase, endpoint):
    runtime = state / "control-run"
    persistent = state / "control-state"
    runtime.mkdir(exist_ok=True)
    persistent.mkdir(exist_ok=True)
    rebound = phase in ("rebind", "recovered-restart", "recovered-withdraw-restart")
    identity = "replacement-fleet" if rebound else "original-fleet"
    return {
        "version": 2,
        "runtime_directory": str(runtime),
        "persistent_directory": str(persistent),
        "sockets": {name: str(runtime / f"{name}.sock") for name in
                    ("lock", "control", "skill", "management")} | {"observations": []},
        "ledger": str(persistent / "control.sqlite"),
        "supervisor_uid": os.getuid(),
        "startup_budget": duration(3000),
        "local_io_budget": duration(2000),
        "shutdown_check_period": duration(10),
        "max_connections_per_endpoint": 4,
        "hardware": {"handoff_bound": duration(5), "receipt_capacity": 16, "buses": [{
            "endpoint": endpoint, "baud": 115200, "transfer_timeout": duration(200),
            "read_groups": [{"reply_bound": duration(200), "motors": [{
                "id": 17, "joint": "shoulder", "raw_zero": 2048, "direction": 1,
                "calibrated_limits_rad": [-0.5, 0.5], "control_limits_rad": [-0.125, 0.125],
                "max_current_counts": 350, "max_speed_counts": 100,
            }]}],
            "write_profile": {"adoption_bound": duration(2), "revoke_readback_bound": duration(40)},
        }]},
        "control": {
            "identity": identity, "valid_for": duration(60_000), "reclaim_after": duration(60_000),
            "sources": [{"uid": os.getuid(), "identity": "fixture-skill-runtime", "generation": 1,
                         "role": "skill_runtime", "modes": ["discrete"]}],
            "modes": [{"name": "discrete", "priority": 0, "preempts": [], "scope": "fleet",
                       "synchronized_feedback": False}],
            "observation_readers": 0, "max_grant": duration(20_000), "protection_budget": duration(1000),
            "device": {"max_feedback_age": duration(500), "max_sample_span": duration(200),
                       "adoption_margin": duration(5), "stopped_velocity_rad_per_s": 0.0,
                       "stop_confirmation": {"minimum_duration": duration(1), "max_sample_gap": duration(400)}},
        },
    }


binary, phase, state, wasm, evidence, control, device = sys.argv[1:]
state, evidence = Path(state), Path(evidence)
launch = [*shlex.split(os.environ.get("CONTROL_RUNNER", "")), binary]
endpoint = state / "runtime.sock"
endpoint.unlink(missing_ok=True)
with board(control, phase, state, device, evidence) as (control_socket, events), (
    evidence / f"{phase}.host.log"
).open("w") as output:
    with Popen([*launch, "host", phase, state, wasm, control_socket], stdout=output, stderr=STDOUT) as host:
        try:
            deadline = monotonic() + 5
            while not endpoint.is_socket():
                assert host.poll() is None and monotonic() < deadline, output.name
                sleep(0.02)
            run([*launch, "client", phase, state], check=True, timeout=8)
        finally:
            if host.poll() is None:
                host.terminate()
                host.wait(timeout=5)

if phase in ("handback-failed", "withdraw-failed-handback", "recovered-restart", "recovered-withdraw-restart"):
    requests = [json.loads(line.removeprefix("control-recovery "))
                for line in Path(output.name).read_text().splitlines()
                if line.startswith("control-recovery ")]
    if phase in ("handback-failed", "withdraw-failed-handback"):
        operations = [(kind, body["number"]) for item in requests
                      for kind, body in item["request"].items()]
        assert operations == [("Acquire", 1), ("Release", 1), ("Release", 2)], requests
        assert all(item["binding"] == "original-fleet" and item["execution"] == "1"
                   for item in requests), requests
        first, second = (item["reply"]["Closed"] for item in requests[1:])
        assert not first["handed_back"] and second["handed_back"], requests
        assert (first["grant"], first["device_generation"]) == (
            second["grant"], second["device_generation"]), requests
    else:
        assert not requests, requests

if phase in ("recovered-restart", "recovered-withdraw-restart"):
    queries = [json.loads(line.removeprefix("control-query "))
               for line in Path(output.name).read_text().splitlines()
               if line.startswith("control-query ")]
    assert all(q["binding"] == "original-fleet" and q["execution"] == "1" for q in queries)
    operations = sorted((q["operation"]["kind"], q["operation"]["number"]) for q in queries)
    assert operations == [("Acquire", 1), ("Release", 1), ("Release", 2), ("Submit", 1)], queries
    assert not any(event["writes"] for event in events)
