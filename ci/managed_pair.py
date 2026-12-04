#!/usr/bin/env python3
# SPDX-FileCopyrightText: 2026 mimicverse.ai
# SPDX-License-Identifier: GPL-3.0-only

"""Exercise the Skill and Robot Control processes with the provider's PTY fixture."""

from contextlib import closing, contextmanager
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import sleep

from managed import profile, write_config


def duration(milliseconds):
    seconds, remainder = divmod(milliseconds, 1000)
    return {"secs": seconds, "nanos": remainder * 1_000_000}


def fleet_profile(rig):
    runtime, state = (rig.directory / name for name in ("run", "state"))
    runtime.mkdir()
    state.mkdir()
    return {
        "version": 1, "runtime_directory": str(runtime), "persistent_directory": str(state),
        "ledger": str(state / "control.sqlite"), "supervisor_uid": os.getuid(),
        "sockets": {name: str(runtime / f"{name}.sock") for name in
                    ("lock", "control", "skill", "management")} | {"observations": []},
        "startup_budget": duration(3000), "local_io_budget": duration(1000),
        "shutdown_check_period": duration(10), "max_connections_per_endpoint": 4,
        "fleet": {"handoff_bound": duration(5), "receipt_capacity": 16, "buses": [{
            "endpoint": os.ttyname(rig.slave), "baud": 115200, "transfer_timeout": duration(200),
            "read_groups": [{"reply_bound": duration(200), "motors": [{
                "id": 17, "joint": "elbow", "raw_zero": 2048, "direction": 1,
                "calibrated_limits_rad": [-1, 1], "control_limits_rad": [-0.5, 0.5],
                "max_current_counts": 350, "max_speed_counts": 100,
            }]}],
            "write_profile": {"position_mode": 4, "phase": 52, "adoption_bound": duration(2),
                              "revoke_readback_bound": duration(40)},
        }]},
        "control": {
            "identity": "fixture-binding", "valid_for": duration(60000), "reclaim_after": duration(60000),
            "sources": [{"uid": os.getuid(), "identity": "fixture-skill", "generation": 1,
                         "role": "skill_runtime", "modes": ["discrete"]}],
            "modes": [{"name": "discrete", "priority": 0, "preempts": [], "scope": "fleet",
                       "synchronized_feedback": False}],
            "observation_readers": 0, "max_feedback_age": duration(500),
            "max_sample_span": duration(200), "max_grant": duration(20000),
            "protection_budget": duration(1000), "adoption_margin": duration(5),
            "stopped_velocity_rad_per_s": 0.0,
        },
    }


def enable_feedback(config, path, check_period_ms):
    config["control"]["observation_readers"] = 1
    config["sockets"]["observations"] = [{
        "path": str(path), "uid": os.getuid(), "feedback": True,
        "receipts": False, "capacity": 8, "check_period": duration(check_period_ms),
    }]


def feedback_source(identity, path, valid_for_ms):
    return {
        "kind": "robot_control_joint", "socket_path": str(path),
        "run_binding": identity, "axis": 17, "joint": "elbow", "field": "torque_enabled",
        "value_type": {
            "name": "joint.torque_enabled", "version": "1", "unit": "1", "reference_frame": "elbow",
        },
        "valid_for_ms": valid_for_ms,
    }


def manage(executable, config, action, expected, identity, *arguments):
    response = subprocess.run([executable, action, "--config", config, *arguments], check=True,
                              capture_output=True, text=True, timeout=5)
    assert json.loads(response.stdout) == {"binding": identity, "state": expected}


@contextmanager
def skill_process(command, runtime, persistent, notification, generation):
    process = subprocess.Popen(
        command,
        env={**os.environ, "NOTIFY_SOCKET": notification.getsockname(),
             "RUNTIME_DIRECTORY": str(runtime), "STATE_DIRECTORY": str(persistent)},
    )
    try:
        status = notification.recv(4096).decode()
        assert status.startswith(f"READY=1\nSTATUS=Admission generation {generation} is ready"), status
        print(f"Skill process {process.pid}: {status.replace(chr(10), ' ')}", flush=True)
        yield process
        process.terminate()
        assert process.wait(timeout=5) == 0
        assert notification.recv(4096).startswith(b"STOPPING=1\n")
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)


def publish_feedback(rig, control_client, skill_socket):
    from rig import acquire, deadline, release, submit

    claim = rig.directory / "feedback-witness.json"
    claim.write_text(json.dumps({
        "run_binding": "fixture-binding", "execution": "feedback-witness", "step": "0",
        "target_revision": 1, "modes": ["discrete"], "until": deadline(30),
    }))
    with subprocess.Popen([control_client, skill_socket, claim], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, text=True) as peer:
        try:
            grant = rig.call(peer, acquire(1))["Granted"]["grant"]
            submission = rig.call(peer, submit(1, grant, "HoldAndEnable"))
            assert submission["Submitted"]["axes"][0]["adoption"] == "Adopted", submission
            handback = rig.call(peer, release(2, "Grant", grant))
            assert handback["Closed"]["handed_back"], handback
        finally:
            peer.stdin.close()
            if peer.poll() is None:
                peer.terminate()
            peer.wait(timeout=5)
    return {"submission": submission, "handoff": handback}


def run(host, client, wasm, evidence, control, rig, runtime, control_client):
    reader_check_ms = 200
    with TemporaryDirectory(prefix="sx-pair-") as directory:
        root = Path(directory).resolve()
        library = root / "library"
        skill_runtime = root / "skill-run"
        skill_state = root / "skill-state"
        for path in (library, skill_runtime, skill_state):
            path.mkdir()
        subprocess.run([host, "--prepare-observed-device-library", wasm, library], check=True)
        resolved = profile(skill_runtime, library, wasm, 2000, database=skill_state / "state.sqlite3")
        control_config = fleet_profile(rig)
        identity = control_config["control"]["identity"]
        control_socket = control_config["sockets"]["skill"]
        observation_socket = rig.directory / "run" / "feedback.sock"
        enable_feedback(control_config, observation_socket, reader_check_ms)
        resolved["observation_sources"] = {
            "fixture-source": feedback_source(identity, observation_socket, 1000),
        }
        resolved["robot_control"] = {
            "socket_path": control_socket,
            "readback": {"concurrency": 2, "reply_reserve_ms": 50},
            "bindings": {"fixture-sensor-input": {
                "run_binding": identity,
                "mode": "discrete", "resources": ["elbow"],
            }},
        }
        control_profile = write_config(rig.directory, control_config)
        skill_profile = write_config(skill_state, resolved)
        command = [runtime, "serve", "--config", skill_profile]
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as cn, \
                socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sn:
            for notifier, name in ((cn, "control"), (sn, "skill")):
                notifier.bind(str(root / f"{name}.notify"))
                notifier.settimeout(5)
            control_process = subprocess.Popen(
                [control, "serve", "--config", control_profile],
                env={**os.environ, "NOTIFY_SOCKET": cn.getsockname(),
                     "RUNTIME_DIRECTORY": control_config["runtime_directory"],
                     "STATE_DIRECTORY": control_config["persistent_directory"]},
            )
            rig.server = control_process
            status = cn.recv(4096).decode()
            assert status.startswith("READY=1\nSTATUS=Standby"), status
            print(f"Robot Control process {control_process.pid}: {status.replace(chr(10), ' ')}", flush=True)
            manage(control, control_profile, "status", "Standby", identity)
            assert not rig.writes()
            expected = [(42, 2048), (40, 1), (40, 0)]
            with skill_process(command, skill_runtime, skill_state, sn, 1) as skill:
                assert skill.pid != control_process.pid
                subprocess.run([client, "client", "no-feedback", skill_runtime], check=True, timeout=12)
                assert not rig.writes()
                receipt = publish_feedback(rig, control_client, control_socket)
                (evidence / "authorized-feedback-witness.json").write_text(json.dumps(receipt, indent=2) + "\n")
                assert rig.writes() == expected, rig.writes()
                # The second hold starts at the already established position.
                expected += [(40, 1), (40, 0)]
                subprocess.run([client, "client", "observed", skill_runtime], check=True, timeout=12)
                assert rig.writes() == expected, rig.writes()
                subprocess.run([client, "client", "reconnect", skill_runtime], check=True, timeout=12)
                assert rig.writes() == expected, rig.writes()
            assert control_process.poll() is None
            with skill_process(command, skill_runtime, skill_state, sn, 2):
                subprocess.run([client, "client", "reconnect", skill_runtime], check=True, timeout=12)
                assert rig.writes() == expected, rig.writes()
                manage(control, control_profile, "revoke-observation", "Standby", identity, observation_socket)
                sleep(2 * reader_check_ms / 1000)
                subprocess.run([client, "client", "observation-disconnected", skill_runtime], check=True, timeout=12)
                assert rig.writes() == expected, rig.writes()
            manage(control, control_profile, "drain", "Drained", identity)
            control_process.terminate()
            assert control_process.wait(timeout=5) == 0
            assert b"STOPPING=1" in cn.recv(4096)

        for source in (library / "library.pb", library / "verification.pb",
                       skill_runtime / "original.pb", skill_runtime / "original-start.pb"):
            (evidence / source.name).write_bytes(source.read_bytes())
        (evidence / "control-profile.json").write_bytes(control_profile.read_bytes())
        (evidence / "skill-profile.json").write_bytes(skill_profile.read_bytes())
        (evidence / "wire.json").write_text(json.dumps(rig.events, indent=2) + "\n")
        print("Two processes recovered the original operation and release with zero additional writes", flush=True)


def main():
    if len(sys.argv) != 9:
        raise SystemExit("Usage: managed_pair.py FIXTURES CONTROL HOST CLIENT WASM EVIDENCE RUNTIME CONTROL_CLIENT")
    scripts, control, host, client, wasm, evidence, runtime, control_client = (
        Path(arg).resolve() for arg in sys.argv[1:]
    )
    sys.path.insert(0, str(scripts))
    from rig import Rig

    evidence.mkdir()
    with TemporaryDirectory(prefix="sx-fleet-") as directory:
        with closing(Rig(control.parent, directory)) as rig:
            run(host, client, wasm, evidence, control, rig, runtime, control_client)


if __name__ == "__main__":
    main()
