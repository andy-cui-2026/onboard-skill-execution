#!/usr/bin/env python3
# SPDX-FileCopyrightText: 2026 mimicverse.ai
# SPDX-License-Identifier: GPL-3.0-only

"""Run configured Local and S2 choices through the installed provider entries."""

from contextlib import ExitStack, closing, contextmanager
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
from tempfile import TemporaryDirectory

from managed import profile, write_config
from managed_pair import enable_feedback, feedback_source, fleet_profile, manage, publish_feedback
from managed_systemd import SYSTEMCTL, check, property_value, run, wait_for


REPO = Path(__file__).resolve().parents[1]


@contextmanager
def unit(name, command, runtime_directory, log, expected, *properties):
    service = f"{name}.service"
    try:
        print(check(
            "systemd-run", "--user", "--expand-environment=no", "--unit", name,
            f"--working-directory={REPO}", "--property=Type=notify", "--property=TimeoutStartSec=10",
            "--property=TimeoutStopSec=8", f"--property=RuntimeDirectory={runtime_directory}",
            "--property=RuntimeDirectoryMode=0700", "--property=RuntimeDirectoryPreserve=no",
            *(f"--property={prop}" for prop in properties), "--", *command,
        ), flush=True)
        assert property_value(service, "StatusText") == expected
        assert property_value(service, "ActiveState") == "active"
        print(f"{service} READY=1 PID={property_value(service, 'MainPID')} {expected}", flush=True)
        yield service
        if property_value(service, "ActiveState") != "inactive":
            check(*SYSTEMCTL, "stop", service)
        assert property_value(service, "ActiveState") == "inactive"
        print(f"{service} stopped", flush=True)
    finally:
        run(*SYSTEMCTL, "stop", service)
        log.write_text(run("journalctl", "--user", "-u", service, "--no-pager").stdout)
        run(*SYSTEMCTL, "reset-failed", service)


@contextmanager
def fixture(log, *command):
    with log.open("w") as output:
        process = subprocess.Popen(command, stdout=output, stderr=subprocess.STDOUT)
        try:
            yield process
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
    assert process.returncode == 0, log.read_text()


def exercise(root, state, output, mode, control, control_client, s2_bundle, client, wasm, runtime, rig):
    work = root / mode
    work.mkdir()
    for name in ("library.pb", "verification.pb", "verification-evidence.bin"):
        shutil.copyfile(root / name, work / name)
    skill_name = f"{root.name}-skill-{mode}"
    s2_name = f"{root.name}-s2-{mode}"
    runtime_root = Path(os.environ["XDG_RUNTIME_DIR"])
    skill_dir = runtime_root / skill_name
    s2_socket = runtime_root / s2_name / "s2.sock"
    control_config = fleet_profile(rig)
    identity = control_config["control"]["identity"]
    observation_socket = rig.directory / "run" / "feedback.sock"
    enable_feedback(control_config, observation_socket, 200)
    control_profile = write_config(rig.directory, control_config)
    stop_choice = mode == "stop-choice"
    uses_s2 = mode not in ("local", "stop-choice")
    config = profile(skill_dir, work, wasm, 250 if stop_choice else 5000,
                     database=state / skill_name / "state.sqlite3")
    config["limits"]["task_window_ms"] = 6500
    config["observation_sources"] = {"fixture-source": feedback_source(identity, observation_socket, 10_000)}
    decision = {
        "kind": "s2", "socket_path": str(s2_socket),
        "memories": [{"asset": "fixture-runbook", "revision": "3"}], "frame_bytes": 65536,
    } if uses_s2 else {"kind": "local"}
    step = {"entry_id": "observe-reading-wasm", "binding_id": "fixture-sensor-input",
            "allowed_targets": [True, False]}
    config["task_methods"] = [{"contract_id": "observe-twice", "version": "1",
                               "steps": [step, step], "decision": decision}]
    if mode == "mixed":
        local_binding = "fixture-local-input"
        bindings = config["library"]["entries"][0]["bindings"]
        bindings.append({**bindings[0], "id": local_binding})
        config["principals"][str(os.getuid())]["bindings"].append(local_binding)
        local_step = {**step, "binding_id": local_binding}
        config["task_methods"].append({"contract_id": "observe-local", "version": "1",
                                       "steps": [local_step, local_step], "decision": {"kind": "local"}})
    skill_profile = write_config(work, config)
    shutil.copyfile(skill_profile, output / "skill-profile.json")

    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as notify, ExitStack() as stack:
        notify.bind(str(work / "control.notify"))
        notify.settimeout(5)
        rig.server = subprocess.Popen(
            [control, "serve", "--config", control_profile],
            env={**os.environ, "NOTIFY_SOCKET": notify.getsockname(),
                 "RUNTIME_DIRECTORY": control_config["runtime_directory"],
                 "STATE_DIRECTORY": control_config["persistent_directory"]},
        )
        assert notify.recv(4096).startswith(b"READY=1\nSTATUS=Standby")
        if uses_s2:
            fixture_dir = "fixtures/s2"
            auth = stack.enter_context(fixture(output / "authority.log", "node",
                                               f"{fixture_dir}/authority-fixture.mjs", work, mode))
            auth_endpoint = work / "authority.endpoint"
            wait_for(lambda: auth_endpoint.is_file() or auth.poll() is not None)
            model = stack.enter_context(fixture(output / "model.log", "node",
                                                f"{fixture_dir}/runtime-fixture.mjs",
                                                "--model", work, mode, auth_endpoint.read_text()))
            model_endpoint = work / "model.endpoint"
            wait_for(lambda: model_endpoint.is_file() or model.poll() is not None)
            credential = work / "credential"
            credential.touch(mode=0o600)
            credential.write_text("fixture-credential")
            s2_config = {
                "schema_version": 1, "socket_path": str(s2_socket),
                "release_digest": config["library"]["sha256"], "messages_endpoint": model_endpoint.read_text(),
                "model": "fixture-model", "provider_user_id": "fixture-user", "credential_file": str(credential),
                "max_tokens": 256, "context_window": 4096, "idle_timeout_ms": 5000 if mode == "mixed" else 2000,
                "max_attempts": 1, "max_requests": 3, "max_tool_calls": 2, "frame_bytes": decision["frame_bytes"],
                "authority_module": f"{fixture_dir}/authority-fixture.mjs",
                "authority_settings": {"endpoint": auth_endpoint.read_text()},
            }
            s2_profile = work / "s2.json"
            s2_profile.write_text(json.dumps(s2_config, indent=2) + "\n")
            shutil.copyfile(s2_profile, output / "s2-profile.json")
            s2 = stack.enter_context(unit(s2_name, [s2_bundle / "lib/host.mjs", "serve", "--config", s2_profile],
                                          s2_name, output / "s2-systemd.log", "S2 Host is ready",
                                          "NotifyAccess=all"))
            assert s2_socket.is_socket()
        launch = [runtime, "serve", "--config", skill_profile]
        properties = ("NotifyAccess=main", f"StateDirectory={state.name}/{skill_name}")
        with unit(skill_name, launch, skill_name,
                  output / "skill-systemd.log", "Admission generation 1 is ready",
                  *properties):
            receipt = publish_feedback(rig, control_client, control_config["sockets"]["skill"])
            (output / "feedback-receipt.json").write_text(json.dumps(receipt, indent=2) + "\n")
            writes = rig.writes()
            client_mode = {
                "withdraw": "s2-withdraw", "deny": "s2-denied", "deny-replay": "s2-denied",
                "unload": "s2-unload", "mixed": "mixed-decisions", "stop-choice": "stop-choice",
            }.get(mode, "choice-executor")
            command = [client, config["socket_path"], "0", client_mode, work]
            if mode == "unload":
                with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True) as caller:
                    try:
                        wait_for(lambda: (work / "s2.checked").is_file() or caller.poll() is not None)
                        assert caller.poll() is None
                        check(*SYSTEMCTL, "stop", s2)
                        assert not s2_socket.exists()
                        (work / "s2.unloaded").touch()
                        result = caller.communicate(timeout=5)[0].strip()
                        assert caller.returncode == 0, result
                    finally:
                        if caller.poll() is None:
                            caller.kill()
            else:
                result = check(*command)
            print(result, flush=True)
            (output / "client.log").write_text(result + "\n")
            assert rig.writes() == writes, rig.writes()
            print(f"{mode}: Skill choices produced zero device writes", flush=True)
        if stop_choice:
            with unit(f"{skill_name}-restart", launch, skill_name,
                      output / "skill-restart-systemd.log", "Admission generation 2 is ready", *properties):
                result = check(client, config["socket_path"], "0", "restart-choice", work)
                (output / "restart-client.log").write_text(result + "\n")
                print(result, flush=True)
                assert rig.writes() == writes, rig.writes()
            for name in ("original-choice-start.pb", "original-choice-record.pb"):
                shutil.copyfile(work / name, output / name)
        manage(control, control_profile, "drain", "Drained", identity)
        rig.server.terminate()
        assert rig.server.wait(timeout=5) == 0
        assert b"STOPPING=1" in notify.recv(4096)
    if mode == "deny-replay":
        assert "model returned evidence" not in (output / "model.log").read_text()


def main():
    scripts, control, control_client, s2_bundle, host, client, wasm, runtime, output = (
        Path(argument).resolve() for argument in sys.argv[1:]
    )
    sys.path.insert(0, str(scripts))
    from rig import Rig

    environment = dict(line.split("=", 1) for line in check(*SYSTEMCTL, "show-environment").splitlines())
    state_home = Path(environment.get("XDG_STATE_HOME", Path.home() / ".local/state"))
    state_home.mkdir(mode=0o700, parents=True, exist_ok=True)
    output.mkdir()
    with TemporaryDirectory(prefix="sxm-") as temp, TemporaryDirectory(prefix="sxm-", dir=state_home) as state:
        root = Path(temp)
        check(host, "--prepare-managed-choice-library", wasm, root)
        for name in ("library.pb", "verification.pb", "verification-evidence.bin"):
            shutil.copyfile(root / name, output / name)
        for mode in ("local", "complete", "withdraw", "deny-replay", "deny", "unload", "stop-choice", "mixed"):
            evidence = output / mode
            evidence.mkdir()
            with TemporaryDirectory(prefix="sxf-") as directory, closing(Rig(control.parent, directory)) as rig:
                exercise(root, Path(state), evidence, mode, control, control_client, s2_bundle,
                         client, wasm, runtime, rig)


if __name__ == "__main__":
    main()
