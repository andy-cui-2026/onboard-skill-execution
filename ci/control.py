#!/usr/bin/env python3
# SPDX-FileCopyrightText: 2026 mimicverse.ai
# SPDX-License-Identifier: GPL-3.0-only

"""Verify the public Skill Runtime and fixed Robot Control packages in a fresh workspace."""

from hashlib import file_digest
from io import BytesIO
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys
import tarfile
from tempfile import TemporaryDirectory
import tomllib

sys.dont_write_bytecode = True
from prepare import SDK, prepare

root = Path(__file__).resolve().parents[1]


def output(args, cwd):
    return subprocess.check_output(args, cwd=cwd)


def digest(path):
    with path.open("rb") as source:
        return file_digest(source, "sha256").hexdigest()


def run(args, cwd):
    print(shlex.join(map(str, args)), flush=True)
    subprocess.run(args, cwd=cwd, check=True)


def main():
    control, build_record, device, wasm, evidence = [
        Path(arg).resolve() for arg in sys.argv[1:]
    ]
    manifest_name = "assembly.Cargo.toml.in"
    fixture_manifest = tomllib.loads((root / "fixtures/control" / manifest_name).read_text())
    fixture_pin = fixture_manifest["package"]["metadata"]["robot-control"]
    if digest(device) != fixture_pin["hd1910-fixture-sha256"]:
        raise ValueError("HD1910 fixture digest differs from the pinned input")
    record = json.loads(build_record.read_text())
    if (record["repository"], record["role"], record["contract_version"]) != (
        "mimicverse/onboard-robot-control", "robot-control", "1",
    ) or digest(control) != record["sha256"]:
        raise ValueError("Robot Control build record does not describe the supplied executable")
    if output(["git", "status", "--porcelain"], root):
        raise ValueError("Test the fixed Skill Execution checkout")
    head = output(["git", "rev-parse", "HEAD"], root).decode().strip()
    evidence.mkdir()
    with TemporaryDirectory(dir=os.environ.get("TMPDIR", "/tmp"), prefix="sx-control.") as directory:
        source = Path(directory) / "skill"
        stage = Path(directory) / "assembly"
        with tarfile.open(fileobj=BytesIO(output(["git", "archive", head], root))) as archive:
            archive.extractall(source, filter="data")
        sdk_archive, sdk, sdk_revision = prepare(source)
        fixture = source / "fixtures/control"
        shutil.copytree(fixture, stage, dirs_exist_ok=True)
        (stage / manifest_name).rename(stage / "Cargo.toml")
        sdk_digest = digest(sdk_archive)
        sdk_record = record["archives"][SDK]
        if ((sdk_record["source_commit"], sdk_record["sha256"]) != (sdk_revision, sdk_digest)
                or sdk_digest not in record["sdk_inputs"]):
            raise ValueError("Robot Control executable does not use the pinned SDK archive")
        config = stage / ".cargo"
        config.mkdir()
        (config / "config.toml").write_text(
            f"[patch.crates-io.{SDK}]\npath = {json.dumps(str(sdk))}\n"
        )
        cache = Path(os.environ.get("CARGO_HOME", str(Path.home() / ".cargo"))).resolve()
        os.environ["CARGO_ENCODED_RUSTFLAGS"] = "\x1f".join(
            f"--remap-path-prefix={path}={alias}"
            for path, alias in [(Path(directory), "/control-composition"), (cache, "/cargo")]
        )
        target = stage / "target"
        cargo = ["cargo", "+1.93.1"]
        platform = os.environ.get("CONTROL_TARGET")
        target_args = ["--target", platform] if platform else []
        run(cargo + ["build", "--release", "--locked", "--offline", "--target-dir", target] + target_args, stage)
        binary = target / (platform or "") / "release/skill-control-assembly-fixture"
        tree = output(cargo + ["tree", "--locked", "--offline", "-i", "rustix"], stage)
        (evidence / "rustix-tree.txt").write_bytes(tree)
        shutil.copy2(stage / "Cargo.lock", evidence / "Cargo.lock")
        (evidence / "source.txt").write_text(
            f"Skill Execution {head}\n"
            f"Robot Control SDK {sdk_revision}\n"
            f'Robot Control Runtime {record["source_commit"]} {record["source_tree"]}\n'
            f'HD1910 fixture {fixture_pin["hd1910-fixture-source-commit"]}\n'
        )
        (evidence / "inputs.sha256").write_text("".join(
            f"{digest(path)}  {path}\n"
            for path in (root / "inputs" / sdk_archive.name, control, build_record, device, wasm)
        ))
        shutil.copy2(binary, evidence / binary.name)
        (evidence / "assembly.sha256").write_text(f"{digest(binary)}  {binary.name}\n")
        historical = ("normal", "reconnect", "rebind", "provider-disconnected")
        active = ("late-cancel", "revise-target", "lost-submit-reply",
                  "lost-release-reply", "lost-submit-pending-handback", "pending-handback", "pending-handback-cancel",
                  "pending-handback-timeout", "pending-handback-slow")
        for phase in (*historical, "handback-failed", "recovered-restart", "withdraw-failed-handback",
                      "recovered-withdraw-restart", *active, "before-acquire-disconnected", "lost-acquire-reply",
                      "denied", "unknown", "expired-preparation"):
            wire = evidence / f"{phase}.wire.json"
            state = stage / ("history" if phase in historical else phase)
            if phase == "recovered-restart":
                state = stage / "handback-failed"
            elif phase == "recovered-withdraw-restart":
                state = stage / "withdraw-failed-handback"
            state.mkdir(exist_ok=True)
            run([
                sys.executable, "-B", stage / "run.py", binary, phase, state, wasm, evidence, control, device,
            ], stage)
            writes = [entry for event in json.loads(wire.read_text())["events"] for entry in event["writes"]]
            observed = [(entry["register"], entry["value"]) for entry in writes]
            held = [(42, 2048), (40, 1), (40, 0)]
            if phase == "unknown":
                assert observed[:2] == held[:2] and all(write == (40, 0) for write in observed[2:]), observed
            elif phase in ("expired-preparation", "lost-acquire-reply"):
                assert all(write == (40, 0) for write in observed), observed
            else:
                expected = held if phase in ("normal", "handback-failed", "withdraw-failed-handback") or phase in active else []
                assert observed == expected, observed
        shutil.copy2(stage / "history/original.pb", evidence / "original.pb")
        shutil.copy2(stage / "history/original-start.pb", evidence / "original-start.pb")


if __name__ == "__main__":
    main()
