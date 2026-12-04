#!/usr/bin/env python3
# SPDX-FileCopyrightText: 2026 mimicverse.ai
# SPDX-License-Identifier: GPL-3.0-only

"""Build a protected-main Skill handoff or project its Board records."""

from argparse import ArgumentParser
from hashlib import file_digest, sha256
import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
from tempfile import TemporaryDirectory
import tomllib

from prepare import SDK

ROOT = Path(__file__).resolve().parents[1]
REPOSITORY = "mimicverse/onboard-skill-execution"
RUNTIME_TARGETS = {
    "linux-aarch64": ("aarch64-unknown-linux-gnu", "arm64", 183),
    "linux-x86_64": ("", "x86_64", 62),
}
RUNTIME = "onboard-skill-execution-runtime"
TASK = "onboard-task-api"
SKILL = "onboard-skill-execution-sdk"


def digest(path):
    with path.open("rb") as source:
        return file_digest(source, "sha256").hexdigest()


def checked_path(directory, asset):
    relative = Path(asset["path"])
    if (relative.is_absolute() or relative.as_posix() != asset["path"]
            or not relative.parts or ".." in relative.parts):
        raise ValueError("Package assets require canonical paths relative to the handoff")
    path = directory / relative
    if path.resolve(strict=True) != path:
        raise ValueError(f"Package asset path is an alias: {relative}")
    if digest(path) != asset["sha256"]:
        raise ValueError(f"Digest differs from the handoff: {path}")
    return path


def package_member(package, name):
    root = Path(package.name).name.removesuffix(".crate")
    return package.extractfile(f"{root}/{name}").read()


def version_number(text):
    value = int(text)
    if not 0 < value < 2**32 or text.strip() != str(value):
        raise ValueError("Contract versions require a positive decimal integer")
    return value


def public_sdk(directory, path, name, commit, dependency=None):
    with tarfile.open(path, "r:gz") as package:
        source = json.loads(package_member(package, ".cargo_vcs_info.json"))["git"]
        metadata = tomllib.loads(package_member(package, "Cargo.toml").decode())["package"]
        if source != {"sha1": commit} or metadata["name"] != name:
            raise ValueError(f"Wrong source or package identity in {package.name}")
        if name == TASK:
            wire = version_number(package_member(package, "src/protocol-version").decode())
        else:
            lock = tomllib.loads(package_member(package, "Cargo.lock").decode())
            task, = (item for item in lock["package"] if item["name"] == "onboard-task-api")
            if task.get("checksum") != dependency["sha256"] or task["version"] != dependency["version"]:
                raise ValueError("The Skill SDK lock does not identify the selected Task API archive")
            wire = dependency["contract_version"]
    return {
        "path": path.relative_to(directory).as_posix(),
        "source_commit": commit,
        "version": metadata["version"],
        "contract_version": wire,
        "sha256": digest(path),
    }


def git(checkout, *args):
    return subprocess.check_output(["git", "-C", checkout, *args], text=True).strip()


def records(handoff, checkout=ROOT):
    raw = handoff.read_bytes()
    return board_records(json.loads(raw), sha256(raw).hexdigest(), checkout, handoff.parent.resolve())


def board_records(proof, attestation, checkout, directory):
    if proof["state"] != "protected-main":
        raise ValueError("Board records require a protected-main handoff")
    source = proof["source_commit"]
    if git(checkout, "rev-parse", f"{source}^{{tree}}") != proof["source_tree"]:
        raise ValueError("Skill Runtime source tree differs from the handoff")
    runtime_manifest = tomllib.loads(git(checkout, "show", f"{source}:runtime/Cargo.toml"))
    lock = subprocess.check_output(["git", "-C", checkout, "show", f"{source}:runtime/Cargo.lock"])
    if sha256(lock).hexdigest() != proof["runtime_lock_sha256"]:
        raise ValueError("Skill Runtime lock differs from the handoff")
    dependency = runtime_manifest["dependencies"][SDK]
    control = proof["robot_control"]["sdk"]
    control_archive = checked_path(directory, control)
    with tarfile.open(control_archive, "r:gz") as package:
        revision = json.loads(package_member(package, ".cargo_vcs_info.json"))["git"]
    if (Path(dependency["path"]).name != f'{SDK}-{control["sha256"]}'
            or runtime_manifest["package"]["metadata"]["robot-control"]["source-commit"] != control["source_commit"]
            or revision != {"sha1": control["source_commit"]}):
        raise ValueError("Robot Control SDK differs from the Runtime source pin")

    task = proof["archives"]["task_api"]
    skill = proof["archives"]["skill_sdk"]
    actual_task = public_sdk(directory, checked_path(directory, task), TASK, source)
    actual_skill = public_sdk(directory, checked_path(directory, skill), SKILL, source, actual_task)
    if task != actual_task or skill != actual_skill:
        raise ValueError("Public SDK metadata differs from the handoff")
    wire = version_number(git(checkout, "show", f"{source}:task-api/src/protocol-version"))
    profile = version_number(git(checkout, "show", f"{source}:runtime/src/profile-version"))
    if (proof["task_api_version"] != wire or task["contract_version"] != wire
            or proof["managed_profile_schema_version"] != profile):
        raise ValueError("The wire or managed profile version differs from the handoff")
    runtimes = proof["runtime"]
    runtime = runtimes["linux-aarch64"]
    for platform, asset in runtimes.items():
        if platform not in RUNTIME_TARGETS:
            raise ValueError(f"Unsupported Runtime platform: {platform}")
        with checked_path(directory, asset).open("rb") as executable:
            header = executable.read(20)
        # ELF64, little endian; e_machine identifies the target architecture.
        _, _, machine = RUNTIME_TARGETS[platform]
        if header[:6] != b"\x7fELF\x02\x01" or header[18:20] != machine.to_bytes(2, "little"):
            raise ValueError(f"The Runtime for {platform} must be a matching ELF")

    def record(asset, commit, version, contract, platform, sdk_inputs):
        return {
            "repository": REPOSITORY,
            "source_commit": commit,
            "version": version,
            "evidence_sha256": attestation,
            "contract_version": contract,
            "sha256": asset["sha256"],
            "platform": platform,
            "sdk_inputs": sdk_inputs,
        }

    task_contract = f'task-api-v{task["contract_version"]}'
    return {
        "schema_version": 2,
        "records": [
            record(task, task["source_commit"], task["version"], task_contract, None, []),
            record(skill, skill["source_commit"], skill["version"],
                   f'skill-execution-api-v{skill["contract_version"]}', None, [task["sha256"]]),
            record(runtime, source, runtime_manifest["package"]["version"],
                   task_contract, "linux-aarch64", [control["sha256"]]),
        ],
    }


def encoded(data):
    return (json.dumps(data, indent=2) + "\n").encode()


def build_release(output, checkout, control_path):
    source = git(checkout, "rev-parse", "HEAD")
    tree = git(checkout, "rev-parse", "HEAD^{tree}")
    if git(checkout, "status", "--porcelain"):
        raise ValueError("Build the handoff from a clean checkout")
    subprocess.run(
        ["git", "-C", checkout, "merge-base", "--is-ancestor", source, "refs/remotes/origin/main"],
        check=True,
    )
    if output.exists():
        raise ValueError(f"Release output already exists: {output}")
    with tarfile.open(control_path, "r:gz") as control:
        revision = json.loads(package_member(control, ".cargo_vcs_info.json"))["git"]
    control_digest = digest(control_path)
    pinned = checkout / "inputs" / control_path.name
    if digest(pinned) != control_digest or set(revision) != {"sha1"}:
        raise ValueError("Robot Control archive differs from the pinned build input")

    with TemporaryDirectory(prefix=".skill-board-", dir=output.parent) as working:
        work = Path(working)
        stage = work / "release"
        packages = stage / "packages"
        inputs = stage / "inputs"
        packages.mkdir(parents=True)
        inputs.mkdir()
        target = work / "target"
        env = os.environ | {"CARGO_TARGET_DIR": str(target)}
        subprocess.run(["ci/package_sdks.sh"], cwd=checkout, env=env, check=True)
        for triple, _, _ in RUNTIME_TARGETS.values():
            arguments = ["--target", triple] if triple else []
            subprocess.run(["ci/build_runtime.sh", *arguments], cwd=checkout, env=env, check=True)
        if git(checkout, "status", "--porcelain") or git(checkout, "rev-parse", "HEAD") != source:
            raise ValueError("The Skill source changed during the build")

        def package(name):
            archive, = (target / "package").glob(f"{name}-*.crate")
            return Path(shutil.copyfile(archive, packages / archive.name))

        task = public_sdk(stage, package(TASK), TASK, source)
        skill = public_sdk(stage, package(SKILL), SKILL, source, task)
        runtimes = {}
        for platform, (triple, directory_name, _) in RUNTIME_TARGETS.items():
            runtime = stage / directory_name / RUNTIME
            runtime.parent.mkdir()
            shutil.copy2(target / triple / "release" / RUNTIME, runtime)
            runtimes[platform] = {
                "path": runtime.relative_to(stage).as_posix(), "sha256": digest(runtime),
            }
        control = inputs / control_path.name
        shutil.copyfile(control_path, control)
        profile = version_number(git(checkout, "show", f"{source}:runtime/src/profile-version"))
        proof = {
            "state": "protected-main",
            "source_commit": source,
            "source_tree": tree,
            "archives": {"task_api": task, "skill_sdk": skill},
            "task_api_version": task["contract_version"],
            "managed_profile_schema_version": profile,
            "runtime": runtimes,
            "runtime_lock_sha256": digest(checkout / "runtime/Cargo.lock"),
            "robot_control": {"sdk": {
                "path": control.relative_to(stage).as_posix(),
                "sha256": control_digest,
                "source_commit": revision["sha1"],
            }},
        }
        handoff = stage / "handoff.json"
        handoff.write_bytes(encoded(proof))
        (stage / "board-records.json").write_bytes(encoded(records(handoff, checkout)))
        files = sorted(path for path in stage.rglob("*") if path.is_file())
        (stage / "SHA256SUMS").write_text("".join(
            f"{digest(path)}  {path.relative_to(stage)}\n" for path in files
        ))
        stage.rename(output)


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("handoff", nargs="?", type=Path)
    mode.add_argument("--build-release", metavar="DIRECTORY", type=Path)
    parser.add_argument("--checkout", type=Path, default=ROOT)
    parser.add_argument("--control-sdk", type=Path)
    args = parser.parse_args()
    if args.build_release is not None:
        if args.control_sdk is None:
            parser.error("--build-release requires --control-sdk")
        build_release(args.build_release.resolve(), args.checkout.resolve(), args.control_sdk.resolve())
    elif args.control_sdk is not None:
        parser.error("--control-sdk applies only to --build-release")
    else:
        print(json.dumps(records(args.handoff, args.checkout), indent=2))
