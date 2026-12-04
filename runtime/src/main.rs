// SPDX-FileCopyrightText: 2026 mimicverse.ai
// SPDX-License-Identifier: GPL-3.0-only

use std::path::Path;
use std::process::ExitCode;
use std::time::Duration;

use onboard_skill_execution_runtime::managed::{Profile, Startup, check_admission};

fn main() -> ExitCode {
    let arguments: Vec<_> = std::env::args_os().skip(1).collect();
    match arguments.as_slice() {
        [flag] if flag == "--version" => {
            println!(
                "onboard-skill-execution-runtime {}",
                env!("CARGO_PKG_VERSION")
            );
            ExitCode::SUCCESS
        }
        [action, option, path, mode @ ..] if action == "serve" && option == "--config" => {
            let startup = match mode {
                [] => Startup::Ordinary,
                [flag] if flag == "--prepare" => Startup::Prepared,
                _ => return usage(),
            };
            match Profile::load(Path::new(path))
                .and_then(|profile| profile.serve_systemd(None, startup))
            {
                Ok(()) => ExitCode::SUCCESS,
                Err(error) => failed(error),
            }
        }
        [action, option, path] if action == "check-config" && option == "--config" => {
            match Profile::check_config(Path::new(path)) {
                Ok(report) => {
                    println!("{report}");
                    ExitCode::SUCCESS
                }
                Err(error) => failed(error),
            }
        }
        [
            action,
            socket_flag,
            path,
            pid_flag,
            pid,
            uid_flag,
            uid,
            timeout_flag,
            timeout,
        ] if action == "check-admission"
            && socket_flag == "--socket"
            && pid_flag == "--peer-pid"
            && uid_flag == "--peer-uid"
            && timeout_flag == "--timeout-ms" =>
        {
            let (Some(pid), Some(uid), Some(timeout)) = (
                pid.to_str().and_then(|value| value.parse().ok()),
                uid.to_str().and_then(|value| value.parse().ok()),
                timeout.to_str().and_then(|value| value.parse().ok()),
            ) else {
                return usage();
            };
            match check_admission(Path::new(path), pid, uid, Duration::from_millis(timeout)) {
                Ok(report) => {
                    println!("{report}");
                    ExitCode::SUCCESS
                }
                Err(error) => failed(error),
            }
        }
        _ => usage(),
    }
}

fn failed(error: onboard_skill_execution_runtime::Error) -> ExitCode {
    eprintln!("skill runtime: {error}");
    ExitCode::FAILURE
}

fn usage() -> ExitCode {
    eprintln!(
        "usage: onboard-skill-execution-runtime serve --config PATH [--prepare]\n\
         or: onboard-skill-execution-runtime check-config --config PATH\n\
         or: onboard-skill-execution-runtime check-admission --socket PATH --peer-pid PID --peer-uid UID --timeout-ms MS"
    );
    ExitCode::FAILURE
}
