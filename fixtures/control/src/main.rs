// SPDX-FileCopyrightText: 2026 mimicverse.ai
// SPDX-License-Identifier: GPL-3.0-only

#[path = "../../skill/fixtures/read-only-host/src/fixture.rs"]
mod runtime_fixture;

use std::error::Error;
use std::fs;
use std::io::{self, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::{Duration, Instant};

use onboard_robot_control_sdk::{Adoption, Kind, Outcome, Request, WaitCondition};
use onboard_skill_execution_runtime::{ControlBinding, DeviceReadbackLimits, RobotControl};
use onboard_skill_execution_sdk::client::{Client, ClientError};
use onboard_skill_execution_sdk::execution::{
    CancelTarget, Cancellation, DeviceReceipt, Discover, ExecutionQuery, ExecutionRecord,
    ExecutionState, ExecutionUpdate, HandbackRecoveryStatus, Revise, Start,
};
use onboard_skill_execution_sdk::identity::{OperationKind, RequestId};
use onboard_skill_execution_sdk::skill::{EffectStatus, Scalar, Value};
use onboard_skill_execution_sdk::task::{
    Guarantee, OrchestrationMode, SubmitTask, TaskQuery, TaskState,
};
use onboard_skill_execution_sdk::wire::{self, FailureCode};

const IO_TIMEOUT: Duration = Duration::from_secs(5);
const JOINT: &str = "shoulder";
const MODE: &str = "discrete";

fn main() -> Result<(), Box<dyn Error>> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    match args.as_slice() {
        [command, phase, state, wasm, endpoint] if command == "host" => {
            serve(phase, Path::new(state), Path::new(wasm), endpoint)
        }
        [command, phase, state] if command == "client" => exercise(phase, Path::new(state)),
        _ => Err("usage: host PHASE STATE WASM CONTROL_SOCKET | client PHASE STATE".into()),
    }
}

fn serve(phase: &str, state: &Path, wasm: &Path, endpoint: &str) -> Result<(), Box<dyn Error>> {
    let current_binding = match phase {
        "rebind" | "recovered-restart" | "recovered-withdraw-restart" => "replacement-fleet",
        _ => "original-fleet",
    };
    let endpoint = Path::new(endpoint).to_owned();
    let resources = if phase == "denied" {
        "out-of-scope"
    } else {
        JOINT
    };
    let delayed_receipt = (phase == "late-cancel").then(|| state.to_owned());
    let expired_preparation = phase == "expired-preparation";
    let withdraw_after_failed_release =
        (phase == "withdraw-failed-handback").then(|| state.join("handback.waiting"));
    let withhold_handback = matches!(
        phase,
        "unknown" | "handback-failed" | "withdraw-failed-handback"
    );
    let lose_acquisition = phase == "lost-acquire-reply";
    let lose_submission = matches!(phase, "lost-submit-reply" | "lost-submit-pending-handback");
    let lose_release = phase == "lost-release-reply";
    let pending_handback = (phase.starts_with("pending-handback")
        || phase == "lost-submit-pending-handback")
        .then(|| state.to_owned());
    let trace_queries = matches!(
        phase,
        "handback-failed"
            | "withdraw-failed-handback"
            | "recovered-restart"
            | "recovered-withdraw-restart"
    );
    let disconnected = phase == "provider-disconnected";
    let before_acquire =
        (phase == "before-acquire-disconnected").then(|| state.join("provider.online"));
    let robot = RobotControl {
        readback: DeviceReadbackLimits {
            concurrency: 2.try_into()?,
            reply_reserve_ms: 50.try_into()?,
        },
        bindings: [(
            "fixture-sensor-input".into(),
            ControlBinding {
                run_binding: current_binding.into(),
                mode: MODE.into(),
                resources: vec![resources.into()],
            },
        )]
        .into(),
        connect: Box::new(move |timeout| {
            if disconnected
                || before_acquire.as_ref().is_some_and(|path| !path.exists())
                || pending_handback
                    .as_ref()
                    .is_some_and(|path| path.join("provider.offline").exists())
            {
                return Err(io::ErrorKind::ConnectionRefused.into());
            }
            let client = UnixStream::connect(&endpoint)?;
            client.set_read_timeout(Some(timeout))?;
            client.set_write_timeout(Some(timeout))?;
            if delayed_receipt.is_some()
                || expired_preparation
                || withhold_handback
                || trace_queries
                || lose_acquisition
                || lose_submission
                || lose_release
                || pending_handback.is_some()
            {
                let (outer, mut peer) = UnixStream::pair()?;
                let directory = delayed_receipt.clone();
                let handback = pending_handback.clone();
                let withdraw_after_failed_release = withdraw_after_failed_release.clone();
                let slow = handback
                    .as_ref()
                    .is_some_and(|path| path.ends_with("pending-handback-slow"));
                std::thread::spawn(move || -> io::Result<()> {
                    let claims =
                        onboard_robot_control_sdk::accept_execution_binding(&mut peer, Ok)?;
                    let mut control =
                        onboard_robot_control_sdk::Client::bind_execution(client, &claims)?;
                    loop {
                        onboard_robot_control_sdk::respond(&mut peer, |request| {
                            if expired_preparation && let Request::Submit { until, .. } = &request {
                                let remaining = until
                                    .ns
                                    .saturating_sub(onboard_robot_control_sdk::monotonic_ns());
                                std::thread::sleep(
                                    Duration::from_nanos(remaining) + Duration::from_millis(2),
                                );
                            }
                            if let Some(path) = &withdraw_after_failed_release
                                && matches!(
                                    &request,
                                    Request::Wait {
                                        condition: WaitCondition::Handback,
                                        ..
                                    }
                                )
                            {
                                fs::write(path, [])?;
                            }
                            let reply = control.call(&request);
                            if withhold_handback
                                && let Request::Wait {
                                    condition: WaitCondition::Handback,
                                    until,
                                    ..
                                } = &request
                            {
                                // Control expires its conservative clock projection
                                // before the Task timer. Hold that EOF or reply so this
                                // case exercises the Task deadline deterministically.
                                let remaining = until
                                    .ns
                                    .saturating_sub(onboard_robot_control_sdk::monotonic_ns());
                                std::thread::sleep(
                                    Duration::from_nanos(remaining) + Duration::from_millis(10),
                                );
                            }
                            let reply = reply?;
                            if trace_queries
                                && matches!(
                                    &request,
                                    Request::Acquire { .. } | Request::Release { .. }
                                )
                            {
                                eprintln!(
                                    "control-recovery {}",
                                    serde_json::json!({
                                        "binding": claims.run_binding, "execution": claims.execution,
                                        "request": request, "reply": reply
                                    })
                                );
                            }
                            if trace_queries && let Request::Query(op) = &request {
                                eprintln!(
                                    "control-query {}",
                                    serde_json::json!({
                                        "binding": claims.run_binding, "execution": claims.execution,
                                        "operation": op, "reply": reply
                                    })
                                );
                            }
                            if let Some(directory) = &handback {
                                if slow && matches!(request, Request::Submit { .. }) {
                                    assert!(matches!(reply, Outcome::Submitted { .. }));
                                    return Ok(Outcome::Pending);
                                }
                                if matches!(request, Request::Release { .. }) {
                                    assert!(
                                        matches!(
                                            reply,
                                            Outcome::Pending
                                                | Outcome::Closed {
                                                    handed_back: true,
                                                    ..
                                                }
                                        ),
                                        "unexpected original Release outcome: {reply:?}"
                                    );
                                    fs::OpenOptions::new()
                                        .write(true)
                                        .create_new(true)
                                        .open(directory.join("handback.pending"))?;
                                    return Ok(Outcome::Pending);
                                }
                                if matches!(&request, Request::Wait { operation, .. } if operation.kind == Kind::Release)
                                    && !directory.join("handback.visible").exists()
                                {
                                    if slow {
                                        fs::write(directory.join("handback.slow-query"), [])?;
                                        std::thread::sleep(Duration::from_secs(2));
                                    } else {
                                        wait_for(&directory.join("handback.visible"))?;
                                    }
                                }
                                if matches!(&request, Request::Query(op) if op.kind == Kind::Release)
                                    && !directory.join("handback.visible").exists()
                                {
                                    return Ok(Outcome::Pending);
                                }
                            }
                            if (lose_acquisition && matches!(request, Request::Acquire { .. }))
                                || (lose_submission && matches!(request, Request::Submit { .. }))
                                || (lose_release && matches!(request, Request::Release { .. }))
                            {
                                eprintln!("Fixture dropped a recorded Robot Control reply");
                                return Err(io::ErrorKind::ConnectionAborted.into());
                            }
                            if let Some(directory) = &directory
                                && matches!(request, Request::Submit { .. })
                            {
                                fs::write(directory.join("submission.ready"), [])?;
                                wait_for(&directory.join("submission.release"))?;
                            }
                            Ok(reply)
                        })?;
                    }
                });
                outer.set_read_timeout(Some(timeout))?;
                outer.set_write_timeout(Some(timeout))?;
                return Ok(outer);
            }
            Ok(client)
        }),
    };
    let observation = (phase == "revise-target").then(|| "delayed-evidence".to_owned());
    runtime_fixture::serve_fixture(wasm, state, 42, observation, Some(robot))
}

fn exercise(phase: &str, state: &Path) -> Result<(), Box<dyn Error>> {
    let client = Client::new(state.join("runtime.sock"), IO_TIMEOUT)?;
    let history = state.join("original.pb");
    let request = state.join("original-start.pb");
    if matches!(
        phase,
        "reconnect"
            | "rebind"
            | "provider-disconnected"
            | "recovered-restart"
            | "recovered-withdraw-restart"
    ) {
        let original = wire::read_frame::<ExecutionRecord>(fs::File::open(history)?)?;
        let start = wire::read_frame::<Start>(fs::File::open(request)?)?;
        let receipt = original
            .receipt
            .as_ref()
            .ok_or("missing original execution")?;
        let live = client.query_device(receipt.execution_id)?;
        assert_eq!(&client.start(start.clone())?, receipt);
        let stored = client.query(ExecutionQuery::Request(
            start.request_id.ok_or("missing Start identity")?,
        ))?;
        assert_eq!(stored, original);
        let action = original.device.ok_or("missing original device action")?;
        assert_eq!(live, action);
        if phase == "provider-disconnected" {
            assert!(
                matches!(client.query_control_receipts(receipt.execution_id),
                Err(ClientError::Rejected(error)) if error.code() == FailureCode::Unavailable)
            );
        } else if matches!(phase, "recovered-restart" | "recovered-withdraw-restart") {
            assert_eq!(client.query_control_receipts(receipt.execution_id)?, action);
        }
        println!(
            "{phase}: original operation {} and release recovered",
            action.operation
        );
        return Ok(());
    }
    let setup = client.preflight(0)?;
    let (submit_operation, start_operation) = match phase {
        "no-feedback" => ("fixture-submit-no-feedback", "fixture-start-no-feedback"),
        "observation-disconnected" => ("fixture-submit-disconnected", "fixture-start-disconnected"),
        _ => ("fixture-submit", "fixture-start"),
    };
    let submission = RequestId {
        principal: setup.principal.clone(),
        operation_id: submit_operation.into(),
        kind: OperationKind::SubmitTask as i32,
        window: setup.window,
    };
    let task = client.submit_task(SubmitTask {
        request_id: Some(submission.clone()),
        release: setup.release,
        object: "fixture-sensor".into(),
        contract_id: "observe-reading".into(),
        goal: "Exercise the bound discrete operation".into(),
        orchestration_mode: OrchestrationMode::ApplicationDriven as i32,
        guarantee: Guarantee::BestEffort as i32,
        method_version: None,
        targets: Vec::new(),
    })?;
    let available = client.discover(Discover {
        task_id: task.task_id,
        release: task.release,
    })?;
    let [entry] = available.entries.as_slice() else {
        return Err("expected one device entry".into());
    };
    let window = available.window.ok_or("missing Start window")?;
    let slow = phase == "pending-handback-slow";
    let withdraw_after_failed_release = phase == "withdraw-failed-handback";
    let unconfirmed_handback = matches!(
        phase,
        "handback-failed" | "unknown" | "withdraw-failed-handback"
    );
    let start_clock = Instant::now();
    let start = Start {
        request_id: Some(RequestId {
            principal: setup.principal,
            operation_id: start_operation.into(),
            kind: OperationKind::Start as i32,
            window: Some(window),
        }),
        task_id: task.task_id,
        task_revision: available.task_revision,
        entry_id: entry
            .entry
            .as_ref()
            .and_then(|value| value.entry.as_ref())
            .ok_or("missing selected entry")?
            .id
            .clone(),
        binding: entry.binding.clone(),
        target: Some(Value {
            scalar: Some(Scalar::Boolean(true)),
        }),
        deadline_ms: setup.now_ms
            + if slow {
                1_100
            } else if withdraw_after_failed_release {
                7_000
            } else if phase == "handback-failed" {
                2_500
            } else if unconfirmed_handback || phase == "pending-handback-timeout" {
                1_500
            } else {
                6_000
            },
        release: available.release,
        step: 0,
    };
    let receipt = client.start(start.clone())?;
    let original = start.request_id.clone().ok_or("missing Start identity")?;
    if phase == "revise-target" {
        revise_target(&client, state, &start, receipt.execution_id)?;
    }
    if phase == "late-cancel" {
        wait_for(&state.join("submission.ready"))?;
        let cancellation = client.cancel(CancelTarget::OriginalStart(original.clone()))?;
        assert_eq!(cancellation.disposition(), Cancellation::Requested);
        fs::write(state.join("submission.release"), [])?;
    }
    if phase.starts_with("pending-handback") || phase == "lost-submit-pending-handback" {
        wait_for(&state.join("handback.pending"))?;
        assert_eq!(
            client
                .query(ExecutionQuery::Request(original.clone()))?
                .state(),
            ExecutionState::Running
        );
        if phase == "pending-handback-cancel" {
            assert_eq!(
                client
                    .cancel(CancelTarget::OriginalStart(original.clone()))?
                    .disposition(),
                Cancellation::Requested
            );
        }
        if phase == "lost-submit-pending-handback" {
            let deadline = Instant::now() + IO_TIMEOUT;
            loop {
                let current = client.query(ExecutionQuery::Request(original.clone()))?;
                assert_eq!(current.state(), ExecutionState::Running);
                let action = current.device.ok_or("missing original device action")?;
                assert!(matches!(outcome(action.release)?, Some(Outcome::Pending)));
                if matches!(
                    outcome(action.submission),
                    Ok(Some(Outcome::Submitted { .. }))
                ) {
                    println!(
                        "Original adoption was visible while the original Release was pending"
                    );
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "original Submit was not recovered before handback"
                );
                std::thread::sleep(Duration::from_millis(2));
            }
        }
        if !slow && phase != "pending-handback-timeout" {
            fs::write(state.join("handback.visible"), [])?;
        }
    }
    if matches!(phase, "handback-failed" | "withdraw-failed-handback") {
        let stop = Instant::now() + IO_TIMEOUT;
        loop {
            match client.query_device(receipt.execution_id) {
                Ok(action)
                    if matches!(
                        outcome(
                            action
                                .release
                                .as_ref()
                                .filter(|r| !r.outcome.is_empty())
                                .cloned()
                        )?,
                        Some(Outcome::Closed {
                            handed_back: false,
                            ..
                        })
                    ) =>
                {
                    assert_eq!(
                        action.handback_recovery_status(),
                        HandbackRecoveryStatus::WaitingForSettlement
                    );
                    assert!(action.recovery_release.is_none());
                    assert!(matches!(
                        client.recover_handback(receipt.execution_id),
                        Err(ClientError::Rejected(error)) if error.code() == FailureCode::PendingReconciliation
                    ));
                    println!(
                        "Original Release failed while execution was settling; recovery remained pending"
                    );
                    break;
                }
                Err(ClientError::Rejected(error)) if error.code() == FailureCode::NotAdmitted => {}
                Err(error) => return Err(error.into()),
                _ => {}
            }
            assert!(
                Instant::now() < stop,
                "failed original Release did not become visible"
            );
            std::thread::sleep(Duration::from_millis(2));
        }
    }
    if withdraw_after_failed_release {
        wait_for(&state.join("handback.waiting"))?;
        client.withdraw_submission(submission.clone())?;
        assert_eq!(
            client
                .query_task(TaskQuery::Submission(submission))?
                .state(),
            TaskState::Interrupted
        );
    }
    let stop = Instant::now()
        + if withdraw_after_failed_release {
            Duration::from_secs(2)
        } else {
            IO_TIMEOUT
        };
    let record = loop {
        let state = client.query(ExecutionQuery::Request(original.clone()))?;
        if matches!(
            state.state(),
            ExecutionState::Finished
                | ExecutionState::Failed
                | ExecutionState::Cancelled
                | ExecutionState::TimedOut
        ) {
            break state;
        }
        assert!(
            Instant::now() < stop,
            "device execution did not settle: {state:?}"
        );
        std::thread::sleep(Duration::from_millis(2));
    };
    assert_eq!(record.receipt.as_ref(), Some(&receipt));
    assert_eq!(client.start(start.clone())?, receipt);
    if phase == "before-acquire-disconnected" {
        assert_eq!(record.state(), ExecutionState::Failed);
        assert!(record.device.is_none() && record.effective_revision.is_none());
        assert!(!record.reason.is_empty());
        fs::write(state.join("provider.online"), [])?;
        assert!(matches!(
            client.query_device(receipt.execution_id),
            Err(ClientError::Rejected(failure)) if failure.code() == FailureCode::NotAdmitted
        ));
        assert_eq!(client.query(ExecutionQuery::Request(original))?, record);
        println!(
            "connection refused before Acquire: original Start retained with no device action"
        );
        return Ok(());
    }
    if slow {
        assert!(state.join("handback.slow-query").exists());
        assert!(
            start_clock.elapsed() < Duration::from_millis(1_450),
            "device settlement exceeded the single absolute cutoff: {:?}",
            start_clock.elapsed()
        );
        println!(
            "multiple original queries cut off after {:?}",
            start_clock.elapsed()
        );
    }
    if matches!(phase, "no-feedback" | "observation-disconnected") {
        let report = record
            .report
            .ok_or("missing unavailable observation report")?;
        let effect = &report.effects.ok_or("missing unknown effect")?.verdicts[0];
        let expected = match phase {
            "no-feedback" => "Robot Control has not published joint feedback",
            _ => "Robot Control observation stream disconnected",
        };
        assert_eq!(effect.status(), EffectStatus::Unknown);
        assert_eq!(effect.reason, expected);
        assert!(report.observation.is_none() && record.device.is_none());
        assert!(record.effective_revision.is_none());
        println!(
            "{phase}: execution {} retained Unknown with no device calls",
            receipt.execution_id
        );
        return Ok(());
    }
    let device = record.device.as_ref().ok_or("missing device action")?;
    if matches!(
        phase,
        "pending-handback-cancel" | "pending-handback-timeout" | "pending-handback-slow"
    ) {
        let expected = if phase == "pending-handback-cancel" {
            ExecutionState::Cancelled
        } else {
            assert_eq!(outcome(device.release.clone())?, Some(Outcome::Pending));
            fs::write(state.join("handback.visible"), [])?;
            ExecutionState::TimedOut
        };
        assert_eq!(record.state(), expected);
        let live = client.query_device(receipt.execution_id)?;
        assert!(matches!(
            outcome(live.release.clone())?,
            Some(Outcome::Closed {
                handed_back: true,
                ..
            })
        ));
        let stored = client.query(ExecutionQuery::Request(original))?;
        assert_eq!(stored.state(), expected);
        assert!(stored.report.is_none());
        let stored = stored.device.ok_or("missing settled device action")?;
        assert_eq!(stored.operation, device.operation);
        assert_eq!(stored.submission, device.submission);
        assert_eq!(stored.release, live.release);
        fs::write(state.join("provider.offline"), [])?;
        assert_eq!(client.query_device(receipt.execution_id)?, stored);
        assert_eq!(
            client.query_task(TaskQuery::TaskId(task.task_id))?.state(),
            TaskState::Active
        );
        println!("{phase}: original adoption and handback retained after {expected:?}");
        return Ok(());
    }
    if phase == "lost-acquire-reply" {
        assert_eq!(record.state(), ExecutionState::Failed);
        assert!(device.submission.is_none());
        let Some(Outcome::Closed {
            grant,
            device_generation: Some(generation),
            handed_back: true,
            ..
        }) = outcome(device.release.clone())?
        else {
            return Err("original Release did not confirm handback".into());
        };
        assert!(matches!(
            outcome(device.acquisition.clone())?,
            Some(Outcome::Granted {
                grant: original, device_generation, ..
            } | Outcome::Closed {
                grant: original, device_generation: Some(device_generation), handed_back: true, ..
            }) if original == grant && device_generation == generation
        ));
        assert_eq!(client.query_device(receipt.execution_id)?, *device);
        println!("lost Acquire reply: original handback retained with no Submit");
        return Ok(());
    }
    if phase == "denied" {
        assert_eq!(record.state(), ExecutionState::Failed);
        assert!(matches!(
            outcome(device.acquisition.clone())?,
            Some(Outcome::Denied(_))
        ));
        assert!(device.submission.is_none() && device.release.is_none());
        assert!(record.effective_revision.is_none());
        println!("denied: no submission or release was required");
        return Ok(());
    }
    if phase == "expired-preparation" {
        assert_eq!(record.state(), ExecutionState::Failed);
        assert!(matches!(
            outcome(device.submission.clone())?,
            Some(Outcome::Denied(_))
        ));
        assert!(record.effective_revision.is_none());
        println!("expired-preparation: provider refused submission after the evidence window");
        return Ok(());
    }
    if unconfirmed_handback {
        assert_eq!(
            record.state(),
            if withdraw_after_failed_release {
                ExecutionState::Cancelled
            } else {
                ExecutionState::TimedOut
            }
        );
        assert!(matches!(
            outcome(device.release.clone())?,
            Some(Outcome::Closed {
                handed_back: false,
                ..
            })
        ));
        let adoption = if phase == "unknown" {
            Adoption::Unknown
        } else {
            Adoption::Adopted
        };
        assert!(
            matches!(outcome(device.submission.clone())?, Some(Outcome::Submitted { axes, .. })
            if matches!(axes.as_slice(), [axis] if axis.adoption == adoption))
        );
        assert!(record.report.is_none() && record.effective_revision.is_none());
        assert_eq!(
            client.query_task(TaskQuery::TaskId(task.task_id))?.state(),
            if withdraw_after_failed_release {
                TaskState::Interrupted
            } else {
                TaskState::Active
            }
        );
        if matches!(phase, "handback-failed" | "withdraw-failed-handback") {
            let id = receipt.execution_id;
            let before = client.query_device(id)?;
            assert!(before.recovery_release.is_none());
            assert_eq!(
                before.handback_recovery_status(),
                HandbackRecoveryStatus::Ready
            );
            let Some(Outcome::Closed {
                grant,
                device_generation: Some(generation),
                handed_back: false,
                ..
            }) = outcome(before.release.clone())?
            else {
                return Err("expected an original failed handback from Control".into());
            };
            fs::write(state.join("feedback.stopped"), [])?;
            let recovered = client.recover_handback(id)?;
            let followup = recovered
                .recovery_release
                .as_ref()
                .ok_or("missing recovery Release")?;
            assert_ne!(followup.operation, before.operation);
            assert!(matches!(outcome(followup.receipt.clone())?,
                Some(Outcome::Closed { grant: g, device_generation: Some(d), handed_back: true, .. })
                    if (g, d) == (grant, generation)));
            let online = client.query_device(id)?;
            assert_eq!(online.release, before.release);
            assert_eq!(
                online.handback_recovery_status(),
                HandbackRecoveryStatus::Unspecified
            );
            assert_eq!(online.submission, before.submission);
            assert_eq!(online.recovery_release, recovered.recovery_release);
            assert!(matches!(outcome(online.acquisition.clone())?,
                Some(Outcome::Closed { grant: g, device_generation: Some(d), handed_back: true, .. })
                    if (g, d) == (grant, generation)));
            assert_eq!(client.recover_handback(id)?, online);
            assert_eq!(client.query_control_receipts(id)?, online);
            let stored = client.query(ExecutionQuery::Request(original))?;
            assert_eq!(stored.state(), record.state());
            assert_eq!(stored.report, record.report);
            assert_eq!(stored.device.as_ref(), Some(&online));
            wire::write_frame(fs::File::create(history)?, &stored)?;
            wire::write_frame(fs::File::create(request)?, &start)?;
        }
        println!(
            "{phase}: original {adoption:?} adoption remains recorded after {:?}",
            record.state()
        );
        return Ok(());
    }
    if phase == "late-cancel" {
        assert_eq!(record.state(), ExecutionState::Cancelled);
        assert!(
            matches!(outcome(device.submission.clone())?, Some(Outcome::Submitted { axes, .. })
            if matches!(axes.as_slice(), [axis] if axis.adoption == Adoption::Adopted))
        );
        assert!(matches!(
            outcome(device.release.clone())?,
            Some(Outcome::Closed {
                handed_back: true,
                ..
            })
        ));
        assert_eq!(
            client.query_task(TaskQuery::TaskId(task.task_id))?.state(),
            TaskState::Active
        );
        println!("late-cancel: cancellation retained with original adoption and handback");
        return Ok(());
    }
    assert_eq!(record.state(), ExecutionState::Finished);
    assert_eq!(record.effective_revision, Some(record.revision));
    if phase == "revise-target" {
        assert_eq!(record.revision, 2);
    }
    if phase == "observed" {
        let report = record
            .report
            .as_ref()
            .ok_or("missing observed execution report")?;
        let observation = report
            .observation
            .as_ref()
            .ok_or("missing retained feedback")?;
        assert_eq!(
            observation.value.as_ref().and_then(|value| value.scalar),
            Some(Scalar::Boolean(false))
        );
        let reference = observation
            .reference
            .as_ref()
            .ok_or("missing feedback identity")?;
        assert!(reference.id.starts_with("fixture-binding/"));
        assert_eq!(reference.binding, receipt.binding);
        assert!(reference.sampled_at_ms <= report.sealed_at_ms);
        assert!(report.sealed_at_ms < reference.valid_until_ms);
        println!(
            "retained Robot Control feedback {} sampled at {}",
            reference.id, reference.sampled_at_ms
        );
    }
    assert!(
        matches!(outcome(device.submission.clone())?, Some(Outcome::Submitted { axes, .. })
        if matches!(axes.as_slice(), [axis] if axis.adoption == Adoption::Adopted))
    );
    assert!(matches!(
        outcome(device.release.clone())?,
        Some(Outcome::Closed {
            handed_back: true,
            ..
        })
    ));
    assert_eq!(
        client.query_task(TaskQuery::TaskId(task.task_id))?.state(),
        TaskState::Succeeded
    );
    wire::write_frame(fs::File::create(history)?, &record)?;
    wire::write_frame(fs::File::create(request)?, &start)?;
    println!(
        "{phase}: execution {} adopted and handed back",
        receipt.execution_id
    );
    Ok(())
}

fn revise_target(
    client: &Client,
    directory: &Path,
    start: &Start,
    execution: u64,
) -> Result<(), Box<dyn Error>> {
    let stop = Instant::now() + IO_TIMEOUT;
    let query = |revision| -> Result<ExecutionRecord, Box<dyn Error>> {
        loop {
            let record = client.query(ExecutionQuery::ExecutionId(execution))?;
            if record.revision == revision && record.state() == ExecutionState::AwaitingEvidence {
                return Ok(record);
            }
            assert!(
                Instant::now() < stop,
                "execution did not wait for evidence: {record:?}"
            );
            std::thread::sleep(Duration::from_millis(2));
        }
    };
    let pending = query(1)?;
    let mut identity = start.request_id.clone().ok_or("missing Start identity")?;
    identity.kind = OperationKind::Revise as i32;
    identity.operation_id = "negative-device-target".into();
    let mut change = Revise {
        request_id: Some(identity),
        update: Some(ExecutionUpdate {
            execution_id: execution,
            expected_revision: 1,
            task_revision: start.task_revision,
            binding: start.binding.clone(),
            target: Some(Value {
                scalar: Some(Scalar::Boolean(false)),
            }),
            deadline_ms: start.deadline_ms,
            event_id: None,
        }),
    };
    assert!(
        matches!(client.revise(change.clone()), Err(ClientError::Rejected(failure))
        if failure.code() == FailureCode::InvalidRequest)
    );
    assert_eq!(
        client.query(ExecutionQuery::ExecutionId(execution))?,
        pending
    );
    assert!(pending.device.is_none());
    println!(
        "negative target rejected; original execution {execution} stayed at revision 1 without adoption"
    );

    let affirmative = change.request_id.as_mut().unwrap();
    affirmative.operation_id = "affirmative-device-target".into();
    let identity = affirmative.clone();
    change.update.as_mut().unwrap().target = start.target.clone();
    let receipt = client.revise(change.clone())?;
    assert_eq!(receipt.revision, 2);
    assert_eq!(client.revise(change)?, receipt);
    assert_eq!(client.query_revision(identity)?, receipt);
    assert!(query(2)?.device.is_none());
    let mut deliveries = [0, 0];
    for delivered in &mut deliveries {
        let mut gate = UnixStream::connect(directory.join("evidence.sock"))?;
        gate.set_read_timeout(Some(IO_TIMEOUT))?;
        gate.write_all(&[0])?;
        gate.read_exact(std::slice::from_mut(delivered))?;
    }
    deliveries.sort_unstable();
    assert_eq!(deliveries, [0, 1]);
    println!("affirmative revision 2 replayed and queried by its original number");
    Ok(())
}

fn outcome(receipt: Option<DeviceReceipt>) -> Result<Option<Outcome>, io::Error> {
    receipt
        .map(|value| serde_json::from_slice(&value.outcome).map_err(io::Error::from))
        .transpose()
}

fn wait_for(path: &Path) -> io::Result<()> {
    let deadline = Instant::now() + IO_TIMEOUT;
    while !path.exists() {
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "fixture did not reach the receipt boundary",
            ));
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    Ok(())
}
