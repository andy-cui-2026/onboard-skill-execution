// SPDX-FileCopyrightText: 2026 mimicverse.ai
// SPDX-License-Identifier: GPL-3.0-only

use std::io;
use std::net::Shutdown;
use std::os::unix::net::UnixStream;
use std::time::Duration;

use onboard_skill_execution_sdk::execution::{
    DeviceAction, DeviceSubmission, HandbackRecoveryStatus, LocomotionOrigin,
};
use onboard_skill_execution_sdk::skill::{Scalar, WalkTarget};
use onboard_skill_execution_sdk::task::TaskState;
use onboard_skill_execution_sdk::wire::{FailureCode, Outcome};

use super::{
    CachedOutcome, DeviceReadback, DeviceTarget, ReceiptOutcomes, Runtime, cached_outcome, control,
    pending, save_outcome, store, unconfirmed, was_adopted,
};
use crate::local_io::DeadlineStream;
use crate::{Error, Result, TaskMethod};

/// The existing device worker owns this connection until the original grant closes.
pub(crate) struct LocomotionSession {
    pub(crate) task_id: u64,
    pub(crate) principal: String,
    claim_duration_ms: u64,
    claim: control::ExecutionBinding,
    pub(crate) origin: LocomotionOrigin,
    grant: u64,
    generation: u64,
    until: control::Deadline,
    socket: UnixStream,
    disconnected: bool,
}

impl LocomotionSession {
    fn call(
        &mut self,
        io_timeout: Duration,
        request: &control::Request,
    ) -> io::Result<control::Outcome> {
        let result = self.socket.try_clone().and_then(|socket| {
            let mut stream = DeadlineStream::new(socket, io_timeout);
            control::RequestFrame::encode(request)?.write_to(&mut stream)?;
            control::read_outcome(&mut stream)
        });
        if result.is_err() {
            // A partially read reply cannot be the prefix of another exchange.
            // EOF closes the original Control authorization.
            self.disconnected = true;
            let _ = self.socket.shutdown(Shutdown::Both);
        }
        result
    }

    pub(crate) fn renewal_delay(&self, io_timeout: Duration) -> Duration {
        let remaining =
            Duration::from_nanos(self.claim.until.ns.saturating_sub(control::monotonic_ns()));
        remaining.saturating_sub(io_timeout.saturating_mul(2))
    }

    pub(crate) fn renew(&mut self, runtime: &Runtime) -> bool {
        let mut claim = self.claim.clone();
        let previous = claim.until;
        claim.until =
            runtime.device_deadline(crate::now_ms().saturating_add(self.claim_duration_ms));
        let grant = self.grant;
        let remaining = Duration::from_nanos(previous.ns.saturating_sub(control::monotonic_ns()));
        match self.call(
            runtime.limits.io_timeout.min(remaining),
            &control::Request::RenewManualLocomotion {
                grant,
                claim: claim.clone(),
            },
        ) {
            Ok(control::Outcome::ManualLocomotionRenewed {
                grant: actual,
                authorized_until,
            }) if actual == grant
                && authorized_until.boot == previous.boot
                && authorized_until.ns > previous.ns
                && authorized_until.ns > control::monotonic_ns()
                && authorized_until.ns <= claim.until.ns =>
            {
                claim.until = authorized_until;
                self.claim = claim;
                true
            }
            _ => false,
        }
    }
}

pub(crate) enum ManualCommand {
    Adopted,
    Rejected,
    Unconfirmed,
}

impl Runtime {
    pub(crate) fn locomotion_is_live(
        &self,
        store: &store::Store,
        session: &LocomotionSession,
    ) -> Result<bool> {
        if !store::admissions_open(&store.connection)?
            || !store::task(&store.connection, session.task_id, &session.principal)?
                .is_some_and(|task| task.state == TaskState::Active)
        {
            return Ok(false);
        }
        let (original, _) = store::device_readback(&store.connection, session.origin.execution_id)?;
        let outcomes = ReceiptOutcomes::default();
        Ok(matches!(
            cached_outcome(&outcomes.acquisition, original.acquisition.as_ref()),
            Some(control::Outcome::ManualLocomotionGranted { .. })
        ))
    }

    pub(crate) fn operate_manual_motion(
        &self,
        work: &store::Work,
        method: &TaskMethod,
        target: DeviceTarget<'_>,
        owner: &mut Option<LocomotionSession>,
    ) -> Result<ManualCommand> {
        let transition = matches!(target, DeviceTarget::Transition);
        let config = self.robot_control.as_ref().ok_or(Error::CorruptStore)?;
        let key = work.receipt.binding.as_ref().ok_or(Error::CorruptStore)?;
        let binding = config.bindings.get(&key.id).ok_or(Error::CorruptStore)?;
        let step = work.receipt.step;
        let origin = if step == 0 {
            if owner.is_some() {
                return Err(Error::CorruptStore);
            }
            LocomotionOrigin {
                execution_id: work.receipt.execution_id,
                revision: work.revision,
            }
        } else {
            let Some(owner) = owner.as_ref().filter(|s| s.task_id == work.receipt.task_id) else {
                return Ok(ManualCommand::Unconfirmed);
            };
            owner.origin.clone()
        };
        // Submit 1 belongs to the original enable. A new Start never reuses a speed number.
        let number = u64::from(step) + 2;
        let mut action = DeviceAction {
            execution_id: work.receipt.execution_id,
            revision: work.revision,
            operation: number,
            run_binding: binding.run_binding.clone(),
            mode: binding.mode.clone(),
            step,
            locomotion_origin: Some(origin),
            ..DeviceAction::default()
        };
        let command = match (target, work.target.scalar) {
            (DeviceTarget::Walk(_), Some(Scalar::WalkTarget(velocity))) => {
                control::Command::WalkVelocity {
                    mode: binding.mode.clone(),
                    velocity: body_velocity(velocity),
                }
            }
            (DeviceTarget::Transition, Some(Scalar::Boolean(true))) if step == 0 => {
                control::Command::SelectTransition {
                    mode: binding.mode.clone(),
                }
            }
            _ => return Err(Error::CorruptStore),
        };
        let mut outcomes = ReceiptOutcomes::default();
        if step == 0 {
            *owner = self.open_locomotion(work, method, target, &mut action, &mut outcomes)?;
        }
        let Some(session) = owner.as_mut() else {
            return Ok(ManualCommand::Unconfirmed);
        };
        let claim_until = session.claim.until.clone();
        let mut until = self.device_deadline(work.deadline_ms);
        until.ns = until.ns.min(claim_until.ns);
        if step == 0 {
            let opening = session.until.clone();
            if !self.enable_locomotion(session, &mut action, &mut outcomes, target, 1, &opening)? {
                return Ok(ManualCommand::Unconfirmed);
            }
        }
        let remaining = until.ns.saturating_sub(control::monotonic_ns());
        if remaining == 0 {
            return Ok(ManualCommand::Unconfirmed);
        }
        action.submission = Some(pending());
        if !self.stage_device(&action, target)? {
            return Ok(ManualCommand::Unconfirmed);
        }
        let exchange = self.limits.io_timeout.min(Duration::from_nanos(remaining));
        let reply = session.call(
            exchange,
            &control::Request::Submit {
                number,
                grant: session.grant,
                command,
                until,
            },
        );
        action.submission = Some(save_outcome(&mut outcomes.submission, reply));
        self.record_device(&action)?;
        let remaining =
            Duration::from_nanos(claim_until.ns.saturating_sub(control::monotonic_ns()));
        let (condition, wait) = if transition {
            (control::WaitCondition::TransitionFinished, remaining)
        } else {
            (
                control::WaitCondition::Receipt,
                self.limits.io_timeout.min(remaining),
            )
        };
        let deadline = work
            .deadline_ms
            .min(crate::now_ms().saturating_add(millis(wait)));
        self.wait_device_receipt(
            &mut action,
            &mut outcomes,
            control::Operation {
                kind: control::Kind::Submit,
                number,
            },
            condition,
            deadline,
            true,
        )?;
        Ok(
            match cached_outcome(&outcomes.submission, action.submission.as_ref()) {
                Some(control::Outcome::ManualMotionAdopted(adoption))
                    if !transition
                        && adoption.number == number
                        && adoption.transaction.generation == session.generation
                        && adoption.commanded_velocity.is_some()
                        && !session.disconnected =>
                {
                    ManualCommand::Adopted
                }
                Some(control::Outcome::ManualTransitionFinished {
                    first_adoption,
                    terminal_transaction,
                    completed_at,
                }) if transition
                    && !session.disconnected
                    && first_adoption.number == number
                    && first_adoption.transaction.generation == session.generation
                    && terminal_transaction.generation == session.generation
                    && first_adoption.adopted_at.boot == claim_until.boot
                    && completed_at.boot == claim_until.boot
                    && first_adoption.adopted_at.ns <= completed_at.ns
                    && completed_at.ns < claim_until.ns =>
                {
                    ManualCommand::Adopted
                }
                Some(control::Outcome::Denied(_)) if step != 0 && !session.disconnected => {
                    ManualCommand::Rejected
                }
                _ => ManualCommand::Unconfirmed,
            },
        )
    }

    fn enable_locomotion(
        &self,
        session: &mut LocomotionSession,
        action: &mut DeviceAction,
        outcomes: &mut ReceiptOutcomes,
        target: DeviceTarget<'_>,
        number: u64,
        until: &control::Deadline,
    ) -> Result<bool> {
        action.preparation = Some(DeviceSubmission {
            operation: number,
            receipt: Some(pending()),
        });
        if !self.stage_device(action, target)? {
            return Ok(false);
        }
        let remaining = Duration::from_nanos(until.ns.saturating_sub(control::monotonic_ns()));
        let reply = session.call(
            self.limits.io_timeout.min(remaining),
            &control::Request::Submit {
                number,
                grant: session.grant,
                command: control::Command::HoldAndEnable,
                until: until.clone(),
            },
        );
        let adopted = reply.as_ref().is_ok_and(was_adopted);
        action
            .preparation
            .as_mut()
            .ok_or(Error::CorruptStore)?
            .receipt = Some(save_outcome(&mut outcomes.preparation, reply));
        self.record_device(action)?;
        Ok(adopted)
    }

    fn open_locomotion(
        &self,
        work: &store::Work,
        method: &TaskMethod,
        target: DeviceTarget<'_>,
        action: &mut DeviceAction,
        outcomes: &mut ReceiptOutcomes,
    ) -> Result<Option<LocomotionSession>> {
        let config = self.robot_control.as_ref().ok_or(Error::CorruptStore)?;
        let modes = vec![action.mode.clone()];
        let origin = action
            .locomotion_origin
            .clone()
            .ok_or(Error::CorruptStore)?;
        let claim_duration_ms = method
            .manual_authorization_ms
            .ok_or(Error::CorruptStore)?
            .get();
        let now = crate::now_ms();
        let opening_ms = work
            .deadline_ms
            .min(now.saturating_add(millis(self.limits.io_timeout.saturating_mul(2))));
        let until = self.device_deadline(opening_ms);
        let socket = (config.connect)(self.limits.io_timeout)?;
        let owner_socket = socket.try_clone()?;
        let claim = control::ExecutionBinding {
            run_binding: action.run_binding.clone(),
            execution: origin.execution_id.to_string(),
            step: action.step.to_string(),
            target_revision: origin.revision,
            modes: modes.iter().cloned().collect(),
            until: self.device_deadline(now.saturating_add(claim_duration_ms)),
        };
        let mut client = control::Client::bind_execution(socket, &claim)?;
        let resources = config.bindings[&method.steps[0].binding_id]
            .resources
            .clone();
        if let Some(Scalar::WalkTarget(speed)) = work.target.scalar {
            let selected = client.call(&control::Request::QueryMode {
                binding: action.run_binding.clone(),
                mode: action.mode.clone(),
            })?;
            let speed = body_velocity(speed);
            if !matches!(selected, control::Outcome::Mode { binding, mode, walk_control: Some(limits), .. }
            if binding == action.run_binding && mode == action.mode
                && (limits.forward_m_per_s[0]..=limits.forward_m_per_s[1]).contains(&speed.forward_m_per_s)
                && (limits.lateral_m_per_s[0]..=limits.lateral_m_per_s[1]).contains(&speed.lateral_m_per_s)
                && (limits.yaw_rad_per_s[0]..=limits.yaw_rad_per_s[1]).contains(&speed.yaw_rad_per_s))
            {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "the requested velocity is outside the installed Walk mode",
                )
                .into());
            }
        }
        action.acquisition = Some(pending());
        if !self.stage_device(action, target)? {
            return Ok(None);
        }
        let reply = client.call(&control::Request::AcquireManualLocomotion {
            number: action.operation,
            binding: action.run_binding.clone(),
            modes,
            resources: resources.clone(),
            until: until.clone(),
        });
        let active = match &reply {
            Ok(control::Outcome::ManualLocomotionGranted {
                grant,
                device_generation,
                binding,
                mode,
                resources: granted_resources,
            }) if binding == &action.run_binding
                && mode == &action.mode
                && granted_resources == &resources =>
            {
                Some((*grant, *device_generation))
            }
            _ => None,
        };
        action.acquisition = Some(save_outcome(&mut outcomes.acquisition, reply));
        {
            let mut guard = self.store.lock().map_err(|_| Error::Poisoned)?;
            if !store::record_device(&guard.connection, action, None)? {
                return Err(Error::CorruptStore);
            }
            if active.is_some() {
                if guard.live_locomotion.is_some() {
                    return Err(Error::CorruptStore);
                }
                guard.live_locomotion = Some(store::LocomotionOwner {
                    execution_id: action.execution_id,
                    settling: false,
                });
            }
        }
        if active.is_none() && outcomes.needs_lookup(action) {
            drop(client);
            drop(owner_socket);
            self.settle_after_release(action, outcomes, work.deadline_ms, true)?;
            return Ok(None);
        }
        Ok(active.map(|(grant, generation)| LocomotionSession {
            origin,
            grant,
            generation,
            until,
            socket: owner_socket,
            disconnected: false,
            task_id: work.receipt.task_id,
            principal: work.owner.clone(),
            claim_duration_ms,
            claim,
        }))
    }

    pub(crate) fn cancel_locomotion(
        &self,
        readback: DeviceReadback,
        deadline_ms: u64,
        worker: usize,
        continuation: &mut Option<DeviceReadback>,
    ) -> Result<Outcome> {
        use crate::admission::failure;
        if readback
            .action
            .cancel_release
            .as_ref()
            .is_some_and(|release| {
                !unconfirmed(cached_outcome(
                    &readback.outcomes.cancel,
                    release.receipt.as_ref(),
                ))
            })
        {
            return Ok(Outcome::Device(readback.action));
        }
        let owner = store::DeviceLookupOwner::Query(worker);
        let result = self.with_device_lookup(deadline_ms, owner, None, |socket, cutoff| {
            Some((|| {
                let (mut current, staged_here) = {
                    let mut guard = self.store.lock().map_err(|_| Error::Poisoned)?;
                    let settling = guard
                        .live_locomotion
                        .as_ref()
                        .is_some_and(|owner| owner.execution_id == readback.action.execution_id);
                    let tx = guard.transaction()?;
                    let (mut action, writable) =
                        store::device_readback(&tx, readback.action.execution_id)?;
                    if !cancel_needs_control(&action) {
                        return Ok(Outcome::Device(action));
                    }
                    let outcomes = ReceiptOutcomes::default();
                    if !writable || settling {
                        return Ok(failure(
                            FailureCode::PendingReconciliation,
                            "the original manual grant is still settling",
                        ));
                    }
                    if !store::admissions_open(&tx)? || crate::now_ms() >= cutoff {
                        return Ok(failure(
                            FailureCode::Unavailable,
                            "explicit cancellation admission closed",
                        ));
                    }
                    if manual_generation(&action, &outcomes).is_none() {
                        return Ok(failure(
                            FailureCode::PendingReconciliation,
                            "the original manual grant is unconfirmed",
                        ));
                    }
                    let staged_here = action.cancel_release.is_none();
                    if staged_here {
                        // The original Release and handback recovery own the two prior numbers.
                        action.cancel_release = Some(DeviceSubmission {
                            operation: action
                                .operation
                                .checked_add(2)
                                .ok_or(Error::CorruptStore)?,
                            receipt: Some(pending()),
                        });
                        if !store::record_device(&tx, &action, None)? {
                            return Err(Error::CorruptStore);
                        }
                    }
                    tx.commit()?;
                    (DeviceReadback::new(action), staged_here)
                };
                let target = manual_generation(&current.action, &current.outcomes);
                let (grant, _) = target.ok_or(Error::CorruptStore)?;
                let mut client = match Self::bind_device(
                    socket,
                    &current.action,
                    self.device_deadline(cutoff),
                ) {
                    Ok(client) => client,
                    Err(_) => {
                        return Ok(failure(
                            FailureCode::Unavailable,
                            "the original Control execution could not be bound",
                        ));
                    }
                };
                let receipt = current
                    .action
                    .cancel_release
                    .as_mut()
                    .ok_or(Error::CorruptStore)?;
                if unconfirmed(cached_outcome(
                    &current.outcomes.cancel,
                    receipt.receipt.as_ref(),
                )) && crate::now_ms() < cutoff
                    && let Ok(reply) = client.call(&control::Request::Release {
                        number: receipt.operation,
                        target: control::ReleaseTarget::CancelLocomotion(grant),
                    })
                    && manual_cancel_outcome(target, &reply)
                {
                    let failed = matches!(
                        reply,
                        control::Outcome::Closed {
                            handed_back: false,
                            ..
                        }
                    );
                    receipt.receipt = Some(save_outcome(&mut current.outcomes.cancel, Ok(reply)));
                    let action = self.commit_readback(current)?;
                    if staged_here
                        && failed
                        && action.handback_recovery_status() == HandbackRecoveryStatus::Ready
                    {
                        *continuation = Some(DeviceReadback::new(action.clone()));
                    }
                    return Ok(Outcome::Device(action));
                }
                Ok(Outcome::Device(current.action))
            })())
        })?;
        match result {
            Some((result, _)) => result,
            None => Ok(failure(
                FailureCode::Unavailable,
                "the Control session is unavailable",
            )),
        }
    }

    pub(crate) fn close_locomotion(&self, session: LocomotionSession) -> Result<()> {
        let mut outcomes = ReceiptOutcomes::default();
        let mut action = {
            let mut guard = self.store.lock().map_err(|_| Error::Poisoned)?;
            let owner = guard
                .live_locomotion
                .as_mut()
                .filter(|owner| owner.execution_id == session.origin.execution_id)
                .ok_or(Error::CorruptStore)?;
            owner.settling = true;
            let tx = guard.transaction()?;
            let (mut original, _) = store::device_readback(&tx, session.origin.execution_id)?;
            if original.locomotion_origin.as_ref() != Some(&session.origin)
                || original.release.is_some()
            {
                return Err(Error::CorruptStore);
            }
            if !session.disconnected {
                original.release = Some(pending());
                if !store::record_device(&tx, &original, None)? {
                    return Err(Error::CorruptStore);
                }
            }
            tx.commit()?;
            original
        };
        let LocomotionSession {
            origin,
            grant,
            generation,
            socket,
            disconnected,
            ..
        } = session;
        let same_handback = |outcome: &control::Outcome| {
            matches!(
                outcome, control::Outcome::Closed { grant: closed, device_generation: Some(closed_generation), handed_back: true, .. }
                if *closed == grant && *closed_generation == generation
            )
        };
        if !disconnected {
            let request = control::Request::Release {
                number: action.operation,
                target: control::ReleaseTarget::Grant(grant),
            };
            let mut stream = DeadlineStream::new(socket, self.limits.io_timeout);
            let release = control::RequestFrame::encode(&request)
                .and_then(|frame| frame.write_to(&mut stream))
                .and_then(|()| control::read_outcome(&mut stream));
            let confirmed_at_ms = release
                .as_ref()
                .is_ok_and(same_handback)
                .then(crate::now_ms);
            action.release = Some(save_outcome(&mut outcomes.release, release));
            self.record_device_with_handback_time(&action, confirmed_at_ms)?;
        };
        let deadline_ms = crate::now_ms().saturating_add(millis(self.limits.io_timeout));
        self.settle_after_release(&mut action, &mut outcomes, deadline_ms, true)?;
        let mut guard = self.store.lock().map_err(|_| Error::Poisoned)?;
        if guard
            .live_locomotion
            .take()
            .is_none_or(|owner| owner.execution_id != origin.execution_id)
        {
            return Err(Error::CorruptStore);
        }
        self.changed.notify_all();
        Ok(())
    }
}

pub(crate) fn cancel_needs_control(action: &DeviceAction) -> bool {
    action.operation != 0
        && !matches!(
            cached_outcome(&CachedOutcome::new(), action.acquisition.as_ref()),
            Some(control::Outcome::Denied(_))
        )
}

pub(super) fn manual_generation(
    action: &DeviceAction,
    outcomes: &ReceiptOutcomes,
) -> Option<(u64, u64)> {
    match cached_outcome(&outcomes.acquisition, action.acquisition.as_ref())? {
        control::Outcome::ManualLocomotionGranted {
            grant,
            device_generation,
            ..
        }
        | control::Outcome::Closed {
            grant,
            device_generation: Some(device_generation),
            ..
        } => Some((*grant, *device_generation)),
        _ => None,
    }
}

pub(super) fn manual_cancel_outcome(
    target: Option<(u64, u64)>,
    outcome: &control::Outcome,
) -> bool {
    matches!(outcome, control::Outcome::Denied(_))
        || matches!(outcome, control::Outcome::Closed { grant, device_generation: Some(generation), .. }
            if target == Some((*grant, *generation)))
}

fn body_velocity(value: WalkTarget) -> control::BodyVelocity {
    control::BodyVelocity {
        forward_m_per_s: f64::from(value.forward_mm_per_s) / 1_000.0,
        lateral_m_per_s: f64::from(value.lateral_mm_per_s) / 1_000.0,
        yaw_rad_per_s: f64::from(value.yaw_mrad_per_s) / 1_000.0,
    }
}

fn millis(duration: Duration) -> u64 {
    duration.as_millis().try_into().unwrap_or(u64::MAX)
}
