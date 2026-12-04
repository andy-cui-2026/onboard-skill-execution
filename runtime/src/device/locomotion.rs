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
    pending, project_cancel_dispatch, save_outcome, store, unconfirmed, was_adopted,
};
use crate::local_io::DeadlineStream;
use crate::store::LocomotionSettlement;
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
        self.call_after_send(io_timeout, request, || Ok(()))
    }

    fn call_after_send(
        &mut self,
        io_timeout: Duration,
        request: &control::Request,
        after_send: impl FnOnce() -> io::Result<()>,
    ) -> io::Result<control::Outcome> {
        let result = self.socket.try_clone().and_then(|socket| {
            let mut stream = DeadlineStream::new(socket, io_timeout);
            control::RequestFrame::encode(request)?.write_to(&mut stream)?;
            after_send()?;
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
                    settlement: None,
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
        if let Some(outcome) =
            self.wait_for_owner_cancel(readback.action.execution_id, deadline_ms)?
        {
            return Ok(outcome);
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
                    let outcomes = ReceiptOutcomes::default();
                    if !cancel_needs_control(&action) || recorded_cancel(&action, &outcomes) {
                        return Ok(Outcome::Device(action));
                    }
                    if !writable || settling {
                        return Ok(cancel_still_settling());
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
                    reserve_manual_cancel(&mut action)?;
                    let cancel = action.cancel_release.as_mut().ok_or(Error::CorruptStore)?;
                    let staged_here = cancel.receipt.is_none();
                    if staged_here {
                        cancel.receipt = Some(pending());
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
                Ok(cancel_still_settling())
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

    fn wait_for_owner_cancel(&self, execution: u64, deadline_ms: u64) -> Result<Option<Outcome>> {
        let mut guard = self.store.lock().map_err(|_| Error::Poisoned)?;
        loop {
            let (mut action, _) = store::device_readback(&guard.connection, execution)?;
            let outcomes = ReceiptOutcomes::default();
            if !cancel_needs_control(&action) || recorded_cancel(&action, &outcomes) {
                return Ok(Some(Outcome::Device(action)));
            }
            let Some(owner) = guard
                .live_locomotion
                .as_ref()
                .filter(|owner| owner.execution_id == execution)
            else {
                return Ok(None);
            };
            let remaining = deadline_ms.saturating_sub(crate::now_ms());
            if remaining == 0
                || self.stopping.load(std::sync::atomic::Ordering::Acquire)
                || !store::admissions_open(&guard.connection)?
                || action.cancel_release.is_none()
                || manual_generation(&action, &outcomes).is_none()
            {
                return Ok(Some(cancel_still_settling()));
            }
            match owner.settlement {
                Some(LocomotionSettlement::ExplicitCancel { dispatched: true }) => {
                    project_cancel_dispatch(&mut action, true);
                    return Ok(Some(Outcome::Device(action)));
                }
                Some(LocomotionSettlement::Protection) => return Ok(Some(cancel_still_settling())),
                Some(LocomotionSettlement::ExplicitCancel { dispatched: false }) | None => {}
            }
            guard = self
                .changed
                .wait_timeout(guard, Duration::from_millis(remaining))
                .map_err(|_| Error::Poisoned)?
                .0;
        }
    }

    pub(crate) fn close_locomotion(&self, mut session: LocomotionSession) -> Result<()> {
        let mut outcomes = ReceiptOutcomes::default();
        let (mut action, explicit) = {
            let mut guard = self.store.lock().map_err(|_| Error::Poisoned)?;
            let tx = guard.transaction()?;
            let (mut original, _) = store::device_readback(&tx, session.origin.execution_id)?;
            if original.locomotion_origin.as_ref() != Some(&session.origin)
                || original.release.is_some()
            {
                return Err(Error::CorruptStore);
            }
            let explicit = if self.bounded_simulation
                && !self.stopping.load(std::sync::atomic::Ordering::Acquire)
                && !session.disconnected
                && store::admissions_open(&tx)?
                && control::monotonic_ns() < session.claim.until.ns
                && matches!(
                    cached_outcome(&outcomes.acquisition, original.acquisition.as_ref()),
                    Some(control::Outcome::ManualLocomotionGranted { grant, device_generation, .. })
                        if (*grant, *device_generation) == (session.grant, session.generation)
                ) {
                original
                    .cancel_release
                    .as_mut()
                    .filter(|cancel| cancel.receipt.is_none())
                    .map(|cancel| {
                        cancel.receipt = Some(pending());
                        cancel.operation
                    })
            } else {
                None
            };
            if !session.disconnected && explicit.is_none() {
                original.release = Some(pending());
            }
            if !session.disconnected && !store::record_device(&tx, &original, None)? {
                return Err(Error::CorruptStore);
            }
            tx.commit()?;
            let owner = guard
                .live_locomotion
                .as_mut()
                .filter(|owner| owner.execution_id == session.origin.execution_id)
                .ok_or(Error::CorruptStore)?;
            owner.settlement = Some(if explicit.is_some() {
                LocomotionSettlement::ExplicitCancel { dispatched: false }
            } else {
                LocomotionSettlement::Protection
            });
            self.changed.notify_all();
            (original, explicit)
        };
        let (grant, generation) = (session.grant, session.generation);
        let same_handback = |outcome: &control::Outcome| {
            matches!(
                outcome, control::Outcome::Closed { grant: closed, device_generation: Some(closed_generation), handed_back: true, .. }
                if *closed == grant && *closed_generation == generation
            )
        };
        if let Some(number) = explicit {
            let remaining = session
                .claim
                .until
                .ns
                .saturating_sub(control::monotonic_ns());
            let result = session.call_after_send(
                self.limits.io_timeout.min(Duration::from_nanos(remaining)),
                &control::Request::Release {
                    number,
                    target: control::ReleaseTarget::CancelLocomotion(grant),
                },
                || {
                    let mut guard = self
                        .store
                        .lock()
                        .map_err(|_| io::Error::other(Error::Poisoned))?;
                    let owner = guard
                        .live_locomotion
                        .as_mut()
                        .filter(|owner| owner.execution_id == action.execution_id)
                        .ok_or_else(|| io::Error::other(Error::CorruptStore))?;
                    owner.settlement =
                        Some(LocomotionSettlement::ExplicitCancel { dispatched: true });
                    self.changed.notify_all();
                    Ok(())
                },
            );
            let accepted = result
                .as_ref()
                .is_ok_and(|reply| *reply == control::Outcome::Pending || same_handback(reply));
            let confirmed_at_ms = result.as_ref().is_ok_and(same_handback).then(crate::now_ms);
            if let Ok(reply) = result
                && manual_cancel_outcome(Some((grant, generation)), &reply)
            {
                let cancel = action.cancel_release.as_mut().ok_or(Error::CorruptStore)?;
                cancel.receipt = Some(save_outcome(&mut outcomes.cancel, Ok(reply)));
            }
            if !accepted && !session.disconnected {
                action.release = Some(pending());
            }
            {
                let mut guard = self.store.lock().map_err(|_| Error::Poisoned)?;
                let owner = guard
                    .live_locomotion
                    .as_mut()
                    .filter(|owner| owner.execution_id == session.origin.execution_id)
                    .ok_or(Error::CorruptStore)?;
                if !accepted {
                    owner.settlement = Some(LocomotionSettlement::Protection);
                }
                if !store::record_device(&guard.connection, &action, None)? {
                    return Err(Error::CorruptStore);
                }
                if let Some(received_at_ms) = confirmed_at_ms {
                    guard.record_drain_handback_time(received_at_ms);
                }
                self.changed.notify_all();
            }
        }
        if action.release.is_some() && !session.disconnected {
            let release = session.call(
                self.limits.io_timeout,
                &control::Request::Release {
                    number: action.operation,
                    target: control::ReleaseTarget::Grant(grant),
                },
            );
            let confirmed_at_ms = release
                .as_ref()
                .is_ok_and(same_handback)
                .then(crate::now_ms);
            action.release = Some(save_outcome(&mut outcomes.release, release));
            self.record_device_with_handback_time(&action, confirmed_at_ms)?;
        }
        let origin = session.origin;
        drop(session.socket);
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

fn recorded_cancel(action: &DeviceAction, outcomes: &ReceiptOutcomes) -> bool {
    action.cancel_release.as_ref().is_some_and(|cancel| {
        cached_outcome(&outcomes.cancel, cancel.receipt.as_ref())
            .is_some_and(|reply| manual_cancel_outcome(manual_generation(action, outcomes), reply))
    })
}

fn cancel_still_settling() -> Outcome {
    crate::admission::failure(
        FailureCode::PendingReconciliation,
        "the original manual grant is still settling",
    )
}

pub(crate) fn cancel_needs_control(action: &DeviceAction) -> bool {
    action.operation != 0
        && !matches!(
            cached_outcome(&CachedOutcome::new(), action.acquisition.as_ref()),
            Some(control::Outcome::Denied(_))
        )
}

pub(crate) fn reserve_manual_cancel(action: &mut DeviceAction) -> Result<bool> {
    if !cancel_needs_control(action) || action.cancel_release.is_some() {
        return Ok(false);
    }
    // The original Release and handback recovery own the two prior numbers.
    action.cancel_release = Some(DeviceSubmission {
        operation: action.operation.checked_add(2).ok_or(Error::CorruptStore)?,
        receipt: None,
    });
    Ok(true)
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
        || (target.is_some() && *outcome == control::Outcome::Pending)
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
