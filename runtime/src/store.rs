// SPDX-FileCopyrightText: 2026 mimicverse.ai
// SPDX-License-Identifier: GPL-3.0-only

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fs::File;
use std::net::Shutdown;
use std::num::{NonZeroU64, NonZeroUsize};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::Instant;

use onboard_skill_execution_sdk::execution::{
    Cancellation, ChoiceEvent, DeviceAction, ExecutionReceipt, ExecutionRecord, ExecutionReport,
    ExecutionState, ReportQuery,
};
use onboard_skill_execution_sdk::identity::{AdmissionWindow, RequestId};
use onboard_skill_execution_sdk::skill::{Observation, Value};
use onboard_skill_execution_sdk::task::{SubmitTask, TaskReceipt, TaskRecord, TaskState};
use onboard_skill_execution_sdk::wire::{Outcome, Reply};
use prost::Message;
use rusqlite::{
    Connection, OpenFlags, OptionalExtension, ToSql, Transaction, TransactionBehavior, params,
    params_from_iter,
};

use crate::{Error, Result, store_schema};

const UNSETTLED_EXECUTIONS: [i32; 6] = [
    ExecutionState::Admitted as i32,
    ExecutionState::AwaitingEvidence as i32,
    ExecutionState::Running as i32,
    ExecutionState::Cancelling as i32,
    ExecutionState::TimingOut as i32,
    ExecutionState::AwaitingChoice as i32,
];

#[derive(Clone, Copy)]
pub(crate) enum DeviceLookupOwner {
    Settlement,
    Query(usize),
}

impl DeviceLookupOwner {
    fn index(self) -> usize {
        match self {
            Self::Settlement => 0,
            Self::Query(worker) => worker + 1,
        }
    }
}

pub(crate) struct Store {
    pub(crate) connection: Connection,
    pub(crate) generation: u64,
    _owner: File,
    pub(crate) active_decision: Option<(DecisionScope, UnixStream)>,
    active_device_lookups: Vec<Option<DeviceLookup>>,
    settlement_cutoff_ms: Option<u64>,
    late_drain_handback: bool,
    pub(crate) live_locomotion: Option<LocomotionOwner>,
    pub(crate) request_expiry_revisit: Option<u64>,
}

/// The device worker's live connection and exclusive settlement boundary.
pub(crate) struct LocomotionOwner {
    pub(crate) execution_id: u64,
    pub(crate) settlement: Option<LocomotionSettlement>,
}

impl LocomotionOwner {
    pub(crate) fn cancel_dispatched(&self) -> bool {
        self.settlement == Some(LocomotionSettlement::ExplicitCancel { dispatched: true })
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum LocomotionSettlement {
    Protection,
    ExplicitCancel { dispatched: bool },
}

pub(crate) struct DeviceLookup {
    pub(crate) deadline_ms: u64,
    pub(crate) until_cancelled: Option<u64>,
    pub(crate) socket: UnixStream,
}

pub(crate) fn device_lookup_slots(query_concurrency: usize) -> Result<NonZeroUsize> {
    // Slot zero is reserved for execution settlement.
    NonZeroUsize::MIN
        .checked_add(query_concurrency)
        .filter(|count| std::alloc::Layout::array::<Option<DeviceLookup>>(count.get()).is_ok())
        .ok_or_else(|| Error::config("device readback concurrency is out of range"))
}

#[derive(Clone, Copy)]
pub(crate) struct DecisionScope {
    pub(crate) task_id: u64,
    pub(crate) task_revision: u64,
    pub(crate) execution_id: u64,
    pub(crate) execution_revision: u64,
    pub(crate) choice_id: u64,
}

pub(crate) struct Task {
    pub(crate) receipt: TaskReceipt,
    pub(crate) submitted: SubmitTask,
    pub(crate) deadline: Option<NonZeroU64>,
    pub(crate) state: TaskState,
    pub(crate) next_step: u32,
    pub(crate) current_execution: Option<u64>,
    reason: String,
}

pub(crate) struct Work {
    pub(crate) receipt: ExecutionReceipt,
    pub(crate) target: Value,
    pub(crate) revision: u64,
    pub(crate) deadline_ms: u64,
    pub(crate) answered_event_id: Option<u64>,
    pub(crate) owner: String,
    pub(crate) driver: String,
}

pub(crate) struct Prior {
    pub(crate) digest: Option<Vec<u8>>,
    pub(crate) outcome: Outcome,
}

impl Store {
    pub(crate) fn open(
        path: &Path,
        clock_epoch: &str,
        previous_boot_capacity: u64,
        lookup_count: NonZeroUsize,
        admission: AdmissionState,
    ) -> Result<Self> {
        let mut active_device_lookups = Vec::new();
        active_device_lookups
            .try_reserve_exact(lookup_count.get())
            .map_err(|_| Error::config("device readback concurrency is out of range"))?;
        active_device_lookups.resize_with(lookup_count.get(), || None);
        let owner = store_schema::lock_owner(path)?;
        let initialize = store_schema::needs_initialization(path, &owner)?;
        let mut connection = Connection::open(path)?;
        connection.busy_timeout(std::time::Duration::ZERO)?;
        connection.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = FULL;
             PRAGMA foreign_keys = ON;",
        )?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if initialize {
            store_schema::create(&tx)?;
        }
        tx.execute_batch(
            "CREATE TEMP VIEW current_task_choices AS
             SELECT t.id AS task_id, t.revision AS task_revision, t.deadline AS task_deadline,
                    t.state AS task_state, t.driver, t.principal, c.execution_id,
                    c.id AS choice_id, c.deadline AS choice_deadline, c.event
             FROM tasks t JOIN choice_events c ON c.execution_id = t.current_execution
             WHERE c.closed = 0",
        )?;
        let generation = tx.query_row(
            "INSERT INTO host VALUES (1, 1, ?1)
             ON CONFLICT(singleton) DO UPDATE SET generation = generation + 1, open = excluded.open
             RETURNING generation",
            [admission as i64],
            |row| unsigned(row.get(0)?),
        )?;
        tx.execute(
            "UPDATE tasks SET state = ?1, reason = 'task host exited'
             WHERE state = ?2",
            params![TaskState::Interrupted as i32, TaskState::Active as i32],
        )?;
        tx.execute(
            "UPDATE executions SET state = ?1, reason = 'skill execution host exited',
             synchronized_observation = NULL
             WHERE state IN (?2, ?3, ?4, ?5, ?6, ?7)",
            params_from_iter(
                [ExecutionState::Interrupted as i32]
                    .into_iter()
                    .chain(UNSETTLED_EXECUTIONS),
            ),
        )?;
        close_open_choices(&tx)?;
        prune_previous_boot_requests(&tx, clock_epoch, previous_boot_capacity)?;
        tx.commit()?;
        Ok(Self {
            connection,
            generation,
            _owner: owner,
            active_decision: None,
            active_device_lookups,
            settlement_cutoff_ms: None,
            late_drain_handback: false,
            live_locomotion: None,
            request_expiry_revisit: None,
        })
    }

    pub(crate) fn transaction(&mut self) -> Result<Transaction<'_>> {
        Ok(self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?)
    }

    pub(crate) fn revisit_request_expiration(&mut self, query_until: u64, now: u64) -> bool {
        if query_until > now
            || self
                .request_expiry_revisit
                .is_some_and(|next| next <= query_until)
        {
            return false;
        }
        self.request_expiry_revisit = Some(query_until);
        true
    }

    pub(crate) fn decision_is_current(&self, scope: DecisionScope, now: u64) -> Result<bool> {
        Ok(self
            .connection
            .prepare_cached(
                "SELECT EXISTS(
                 SELECT 1 FROM current_task_choices c JOIN executions e ON e.id = c.execution_id
                 WHERE c.task_id = ?1 AND c.task_revision = ?2 AND e.id = ?3 AND e.revision = ?4
                   AND c.choice_id = ?5 AND c.choice_deadline > ?6
                   AND c.task_deadline > ?6 AND c.task_state = ?7
             )",
            )?
            .query_row(
                params![
                    integer(scope.task_id)?,
                    integer(scope.task_revision)?,
                    integer(scope.execution_id)?,
                    integer(scope.execution_revision)?,
                    integer(scope.choice_id)?,
                    integer(now)?,
                    TaskState::Active as i32
                ],
                |row| row.get(0),
            )?)
    }

    pub(crate) fn revoke_stale_decision(&mut self, now: u64) -> Result<()> {
        if let Some((scope, _)) = self.active_decision.as_ref()
            && !self.decision_is_current(*scope, now)?
        {
            self.revoke_decision();
        }
        Ok(())
    }

    pub(crate) fn revoke_decision(&mut self) {
        if let Some((_, stream)) = self.active_decision.take() {
            let _ = stream.shutdown(Shutdown::Both);
        }
    }

    pub(crate) fn device_lookup(&mut self, owner: DeviceLookupOwner) -> &mut Option<DeviceLookup> {
        &mut self.active_device_lookups[owner.index()]
    }

    pub(crate) fn device_lookup_deadline(&self) -> Option<u64> {
        self.active_device_lookups
            .iter()
            .flatten()
            .map(|lookup| lookup.deadline_ms)
            .min()
    }

    pub(crate) fn limit_settlement(&mut self, cutoff_ms: u64) {
        self.settlement_cutoff_ms = Some(cutoff_ms);
        if let Some(lookup) = self.device_lookup(DeviceLookupOwner::Settlement) {
            lookup.deadline_ms = lookup.deadline_ms.min(cutoff_ms);
        }
    }

    pub(crate) fn lookup_cutoff(&self, owner: DeviceLookupOwner, deadline_ms: u64) -> u64 {
        match owner {
            DeviceLookupOwner::Settlement => self
                .settlement_cutoff_ms
                .map_or(deadline_ms, |cutoff| deadline_ms.min(cutoff)),
            DeviceLookupOwner::Query(_) => deadline_ms,
        }
    }

    pub(crate) fn record_drain_handback_time(&mut self, received_at_ms: u64) {
        if self
            .settlement_cutoff_ms
            .is_some_and(|cutoff| received_at_ms >= cutoff)
        {
            self.late_drain_handback = true;
        }
    }

    pub(crate) fn finish_managed_drain(
        &mut self,
        deadline: Instant,
        active_device: Option<u64>,
    ) -> Result<bool> {
        let tx = self.transaction()?;
        let drained = finish_drain(&tx)?;
        tx.commit()?;
        if !drained {
            return Ok(false);
        }
        let pending = active_device
            .map(|id| device_handback_pending(&self.connection, id))
            .transpose()?
            .unwrap_or(false);
        if Instant::now() >= deadline || self.late_drain_handback {
            return Err(Error::DrainTimedOut);
        }
        if pending {
            if self
                .live_locomotion
                .as_ref()
                .is_some_and(|owner| active_device == Some(owner.execution_id))
            {
                return Ok(false);
            }
            return Err(Error::DrainHandbackUnconfirmed);
        }
        Ok(true)
    }

    pub(crate) fn revoke_device_queries(&mut self) {
        for slot in &mut self.active_device_lookups[1..] {
            revoke_lookup(slot);
        }
    }

    pub(crate) fn revoke_device_lookups(&mut self) {
        for slot in &mut self.active_device_lookups {
            revoke_lookup(slot);
        }
    }

    pub(crate) fn revoke_stale_device_lookup(&mut self, now: u64) -> Result<()> {
        for slot in &mut self.active_device_lookups {
            if let Some(lookup) = slot
                && (now >= lookup.deadline_ms
                    || match lookup.until_cancelled {
                        Some(execution) => !callback_active(&self.connection, execution)?,
                        None => false,
                    })
            {
                revoke_lookup(slot);
            }
        }
        Ok(())
    }
}

fn revoke_lookup(slot: &mut Option<DeviceLookup>) {
    if let Some(lookup) = slot.take() {
        let _ = lookup.socket.shutdown(Shutdown::Both);
    }
}

pub(crate) fn open_task_reader(path: &Path) -> Result<Connection> {
    let connection = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    connection.busy_timeout(std::time::Duration::ZERO)?;
    Ok(connection)
}

pub(crate) fn expire(tx: &Transaction<'_>, now: u64) -> Result<Option<u64>> {
    let oldest_task = {
        let mut update = tx.prepare_cached(
            "UPDATE tasks SET state = ?1, reason = 'all success conditions were not established before the deadline'
             WHERE state = ?2 AND deadline BETWEEN 1 AND ?3 RETURNING deadline",
        )?;
        let mut rows = update.query(params![
            TaskState::TimedOut as i32,
            TaskState::Active as i32,
            integer(now)?,
        ])?;
        let mut oldest: Option<u64> = None;
        while let Some(row) = rows.next()? {
            let deadline = unsigned(row.get(0)?)?;
            oldest = Some(oldest.map_or(deadline, |earliest| earliest.min(deadline)));
        }
        oldest
    };
    {
        let mut expired = tx.prepare_cached(
            "UPDATE executions SET state = ?1, reason = 'no report was established before the deadline',
             synchronized_observation = NULL
             WHERE state IN (?2, ?3) AND deadline <= ?4
             RETURNING task_id, id",
        )?;
        let mut rows = expired.query(params![
            ExecutionState::TimedOut as i32,
            ExecutionState::Admitted as i32,
            ExecutionState::AwaitingEvidence as i32,
            integer(now)?,
        ])?;
        while let Some(row) = rows.next()? {
            tx.prepare_cached(
                "UPDATE tasks SET state = ?1, reason = 'the manual Walk operation expired before dispatch'
                 WHERE id = ?2 AND current_execution = ?3 AND deadline = 0 AND state = ?4",
            )?.execute(params![
                TaskState::Interrupted as i32,
                row.get::<_, i64>(0)?,
                row.get::<_, i64>(1)?,
                TaskState::Active as i32,
            ])?;
        }
    }
    tx.prepare_cached(
        "UPDATE executions SET state = ?1, reason = 'execution deadline reached while a callback was in flight'
         WHERE state = ?2 AND deadline <= ?3",
    )?
    .execute(
        params![ExecutionState::TimingOut as i32, ExecutionState::Running as i32, integer(now)?],
    )?;
    tx.prepare_cached(
        "UPDATE executions SET state = ?1, reason = 'the choice event deadline reached'
         WHERE state = ?2 AND id IN (SELECT execution_id FROM choice_events WHERE closed = 0 AND deadline <= ?3)",
    )?
    .execute(
        params![ExecutionState::TimedOut as i32, ExecutionState::AwaitingChoice as i32, integer(now)?],
    )?;
    tx.prepare_cached("UPDATE choice_events SET closed = 1 WHERE closed = 0 AND deadline <= ?1")?
        .execute([integer(now)?])?;
    Ok(oldest_task)
}

pub(crate) fn next_deadline(connection: &Connection) -> Result<Option<u64>> {
    Ok(connection
        .prepare_cached(
            "SELECT MIN(deadline) FROM (
             SELECT MIN(deadline) AS deadline FROM tasks WHERE state = ?1 AND deadline > 0
             UNION ALL
             SELECT MIN(deadline) FROM executions WHERE state IN (?2, ?3, ?4)
             UNION ALL
             SELECT MIN(deadline) FROM choice_events WHERE closed = 0
         )",
        )?
        .query_row(
            params![
                TaskState::Active as i32,
                ExecutionState::Admitted as i32,
                ExecutionState::AwaitingEvidence as i32,
                ExecutionState::Running as i32,
            ],
            |row| row.get::<_, Option<i64>>(0)?.map(unsigned).transpose(),
        )?)
}

/// The ordered position of the timer's last inspected current-boot request.
/// A retained device obligation will be revisited when its device settles.
#[derive(Default)]
pub(crate) struct RequestExpiry {
    query_until: i64,
    id: Vec<u8>,
}

impl RequestExpiry {
    pub(crate) fn rewind_to(&mut self, query_until: u64) -> Result<()> {
        let query_until = integer(query_until)?;
        if query_until <= self.query_until {
            self.query_until = query_until;
            self.id.clear();
        }
        Ok(())
    }
}

pub(crate) fn next_request_expiration(
    connection: &Connection,
    clock_epoch: &str,
    after: &RequestExpiry,
) -> Result<Option<u64>> {
    Ok(connection
        .prepare_cached(
            "SELECT query_until FROM requests
         WHERE clock_epoch = ?1 AND (query_until, id) > (?2, ?3)
         ORDER BY query_until, id LIMIT 1",
        )?
        .query_row(params![clock_epoch, after.query_until, after.id], |row| {
            unsigned(row.get(0)?)
        })
        .optional()?)
}

pub(crate) fn prune_next_request(
    tx: &Transaction<'_>,
    clock_epoch: &str,
    after: &mut RequestExpiry,
    now: u64,
) -> Result<()> {
    let row = tx
        .prepare_cached(
            "SELECT id, outcome, query_until FROM requests
         WHERE clock_epoch = ?1 AND (query_until, id) > (?2, ?3) AND query_until <= ?4
         ORDER BY query_until, id LIMIT 1",
        )?
        .query_row(
            params![clock_epoch, after.query_until, after.id, integer(now)?],
            |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    row.get(2)?,
                ))
            },
        )
        .optional()?;
    if let Some((id, outcome, query_until)) = row {
        if !request_has_device_obligation(
            tx,
            &recorded_outcome(&outcome)?,
            true,
            &mut BTreeMap::new(),
        )? {
            tx.prepare_cached("DELETE FROM requests WHERE id = ?1")?
                .execute([id.as_slice()])?;
        }
        *after = RequestExpiry { id, query_until };
    }
    Ok(())
}

pub(crate) fn prior(connection: &Connection, id: &RequestId) -> Result<Option<Prior>> {
    let stored = connection
        .prepare_cached("SELECT digest, outcome FROM requests WHERE id = ?1")?
        .query_row([id.encode_to_vec()], |row| {
            Ok((row.get::<_, Option<Vec<u8>>>(0)?, row.get::<_, Vec<u8>>(1)?))
        })
        .optional()?;
    stored
        .map(|(digest, outcome)| {
            let outcome = recorded_outcome(&outcome)?;
            Ok(Prior { digest, outcome })
        })
        .transpose()
}

fn recorded_outcome(bytes: &[u8]) -> Result<Outcome> {
    Reply::decode(bytes)?.outcome.ok_or(Error::CorruptStore)
}

pub(crate) fn prune_previous_boot_requests(
    tx: &Transaction<'_>,
    clock_epoch: &str,
    capacity: u64,
) -> Result<()> {
    let count = tx.query_row(
        "SELECT COUNT(*) FROM requests WHERE clock_epoch <> ?1",
        [clock_epoch],
        |row| unsigned(row.get(0)?),
    )?;
    if count <= capacity {
        return Ok(());
    }

    let mut remaining = capacity;
    let mut device_revisions = BTreeMap::new();
    let mut remove = Vec::new();
    {
        // Generations order admissions durably. Timestamps break ties only
        // within one generation and therefore within one boot clock.
        let mut statement = tx.prepare(
            "SELECT id, outcome FROM requests WHERE clock_epoch <> ?1
             ORDER BY generation DESC, query_until DESC, id DESC",
        )?;
        let mut rows = statement.query([clock_epoch])?;
        while let Some(row) = rows.next()? {
            let encoded: Vec<u8> = row.get(1)?;
            if request_has_device_obligation(
                tx,
                &recorded_outcome(&encoded)?,
                false,
                &mut device_revisions,
            )? {
                continue;
            }
            if remaining == 0 {
                remove.push(row.get::<_, Vec<u8>>(0)?);
            } else {
                remaining -= 1;
            }
        }
    }
    delete_requests(tx, remove)
}

fn delete_requests(tx: &Transaction<'_>, remove: Vec<Vec<u8>>) -> Result<()> {
    let mut delete = tx.prepare_cached("DELETE FROM requests WHERE id = ?1")?;
    for id in remove {
        delete.execute([id])?;
    }
    Ok(())
}

pub(crate) fn request_has_device_obligation(
    connection: &Connection,
    outcome: &Outcome,
    current_boot: bool,
    examined: &mut BTreeMap<u64, Option<u64>>,
) -> Result<bool> {
    Ok(match outcome {
        Outcome::TaskReceipt(receipt) => {
            task_has_device_obligation(connection, examined, receipt.task_id, current_boot)?
        }
        Outcome::ExecutionReceipt(receipt) => {
            pending_device_revision(connection, examined, receipt.execution_id, current_boot)?
                .is_some()
        }
        Outcome::RevisionReceipt(receipt) => {
            pending_device_revision(connection, examined, receipt.execution_id, current_boot)?
                == Some(receipt.revision)
        }
        _ => false,
    })
}

fn task_has_device_obligation(
    connection: &Connection,
    examined: &mut BTreeMap<u64, Option<u64>>,
    task_id: u64,
    current_boot: bool,
) -> Result<bool> {
    let mut statement = connection.prepare_cached(
        "SELECT id, device FROM executions WHERE task_id = ?1 AND device IS NOT NULL",
    )?;
    let mut rows = statement.query([integer(task_id)?])?;
    while let Some(row) = rows.next()? {
        let execution_id = unsigned(row.get(0)?)?;
        let pending = match examined.entry(execution_id) {
            std::collections::btree_map::Entry::Occupied(entry) => *entry.get(),
            std::collections::btree_map::Entry::Vacant(entry) => {
                let device: Vec<u8> = row.get(1)?;
                *entry.insert(unresolved_device_revision(&device, current_boot)?)
            }
        };
        if pending.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

fn pending_device_revision(
    connection: &Connection,
    examined: &mut BTreeMap<u64, Option<u64>>,
    execution_id: u64,
    current_boot: bool,
) -> Result<Option<u64>> {
    if let Some(revision) = examined.get(&execution_id) {
        return Ok(*revision);
    }
    let device: Option<Vec<u8>> = connection
        .prepare_cached("SELECT device FROM executions WHERE id = ?1 AND device IS NOT NULL")?
        .query_row([integer(execution_id)?], |row| row.get(0))
        .optional()?;
    let revision = device
        .as_deref()
        .map(|device| unresolved_device_revision(device, current_boot))
        .transpose()?
        .flatten();
    examined.insert(execution_id, revision);
    Ok(revision)
}

fn unresolved_device_revision(bytes: &[u8], current_boot: bool) -> Result<Option<u64>> {
    let readback = crate::device::DeviceReadback::new(DeviceAction::decode(bytes)?);
    Ok(readback
        .has_request_obligation(current_boot)
        .then_some(readback.action.revision))
}

pub(crate) fn remember(
    tx: &Transaction<'_>,
    id: &RequestId,
    digest: Option<&[u8]>,
    outcome: &Outcome,
) -> Result<()> {
    let window = id.window.as_ref().ok_or(Error::CorruptStore)?;
    let reply = Reply {
        outcome: Some(outcome.clone()),
    };
    tx.execute(
        "INSERT INTO requests VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            id.encode_to_vec(),
            integer(window.generation)?,
            window.clock_epoch,
            integer(window.query_until_ms)?,
            digest,
            reply.encode_to_vec()
        ],
    )?;
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(i64)]
pub(crate) enum AdmissionState {
    Closed = 0,
    Open = 1,
    Prepared = 2,
}

pub(crate) fn admission_status(connection: &Connection) -> Result<(u64, AdmissionState)> {
    use AdmissionState::{Closed, Open, Prepared};
    let (generation, value): (u64, i64) = connection.query_row(
        "SELECT generation, open FROM host WHERE singleton = 1",
        [],
        |row| Ok((unsigned(row.get(0)?)?, row.get(1)?)),
    )?;
    let state = match value {
        value if value == Closed as i64 => Closed,
        value if value == Open as i64 => Open,
        value if value == Prepared as i64 => Prepared,
        _ => return Err(Error::CorruptStore),
    };
    Ok((generation, state))
}

pub(crate) fn admission_state(connection: &Connection) -> Result<AdmissionState> {
    admission_status(connection).map(|(_, state)| state)
}

pub(crate) fn admissions_open(connection: &Connection) -> Result<bool> {
    Ok(admission_state(connection)? == AdmissionState::Open)
}

pub(crate) fn activate_admissions(tx: &Transaction<'_>) -> Result<bool> {
    Ok(tx.execute(
        "UPDATE host SET open = ?1 WHERE singleton = 1 AND open = ?2",
        [AdmissionState::Open as i64, AdmissionState::Prepared as i64],
    )? != 0)
}

pub(crate) fn close_admissions(tx: &Transaction<'_>) -> Result<()> {
    tx.execute(
        "UPDATE host SET open = ?1 WHERE singleton = 1",
        [AdmissionState::Closed as i64],
    )?;
    interrupt_waiting_choices(tx)
}

pub(crate) fn begin_managed_drain(
    tx: &Transaction<'_>,
    device_entries: Option<&str>,
) -> Result<Option<u64>> {
    close_admissions(tx)?;
    let Some(entries) = device_entries else {
        return Ok(None);
    };
    let executions = tx
        .prepare_cached(
            "SELECT id, state FROM executions
             WHERE state IN (?1, ?2, ?3, ?4, ?5, ?6)
             AND entry_id IN (SELECT value FROM json_each(?7))",
        )?
        .query_map(
            params_from_iter(
                UNSETTLED_EXECUTIONS
                    .iter()
                    .map(|state| state as &dyn ToSql)
                    .chain(std::iter::once(&entries as &dyn ToSql)),
            ),
            |row| Ok((unsigned(row.get(0)?)?, row.get::<_, i32>(1)?)),
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    // The device worker runs and settles one execution at a time.
    let mut active = None;
    for (id, state) in executions {
        let state = ExecutionState::try_from(state).map_err(|_| Error::CorruptStore)?;
        cancel_execution(
            tx,
            id,
            state,
            "managed shutdown cancelled the device execution",
        )?;
        tx.execute(
            "UPDATE tasks SET state = ?1, reason = 'managed shutdown cancelled the device execution'
             WHERE current_execution = ?2 AND state = ?3",
            params![TaskState::Interrupted as i32, integer(id)?, TaskState::Active as i32],
        )?;
        if matches!(
            state,
            ExecutionState::Running | ExecutionState::Cancelling | ExecutionState::TimingOut
        ) && active.replace(id).is_some()
        {
            return Err(Error::CorruptStore);
        }
    }
    Ok(active)
}

fn device_handback_pending(connection: &Connection, id: u64) -> Result<bool> {
    let bytes: Option<Vec<u8>> = connection.query_row(
        "SELECT device FROM executions WHERE id = ?1",
        [integer(id)?],
        |row| row.get(0),
    )?;
    bytes.map_or(Ok(false), |bytes| {
        Ok(crate::device::needs_device_handback(&DeviceAction::decode(
            bytes.as_slice(),
        )?))
    })
}

fn interrupt_waiting_choices(tx: &Transaction<'_>) -> Result<()> {
    tx.prepare_cached(
        "UPDATE executions SET state = ?1, reason = 'admission closed before a choice was answered'
         WHERE state = ?2",
    )?
    .execute(params![
        ExecutionState::Interrupted as i32,
        ExecutionState::AwaitingChoice as i32,
    ])?;
    close_open_choices(tx)
}

fn close_open_choices(tx: &Transaction<'_>) -> Result<()> {
    tx.prepare_cached("UPDATE choice_events SET closed = 1 WHERE closed = 0")?
        .execute([])?;
    Ok(())
}

fn finish_drain(tx: &Transaction<'_>) -> Result<bool> {
    let pending = tx
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM executions WHERE state IN (?1, ?2, ?3, ?4, ?5, ?6))",
        )?
        .query_row(params_from_iter(UNSETTLED_EXECUTIONS), |row| {
            row.get::<_, bool>(0)
        })?;
    if !pending {
        tx.execute(
            "UPDATE tasks SET state = ?1, reason = 'task host stopped admission before completion'
             WHERE state = ?2",
            params![TaskState::Interrupted as i32, TaskState::Active as i32],
        )?;
    }
    Ok(!pending)
}

pub(crate) fn open_cancellations(
    connection: &Connection,
    generation: u64,
    now: u64,
) -> Result<u64> {
    Ok(connection.query_row(
        "SELECT COUNT(*) FROM requests WHERE generation = ?1 AND digest IS NULL AND query_until > ?2",
        params![integer(generation)?, integer(now)?],
        |row| unsigned(row.get(0)?),
    )?)
}

pub(crate) fn attach_cancelled_content(
    tx: &Transaction<'_>,
    id: &RequestId,
    digest: &[u8],
) -> Result<()> {
    tx.execute(
        "UPDATE requests SET digest = ?1 WHERE id = ?2 AND digest IS NULL",
        params![digest, id.encode_to_vec()],
    )?;
    Ok(())
}

pub(crate) fn insert_task(
    tx: &Transaction<'_>,
    submitted: &SubmitTask,
    deadline: Option<NonZeroU64>,
    principal: &str,
    driver: &str,
) -> Result<u64> {
    Ok(tx.query_row(
        "INSERT INTO tasks (principal, deadline, task, driver, state) VALUES (?1, ?2, ?3, ?4, ?5) RETURNING id",
        params![
            principal,
            // Zero encodes a task that has no scheduled lifetime expiry.
            integer(deadline.map_or(0, NonZeroU64::get))?,
            submitted.encode_to_vec(),
            driver,
            TaskState::Active as i32
        ],
        |row| unsigned(row.get(0)?),
    )?)
}

pub(crate) fn task(connection: &Connection, id: u64, principal: &str) -> Result<Option<Task>> {
    let task = connection
        .prepare_cached(
            "SELECT task, state, reason, revision, next_step, driver, current_execution, deadline
             FROM tasks WHERE id = ?1 AND principal = ?2",
        )?
        .query_row(params![integer(id)?, principal], |row| {
            Ok((
                row.get::<_, Vec<u8>>(0)?,
                row.get::<_, i32>(1)?,
                row.get::<_, String>(2)?,
                unsigned(row.get(3)?)?,
                row.get::<_, u32>(4)?,
                row.get::<_, String>(5)?,
                row.get::<_, Option<i64>>(6)?.map(unsigned).transpose()?,
                NonZeroU64::new(unsigned(row.get(7)?)?),
            ))
        })
        .optional()?;
    task.map(
        |(bytes, state, reason, revision, next_step, driver, current_execution, deadline)| {
            let submitted = SubmitTask::decode(bytes.as_slice())?;
            let receipt = task_receipt(id, revision, &submitted, &driver);
            let state = TaskState::try_from(state).map_err(|_| Error::CorruptStore)?;
            Ok(Task {
                submitted,
                receipt,
                deadline,
                state,
                reason,
                next_step,
                current_execution,
            })
        },
    )
    .transpose()
}

pub(crate) fn current_task_for_execution(
    tx: &Transaction<'_>,
    execution_id: u64,
    principal: &str,
) -> Result<Option<Task>> {
    let id = tx
        .prepare_cached(
            "SELECT t.id FROM executions e JOIN tasks t ON t.id = e.task_id
             WHERE e.id = ?1 AND t.current_execution = e.id AND t.principal = ?2",
        )?
        .query_row(params![integer(execution_id)?, principal], |row| {
            unsigned(row.get(0)?)
        })
        .optional()?;
    id.map(|id| task(tx, id, principal))
        .transpose()
        .map(Option::flatten)
}

pub(crate) fn task_receipt(
    id: u64,
    revision: u64,
    submit: &SubmitTask,
    driver: &str,
) -> TaskReceipt {
    TaskReceipt {
        task_id: id,
        revision,
        release: submit.release.clone(),
        contract_id: submit.contract_id.clone(),
        driver: driver.to_owned(),
        orchestration_mode: submit.orchestration_mode,
        guarantee: submit.guarantee,
        window: submit.request_id.as_ref().and_then(|id| id.window.clone()),
        method_version: submit.method_version.clone(),
        goal: submit.goal.clone(),
    }
}

pub(crate) fn bound_window(receipt: &TaskReceipt) -> Result<AdmissionWindow> {
    let mut window = receipt.window.clone().ok_or(Error::CorruptStore)?;
    window.task_id = receipt.task_id;
    Ok(window)
}

pub(crate) fn task_record(connection: &Connection, task: Task) -> Result<TaskRecord> {
    let mut statement =
        connection.prepare_cached("SELECT id FROM executions WHERE task_id = ?1 ORDER BY id")?;
    let executions = statement
        .query_map([integer(task.receipt.task_id)?], |row| {
            unsigned(row.get(0)?)
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let choices = if task.state == TaskState::Active {
        task_choices(connection, task.receipt.task_id)?
    } else {
        Vec::new()
    };
    Ok(TaskRecord {
        receipt: Some(task.receipt),
        state: task.state as i32,
        executions,
        reason: task.reason,
        next_step: (task.state == TaskState::Active).then_some(task.next_step),
        choices,
    })
}

pub(crate) fn active_task_count(tx: &Transaction<'_>) -> Result<u64> {
    Ok(tx.query_row(
        "SELECT COUNT(*) FROM tasks WHERE state = ?1",
        [TaskState::Active as i32],
        |row| unsigned(row.get(0)?),
    )?)
}

pub(crate) fn task_decision_note(tx: &Transaction<'_>, task: u64, note: &str) -> Result<()> {
    tx.execute(
        "UPDATE tasks SET reason = ?1 WHERE id = ?2 AND state = ?3",
        params![note, integer(task)?, TaskState::Active as i32],
    )?;
    Ok(())
}

pub(crate) fn executor_candidates(
    tx: &Transaction<'_>,
    executor: &str,
) -> Result<Vec<(u64, String)>> {
    let mut rows = tx.prepare_cached(
        "SELECT tasks.id, tasks.principal FROM tasks
         WHERE driver = ?1 AND state = ?2 AND current_execution IS NULL ORDER BY id",
    )?;
    Ok(rows
        .query_map(params![executor, TaskState::Active as i32], |row| {
            Ok((unsigned(row.get(0)?)?, row.get(1)?))
        })?
        .collect::<rusqlite::Result<_>>()?)
}

pub(crate) fn amend_task(tx: &Transaction<'_>, task: &Task, retired: Option<u64>) -> Result<()> {
    let id = integer(task.receipt.task_id)?;
    let reason = if task.state == TaskState::Interrupted {
        "withdrawn by the delegating principal"
    } else {
        ""
    };
    tx.execute(
        "UPDATE tasks SET task = ?1, revision = ?2, next_step = ?3, current_execution = ?4,
         state = ?5, reason = ?6 WHERE id = ?7",
        params![
            task.submitted.encode_to_vec(),
            integer(task.receipt.revision)?,
            task.next_step,
            task.current_execution.map(integer).transpose()?,
            task.state as i32,
            reason,
            id
        ],
    )?;
    if let Some(retired) = retired {
        let state: i32 = tx.query_row(
            "SELECT state FROM executions WHERE id = ?1 AND task_id = ?2",
            params![integer(retired)?, id],
            |row| row.get(0),
        )?;
        let state = ExecutionState::try_from(state).map_err(|_| Error::CorruptStore)?;
        cancel_execution(tx, retired, state, "task delegation changed")?;
    }
    Ok(())
}

pub(crate) fn in_use(tx: &Transaction<'_>, entry: &str, binding: &str) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM executions WHERE entry_id = ?1 AND binding = ?2 AND state IN (?3, ?4, ?5, ?6, ?7, ?8))",
        params_from_iter([&entry as &dyn ToSql, &binding].into_iter().chain(
            UNSETTLED_EXECUTIONS.iter().map(|state| state as &dyn ToSql),
        )),
        |row| row.get(0),
    )?)
}

pub(crate) fn insert_execution(
    tx: &Transaction<'_>,
    mut receipt: ExecutionReceipt,
    target: &Value,
) -> Result<ExecutionReceipt> {
    let binding = receipt.binding.as_ref().ok_or(Error::CorruptStore)?;
    receipt.execution_id = tx.query_row(
        "INSERT INTO executions (task_id, task_revision, step, entry_id, binding, deadline, receipt, target, state)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, X'', ?7, ?8) RETURNING id",
        params![
            integer(receipt.task_id)?,
            integer(receipt.task_revision)?,
            receipt.step,
            receipt.entry_id,
            binding.id,
            integer(receipt.deadline_ms)?,
            target.encode_to_vec(),
            ExecutionState::Admitted as i32
        ],
        |row| unsigned(row.get(0)?),
    )?;
    tx.execute(
        "UPDATE executions SET receipt = ?1 WHERE id = ?2",
        params![receipt.encode_to_vec(), integer(receipt.execution_id)?],
    )?;
    let attached = tx.execute(
        "UPDATE tasks SET current_execution = ?1 WHERE id = ?2 AND current_execution IS NULL",
        params![integer(receipt.execution_id)?, integer(receipt.task_id)?],
    )?;
    if attached != 1 {
        return Err(Error::CorruptStore);
    }
    Ok(receipt)
}

pub(crate) fn execution(
    connection: &Connection,
    id: u64,
    principal: &str,
) -> Result<Option<ExecutionRecord>> {
    let record = connection
        .prepare_cached(
            "SELECT e.receipt, e.state, r.report, e.reason, e.revision, e.effective_revision, e.deadline, e.device
             FROM executions e JOIN tasks t ON t.id = e.task_id
             LEFT JOIN execution_reports r ON r.execution_id = e.id AND r.revision = e.revision
             WHERE e.id = ?1 AND t.principal = ?2",
        )?
        .query_row(
            params![integer(id)?, principal],
            |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    row.get::<_, i32>(1)?,
                    row.get::<_, Option<Vec<u8>>>(2)?,
                    row.get::<_, String>(3)?,
                    unsigned(row.get(4)?)?,
                    row.get::<_, Option<i64>>(5)?.map(unsigned).transpose()?,
                    unsigned(row.get(6)?)?,
                    row.get::<_, Option<Vec<u8>>>(7)?,
                ))
            },
        )
        .optional()?;
    record
        .map(
            |(
                receipt,
                state,
                report,
                reason,
                revision,
                effective_revision,
                deadline_ms,
                device,
            )| {
                let receipt = ExecutionReceipt::decode(receipt.as_slice())?;
                let report = report
                    .map(|value| ExecutionReport::decode(value.as_slice()))
                    .transpose()?;
                Ok(ExecutionRecord {
                    receipt: Some(receipt),
                    state,
                    report,
                    reason,
                    revision,
                    effective_revision,
                    deadline_ms,
                    choice: if state == ExecutionState::AwaitingChoice as i32 {
                        Some(active_choice(connection, id, revision)?.ok_or(Error::CorruptStore)?)
                    } else {
                        None
                    },
                    window: None,
                    device: device.as_deref().map(DeviceAction::decode).transpose()?,
                })
            },
        )
        .transpose()
}

pub(crate) fn revision_report(
    connection: &Connection,
    id: u64,
    revision: u64,
    principal: &str,
) -> Result<Option<ExecutionReport>> {
    let report = connection.query_row(
        "SELECT r.report FROM execution_reports r JOIN executions e ON e.id = r.execution_id
         JOIN tasks t ON t.id = e.task_id WHERE r.execution_id = ?1 AND r.revision = ?2 AND t.principal = ?3",
        params![integer(id)?, integer(revision)?, principal],
        |row| row.get::<_, Vec<u8>>(0),
    ).optional()?;
    report
        .map(|bytes| Ok(ExecutionReport::decode(bytes.as_slice())?))
        .transpose()
}

pub(crate) fn preceding_report(
    connection: &Connection,
    task: u64,
    step: u32,
) -> Result<Option<(ReportQuery, ExecutionReport)>> {
    let recorded = connection
        .prepare_cached(
            "SELECT e.id, r.revision, r.report FROM executions e
         JOIN execution_reports r ON r.execution_id = e.id AND r.revision = e.effective_revision
         WHERE e.id = (
             SELECT id FROM executions WHERE task_id = ?1 AND step = ?2 ORDER BY id DESC LIMIT 1
         ) AND e.state = ?3",
        )?
        .query_row(
            params![integer(task)?, step, ExecutionState::Finished as i32],
            |row| {
                Ok((
                    unsigned(row.get(0)?)?,
                    unsigned(row.get(1)?)?,
                    row.get::<_, Vec<u8>>(2)?,
                ))
            },
        )
        .optional()?;
    recorded
        .map(|(execution_id, revision, bytes)| {
            Ok((
                ReportQuery {
                    execution_id,
                    revision,
                },
                ExecutionReport::decode(bytes.as_slice())?,
            ))
        })
        .transpose()
}

fn decoded_choice(id: u64, bytes: &[u8]) -> Result<ChoiceEvent> {
    let mut event = ChoiceEvent::decode(bytes)?;
    event.id = id;
    Ok(event)
}

fn active_choice(
    connection: &Connection,
    execution: u64,
    revision: u64,
) -> Result<Option<ChoiceEvent>> {
    let row = connection
        .query_row(
            "SELECT id, event FROM choice_events WHERE execution_id = ?1 AND closed = 0",
            [integer(execution)?],
            |row| Ok((unsigned(row.get(0)?)?, row.get::<_, Vec<u8>>(1)?)),
        )
        .optional()?;
    row.map(|(id, bytes)| {
        let event = decoded_choice(id, &bytes)?;
        if event.revision != revision || event.execution_id != execution {
            return Err(Error::CorruptStore);
        }
        Ok(event)
    })
    .transpose()
}

fn task_choices(connection: &Connection, task: u64) -> Result<Vec<ChoiceEvent>> {
    let mut statement = connection.prepare_cached(
        "SELECT choice_id, event FROM current_task_choices WHERE task_id = ?1 ORDER BY choice_id",
    )?;
    statement
        .query_map([integer(task)?], |row| {
            Ok((unsigned(row.get(0)?)?, row.get::<_, Vec<u8>>(1)?))
        })?
        .map(|row| {
            let (id, bytes) = row?;
            decoded_choice(id, &bytes)
        })
        .collect()
}

pub(crate) fn executor_choices(
    connection: &Connection,
    executor: &str,
) -> Result<Vec<(u64, String, u64)>> {
    let mut rows = connection.prepare_cached(
        "SELECT task_id, principal, execution_id FROM current_task_choices
         WHERE driver = ?1 AND task_state = ?2 ORDER BY choice_deadline, choice_id",
    )?;
    Ok(rows
        .query_map(params![executor, TaskState::Active as i32], |row| {
            Ok((unsigned(row.get(0)?)?, row.get(1)?, unsigned(row.get(2)?)?))
        })?
        .collect::<rusqlite::Result<_>>()?)
}

pub(crate) fn open_choice(tx: &Transaction<'_>, choice: &ChoiceEvent) -> Result<()> {
    if !admissions_open(tx)? {
        return interrupt_waiting_choices(tx);
    }
    tx.execute(
        "INSERT INTO choice_events (execution_id, deadline, event) VALUES (?1, ?2, ?3)",
        params![
            integer(choice.execution_id)?,
            integer(choice.deadline_ms)?,
            choice.encode_to_vec()
        ],
    )?;
    Ok(())
}

pub(crate) fn apply_revision(
    tx: &Transaction<'_>,
    execution: u64,
    revision: u64,
    deadline_ms: u64,
    target: &Value,
    event: Option<u64>,
) -> Result<()> {
    let execution = integer(execution)?;
    let answered = event.map(integer).transpose()?;
    if let Some(event) = answered {
        let changed = tx.execute(
            "UPDATE choice_events SET closed = 1 WHERE id = ?1 AND execution_id = ?2 AND closed = 0",
            params![event, execution],
        )?;
        if changed != 1 {
            return Err(Error::CorruptStore);
        }
    }
    tx.execute(
        "UPDATE executions SET revision = ?1, deadline = ?2, target = ?3, answered_event = ?4,
         state = ?5, reason = '', synchronized_observation = NULL WHERE id = ?6",
        params![
            integer(revision)?,
            integer(deadline_ms)?,
            target.encode_to_vec(),
            answered,
            ExecutionState::Admitted as i32,
            execution
        ],
    )?;
    Ok(())
}

pub(crate) fn execution_status(
    connection: &Connection,
    id: u64,
    principal: &str,
) -> Result<Option<(ExecutionState, String)>> {
    let stored = connection.query_row(
        "SELECT executions.state, executions.binding FROM executions JOIN tasks ON tasks.id = executions.task_id
         WHERE executions.id = ?1 AND tasks.principal = ?2",
        params![integer(id)?, principal],
        |row| Ok((row.get::<_, i32>(0)?, row.get::<_, String>(1)?)),
    ).optional()?;
    stored
        .map(|(state, binding)| {
            Ok((
                ExecutionState::try_from(state).map_err(|_| Error::CorruptStore)?,
                binding,
            ))
        })
        .transpose()
}

pub(crate) fn callback_active(connection: &Connection, id: u64) -> Result<bool> {
    Ok(connection.query_row(
        "SELECT state = ?1 FROM executions WHERE id = ?2",
        params![ExecutionState::Running as i32, integer(id)?],
        |row| row.get(0),
    )?)
}

pub(crate) fn record_device(
    connection: &Connection,
    action: &DeviceAction,
    authorize_at: Option<u64>,
) -> Result<bool> {
    let mut action = Cow::Borrowed(action);
    if action.step == 0 && action.locomotion_origin.is_some() && action.cancel_release.is_none() {
        // A worker may be saving an Acquire or Submit reply produced after
        // the cancelling principal committed the original Cancel intent.
        let prior: Option<Vec<u8>> = connection
            .prepare_cached("SELECT device FROM executions WHERE id = ?1 AND revision = ?2")?
            .query_row(
                params![integer(action.execution_id)?, integer(action.revision)?],
                |row| row.get(0),
            )
            .optional()?
            .flatten();
        if let Some(prior) = prior {
            let stored = DeviceAction::decode(prior.as_slice())?;
            if stored.locomotion_origin == action.locomotion_origin
                && let Some(cancel) = stored.cancel_release
            {
                action.to_mut().cancel_release = Some(cancel);
            }
        }
    }
    Ok(connection
        .prepare_cached(
            "UPDATE executions SET device = ?1 WHERE id = ?2 AND revision = ?3
         AND (?4 IS NULL OR (state = ?5 AND deadline > ?4))",
        )?
        .execute(params![
            action.encode_to_vec(),
            integer(action.execution_id)?,
            integer(action.revision)?,
            authorize_at.map(integer).transpose()?,
            ExecutionState::Running as i32,
        ])?
        == 1)
}

pub(crate) fn device_readback(connection: &Connection, id: u64) -> Result<(DeviceAction, bool)> {
    let (device, state, revision): (Vec<u8>, i32, u64) = connection
        .prepare_cached("SELECT device, state, revision FROM executions WHERE id = ?1")?
        .query_row(params![integer(id)?], |row| {
            Ok((row.get(0)?, row.get(1)?, unsigned(row.get(2)?)?))
        })?;
    let action = DeviceAction::decode(device.as_slice())?;
    let writable = revision == action.revision && !UNSETTLED_EXECUTIONS.contains(&state);
    Ok((action, writable))
}

pub(crate) fn execution_binding_revision(
    connection: &Connection,
    id: u64,
) -> Result<(String, u64)> {
    Ok(connection
        .prepare_cached("SELECT binding, revision FROM executions WHERE id = ?1")?
        .query_row([integer(id)?], |row| {
            Ok((row.get(0)?, unsigned(row.get(1)?)?))
        })?)
}

pub(crate) fn execution_device(
    connection: &Connection,
    id: u64,
    principal: &str,
) -> Result<Option<(String, Option<Vec<u8>>)>> {
    Ok(connection
        .prepare_cached(
            "SELECT e.binding, e.device FROM executions e JOIN tasks t ON t.id = e.task_id
             WHERE e.id = ?1 AND t.principal = ?2",
        )?
        .query_row(params![integer(id)?, principal], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .optional()?)
}

pub(crate) fn execution_window(
    connection: &Connection,
    execution_id: u64,
) -> Result<AdmissionWindow> {
    let (submission, operation) = execution_request_windows(connection, execution_id)?;
    Ok(operation.unwrap_or(submission))
}

pub(crate) fn request_revisit_boundary(
    connection: &Connection,
    execution_id: u64,
) -> Result<(String, u64)> {
    let (submission, operation) = execution_request_windows(connection, execution_id)?;
    let query_until = operation.map_or(submission.query_until_ms, |window| {
        window.query_until_ms.min(submission.query_until_ms)
    });
    Ok((submission.clock_epoch, query_until))
}

fn execution_request_windows(
    connection: &Connection,
    execution_id: u64,
) -> Result<(AdmissionWindow, Option<AdmissionWindow>)> {
    let (receipt, task): (Vec<u8>, Vec<u8>) = connection
        .prepare_cached(
            "SELECT executions.receipt, tasks.task FROM executions JOIN tasks ON tasks.id = executions.task_id
             WHERE executions.id = ?1",
        )?
        .query_row([integer(execution_id)?], |row| Ok((row.get(0)?, row.get(1)?)))?;
    let operation = ExecutionReceipt::decode(receipt.as_slice())?.operation_window;
    let submission = SubmitTask::decode(task.as_slice())?
        .request_id
        .and_then(|request| request.window)
        .ok_or(Error::CorruptStore)?;
    if operation
        .as_ref()
        .is_some_and(|window| window.clock_epoch != submission.clock_epoch)
    {
        return Err(Error::CorruptStore);
    }
    Ok((submission, operation))
}

pub(crate) fn cancel_execution(
    tx: &Transaction<'_>,
    id: u64,
    state: ExecutionState,
    reason: &str,
) -> Result<Cancellation> {
    let (new_state, disposition) = match state {
        ExecutionState::Admitted
        | ExecutionState::AwaitingEvidence
        | ExecutionState::AwaitingChoice => (ExecutionState::Cancelled, Cancellation::Settled),
        ExecutionState::Running => (ExecutionState::Cancelling, Cancellation::Requested),
        ExecutionState::Cancelling => return Ok(Cancellation::Requested),
        ExecutionState::Cancelled => return Ok(Cancellation::Settled),
        _ => return Ok(Cancellation::AlreadyTerminal),
    };
    tx.execute(
        "UPDATE executions SET state = ?1, reason = ?2,
         synchronized_observation = NULL WHERE id = ?3",
        params![new_state as i32, reason, integer(id)?],
    )?;
    if state == ExecutionState::AwaitingChoice {
        tx.execute(
            "UPDATE choice_events SET closed = 1 WHERE execution_id = ?1 AND closed = 0",
            [integer(id)?],
        )?;
    }
    Ok(disposition)
}

pub(crate) fn deliver_observation(
    connection: &Connection,
    execution: u64,
    revision: u64,
    now: u64,
    sample: &Observation,
) -> Result<bool> {
    Ok(connection
        .prepare_cached(
            "UPDATE executions SET synchronized_observation = ?1
         WHERE id = ?2 AND revision = ?3 AND state = ?4 AND deadline > ?5
         AND synchronized_observation IS NULL",
        )?
        .execute(params![
            sample.encode_to_vec(),
            integer(execution)?,
            integer(revision)?,
            ExecutionState::AwaitingEvidence as i32,
            integer(now)?,
        ])?
        == 1)
}

pub(crate) fn claim_work(
    tx: &Transaction<'_>,
    now: u64,
    device_entries: Option<&str>,
    device: bool,
    only_task: Option<u64>,
) -> Result<Option<(Work, Option<Observation>)>> {
    let work = tx
        .prepare_cached(
            "UPDATE executions SET state = ?1
         WHERE id = (
             SELECT id FROM executions WHERE deadline > ?4
             AND (state = ?2 OR (state = ?3 AND synchronized_observation IS NOT NULL))
             AND (?5 IS NULL OR (entry_id IN (SELECT value FROM json_each(?5))) = ?6)
             AND (?7 IS NULL OR task_id = ?7)
             ORDER BY id LIMIT 1
         )
         RETURNING receipt, target, revision, deadline, answered_event,
                   (SELECT principal FROM tasks WHERE tasks.id = executions.task_id),
                   (SELECT driver FROM tasks WHERE tasks.id = executions.task_id),
                   synchronized_observation",
        )?
        .query_row(
            params![
                ExecutionState::Running as i32,
                ExecutionState::Admitted as i32,
                ExecutionState::AwaitingEvidence as i32,
                integer(now)?,
                device_entries,
                device,
                only_task.map(integer).transpose()?,
            ],
            |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    unsigned(row.get(2)?)?,
                    unsigned(row.get(3)?)?,
                    row.get::<_, Option<i64>>(4)?.map(unsigned).transpose()?,
                    row.get::<_, String>(5)?,
                    row.get::<_, String>(6)?,
                    row.get::<_, Option<Vec<u8>>>(7)?,
                ))
            },
        )
        .optional()?;
    work.map(
        |(receipt, target, revision, deadline_ms, answered_event_id, owner, driver, sample)| {
            let work = Work {
                receipt: ExecutionReceipt::decode(receipt.as_slice())?,
                target: Value::decode(target.as_slice())?,
                revision,
                deadline_ms,
                answered_event_id,
                owner,
                driver,
            };
            Ok((
                work,
                sample.as_deref().map(Observation::decode).transpose()?,
            ))
        },
    )
    .transpose()
}

pub(crate) fn interrupt_task(tx: &Transaction<'_>, task: u64, reason: &str) -> Result<()> {
    let execution = tx
        .query_row(
            "UPDATE tasks SET state = ?1, reason = ?2
         WHERE id = ?3 AND state = ?4 RETURNING current_execution",
            params![
                TaskState::Interrupted as i32,
                reason,
                integer(task)?,
                TaskState::Active as i32
            ],
            |row| row.get::<_, Option<i64>>(0),
        )
        .optional()?
        .flatten();
    if let Some(execution) = execution {
        let state = tx.query_row(
            "SELECT state FROM executions WHERE id = ?1",
            [execution],
            |row| row.get::<_, i32>(0),
        )?;
        let state = ExecutionState::try_from(state).map_err(|_| Error::CorruptStore)?;
        cancel_execution(
            tx,
            execution.try_into().map_err(|_| Error::CorruptStore)?,
            state,
            reason,
        )?;
    }
    Ok(())
}

pub(crate) fn finish(
    tx: &Transaction<'_>,
    work: &Work,
    state: ExecutionState,
    report: Option<&ExecutionReport>,
    reason: &str,
    invoked: bool,
    resumed: bool,
) -> Result<bool> {
    let id = integer(work.receipt.execution_id)?;
    let current: i32 = tx.query_row("SELECT state FROM executions WHERE id = ?1", [id], |row| {
        row.get(0)
    })?;
    let current = ExecutionState::try_from(current).map_err(|_| Error::CorruptStore)?;
    if matches!(
        current,
        ExecutionState::Cancelling | ExecutionState::TimingOut
    ) {
        let settled = if current == ExecutionState::Cancelling {
            ExecutionState::Cancelled
        } else {
            ExecutionState::TimedOut
        };
        tx.execute(
            "UPDATE executions SET state = ?1, synchronized_observation = NULL WHERE id = ?2",
            params![settled as i32, id],
        )?;
        return Ok(false);
    }
    if current != ExecutionState::Running {
        return Err(Error::CorruptStore);
    }
    tx.execute(
        "UPDATE executions SET state = ?1, reason = ?2, synchronized_observation = NULL,
         effective_revision = CASE WHEN ?3 THEN revision ELSE effective_revision END WHERE id = ?4",
        params![state as i32, reason, invoked, id],
    )?;
    if let Some(report) = report
        && tx.execute(
            "INSERT INTO execution_reports VALUES (?1, ?2, ?3)
             ON CONFLICT(execution_id, revision) DO UPDATE SET report = excluded.report WHERE ?4",
            params![id, integer(work.revision)?, report.encode_to_vec(), resumed],
        )? != 1
    {
        return Err(Error::CorruptStore);
    }
    Ok(true)
}

pub(crate) fn complete_step(tx: &Transaction<'_>, receipt: &ExecutionReceipt) -> Result<()> {
    let id = integer(receipt.task_id)?;
    let (submitted, deadline) = tx.query_row(
        "SELECT task, deadline FROM tasks WHERE id = ?1",
        [id],
        |row| Ok((row.get::<_, Vec<u8>>(0)?, unsigned(row.get(1)?)?)),
    )?;
    let next_step = receipt.step.checked_add(1).ok_or(Error::CorruptStore)?;
    let state = if deadline > 0
        && next_step as usize >= SubmitTask::decode(submitted.as_slice())?.targets.len()
    {
        TaskState::Succeeded
    } else {
        TaskState::Active
    };
    tx.execute(
        "UPDATE tasks SET state = ?1, next_step = ?2, current_execution = NULL, reason = ''
         WHERE id = ?3 AND current_execution = ?4 AND next_step = ?5 AND state = ?6",
        params![
            state as i32,
            next_step,
            id,
            integer(receipt.execution_id)?,
            receipt.step,
            TaskState::Active as i32
        ],
    )?;
    Ok(())
}

fn integer(value: u64) -> Result<i64> {
    i64::try_from(value).map_err(|_| Error::CorruptStore)
}

fn unsigned(value: i64) -> rusqlite::Result<u64> {
    u64::try_from(value).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(0, value))
}

#[cfg(test)]
mod tests {
    use super::*;
    use onboard_robot_control_sdk::Outcome as ControlOutcome;
    use onboard_skill_execution_sdk::execution::DeviceReceipt;
    use onboard_skill_execution_sdk::identity::Binding;
    use onboard_skill_execution_sdk::skill::Scalar;
    use onboard_skill_execution_sdk::wire::FailureCode;
    use std::io::{self, Write};
    use std::sync::mpsc;
    use std::time::Duration;

    #[test]
    fn live_manual_task_and_original_request_survive_finite_deadlines() -> Result<()> {
        let mut connection = Connection::open_in_memory()?;
        let tx = connection.transaction()?;
        store_schema::create(&tx)?;
        let finite = insert_task(
            &tx,
            &SubmitTask::default(),
            NonZeroU64::new(20),
            "owner",
            "owner",
        )?;
        let window = AdmissionWindow {
            generation: 1,
            clock_epoch: "fixture".into(),
            deadline_ms: 30,
            query_until_ms: 40,
            ..AdmissionWindow::default()
        };
        let original = RequestId {
            operation_id: "manual".into(),
            window: Some(window.clone()),
            ..RequestId::default()
        };
        let submitted = SubmitTask {
            request_id: Some(original.clone()),
            ..SubmitTask::default()
        };
        let manual = insert_task(&tx, &submitted, None, "owner", "owner")?;
        assert_eq!(next_deadline(&tx)?, Some(20));
        assert!(task(&tx, manual, "owner")?.unwrap().deadline.is_none());
        let execution = insert_execution(
            &tx,
            ExecutionReceipt {
                task_id: manual,
                deadline_ms: window.deadline_ms,
                binding: Some(Binding::default()),
                ..ExecutionReceipt::default()
            },
            &Value::default(),
        )?;
        let live = DeviceAction {
            execution_id: execution.execution_id,
            revision: 1,
            acquisition: Some(DeviceReceipt {
                outcome: serde_json::to_vec(&ControlOutcome::Granted {
                    grant: 11,
                    device_generation: 12,
                    binding: "fixture".into(),
                    resources: Vec::new(),
                    mode: "fixture".into(),
                    until: onboard_robot_control_sdk::Deadline {
                        boot: "fixture".into(),
                        ns: 30_000_000,
                    },
                })
                .unwrap(),
                reason: String::new(),
            }),
            ..DeviceAction::default()
        };
        assert!(record_device(&tx, &live, None)?);
        complete_step(&tx, &execution)?;
        let task_after_adoption = task(&tx, manual, "owner")?.unwrap();
        assert_eq!(task_after_adoption.state, TaskState::Active);
        assert_eq!(task_after_adoption.next_step, 1);
        assert!(task_after_adoption.current_execution.is_none());
        remember(
            &tx,
            &original,
            Some(b"original"),
            &Outcome::TaskReceipt(task_receipt(manual, 1, &submitted, "owner")),
        )?;
        assert_eq!(expire(&tx, 100)?, Some(20));
        assert_eq!(next_deadline(&tx)?, None);
        assert_eq!(
            task(&tx, finite, "owner")?.unwrap().state,
            TaskState::TimedOut
        );
        assert_eq!(
            task(&tx, manual, "owner")?.unwrap().state,
            TaskState::Active
        );
        let mut cursor = RequestExpiry::default();
        prune_next_request(&tx, "fixture", &mut cursor, 100)?;
        assert_eq!(
            prior(&tx, &original)?.unwrap().digest.as_deref(),
            Some(b"original".as_slice())
        );

        interrupt_task(&tx, manual, "operator stopped the run")?;
        assert_eq!(
            task(&tx, manual, "owner")?.unwrap().state,
            TaskState::Interrupted
        );
        cursor.rewind_to(window.query_until_ms)?;
        prune_next_request(&tx, "fixture", &mut cursor, 100)?;
        assert!(prior(&tx, &original)?.is_some());
        let stopped = DeviceAction {
            release: Some(DeviceReceipt {
                outcome: serde_json::to_vec(&ControlOutcome::Closed {
                    grant: 11,
                    device_generation: Some(12),
                    handed_back: true,
                    evidence: "confirmed fixture handback".into(),
                })
                .unwrap(),
                reason: String::new(),
            }),
            ..live
        };
        assert!(record_device(&tx, &stopped, None)?);
        cursor.rewind_to(window.query_until_ms)?;
        prune_next_request(&tx, "fixture", &mut cursor, 100)?;
        assert!(prior(&tx, &original)?.is_none());
        assert_eq!(device_readback(&tx, execution.execution_id)?.0, stopped);
        Ok(())
    }

    #[test]
    fn prepared_admission_opens_once_and_stays_closed_after_drain() -> Result<()> {
        let path = std::env::temp_dir().join(format!(
            "skill-prepared-admission-{}-{}.sqlite",
            std::process::id(),
            crate::now_ms()
        ));
        let slots = device_lookup_slots(0)?;
        let mut store = Store::open(&path, "fixture", 2, slots, AdmissionState::Prepared)?;
        assert_eq!(store.generation, 1);
        assert!(!admissions_open(&store.connection)?);
        let tx = store.transaction()?;
        begin_managed_drain(&tx, None)?;
        assert!(!activate_admissions(&tx)?);
        tx.commit()?;
        drop(store);

        let mut store = Store::open(&path, "fixture", 2, slots, AdmissionState::Prepared)?;
        assert_eq!(store.generation, 2);
        let tx = store.transaction()?;
        assert!(!admissions_open(&tx)?);
        assert!(activate_admissions(&tx)?);
        assert!(admissions_open(&tx)?);
        assert!(!activate_admissions(&tx)?);
        close_admissions(&tx)?;
        assert!(!activate_admissions(&tx)?);
        tx.commit()?;
        drop(store);

        let store = Store::open(&path, "fixture", 2, slots, AdmissionState::Open)?;
        assert_eq!(store.generation, 3);
        assert!(admissions_open(&store.connection)?);
        drop(store);
        std::fs::remove_file(path)?;
        Ok(())
    }

    #[test]
    fn managed_drain_keeps_late_handback_without_reporting_success() -> Result<()> {
        let path = std::env::temp_dir().join(format!(
            "skill-drain-handback-{}-{}.sqlite",
            std::process::id(),
            crate::now_ms()
        ));
        let mut store = Store::open(
            &path,
            "fixture",
            2,
            device_lookup_slots(0)?,
            AdmissionState::Open,
        )?;
        let tx = store.transaction()?;
        let task_id = insert_task(
            &tx,
            &SubmitTask::default(),
            NonZeroU64::new(10),
            "owner",
            "owner",
        )?;
        let execution = insert_execution(
            &tx,
            ExecutionReceipt {
                task_id,
                deadline_ms: 10,
                binding: Some(Binding::default()),
                ..ExecutionReceipt::default()
            },
            &Value::default(),
        )?;
        let id = execution.execution_id;
        cancel_execution(&tx, id, ExecutionState::Admitted, "fixture cancellation")?;
        let action = DeviceAction {
            execution_id: id,
            revision: 1,
            acquisition: Some(DeviceReceipt {
                outcome: serde_json::to_vec(&ControlOutcome::Closed {
                    grant: 1,
                    device_generation: Some(7),
                    handed_back: true,
                    evidence: "fixture confirmation".into(),
                })
                .unwrap(),
                reason: String::new(),
            }),
            ..Default::default()
        };
        assert!(record_device(&tx, &action, None)?);
        tx.commit()?;

        store.limit_settlement(500);
        store.record_drain_handback_time(499);
        let in_time = Instant::now() + Duration::from_secs(2);
        assert!(store.finish_managed_drain(in_time, Some(id))?);
        assert!(matches!(
            store.finish_managed_drain(Instant::now(), Some(id)),
            Err(Error::DrainTimedOut)
        ));
        store.record_drain_handback_time(500);
        assert!(matches!(
            store.finish_managed_drain(in_time, Some(id)),
            Err(Error::DrainTimedOut)
        ));
        assert_eq!(device_readback(&store.connection, id)?.0, action);
        drop(store);
        std::fs::remove_file(path)?;
        Ok(())
    }

    #[test]
    fn managed_drain_cancels_running_and_queued_device_work() -> Result<()> {
        let mut database = Connection::open_in_memory()?;
        let tx = database.transaction()?;
        store_schema::create(&tx)?;
        tx.execute("INSERT INTO host VALUES (1, 1, 1)", [])?;
        let insert = |entry: &str| {
            let id = insert_task(
                &tx,
                &SubmitTask::default(),
                NonZeroU64::new(10),
                "owner",
                "owner",
            )?;
            insert_execution(
                &tx,
                ExecutionReceipt {
                    task_id: id,
                    entry_id: entry.into(),
                    deadline_ms: 10,
                    binding: Some(Binding::default()),
                    ..ExecutionReceipt::default()
                },
                &Value::default(),
            )
        };
        let active = insert("device")?;
        let queued = insert("device")?;
        let read_only = insert("read-only")?;
        let entries = Some(r#"["device"]"#);
        let (work, _) = claim_work(&tx, 1, entries, true, None)?.expect("the first device job");
        assert_eq!(work.receipt, active);
        assert_eq!(
            begin_managed_drain(&tx, entries)?,
            Some(active.execution_id)
        );
        assert!(!admissions_open(&tx)?);
        assert!(claim_work(&tx, 1, entries, true, None)?.is_none());
        assert_eq!(
            execution_status(&tx, queued.execution_id, "owner")?
                .unwrap()
                .0,
            ExecutionState::Cancelled
        );
        assert_eq!(
            execution_status(&tx, active.execution_id, "owner")?
                .unwrap()
                .0,
            ExecutionState::Cancelling
        );
        for id in [active.task_id, queued.task_id] {
            assert_eq!(
                task(&tx, id, "owner")?.unwrap().state,
                TaskState::Interrupted
            );
        }
        let (work, _) =
            claim_work(&tx, 1, entries, false, None)?.expect("the admitted read-only job");
        assert_eq!(work.receipt, read_only);
        Ok(())
    }

    #[test]
    fn expired_device_requests_remain_readable_without_rescheduling_their_deadline() -> Result<()> {
        let mut database = Connection::open_in_memory()?;
        let tx = database.transaction()?;
        store_schema::create(&tx)?;
        let window = AdmissionWindow {
            generation: 1,
            deadline_ms: 10,
            query_until_ms: 20,
            clock_epoch: "current".into(),
            ..AdmissionWindow::default()
        };
        let task_request = RequestId {
            operation_id: "task".into(),
            window: Some(window.clone()),
            ..RequestId::default()
        };
        let submitted = SubmitTask {
            request_id: Some(task_request.clone()),
            ..SubmitTask::default()
        };
        let task_id = insert_task(&tx, &submitted, NonZeroU64::new(10), "owner", "owner")?;
        let receipt = insert_execution(
            &tx,
            ExecutionReceipt {
                task_id,
                deadline_ms: 10,
                binding: Some(Binding::default()),
                ..ExecutionReceipt::default()
            },
            &Value::default(),
        )?;
        let execution_id = receipt.execution_id;
        let pending = DeviceAction {
            execution_id,
            revision: 1,
            release: Some(DeviceReceipt::default()),
            ..DeviceAction::default()
        };
        assert!(record_device(&tx, &pending, None)?);
        remember(
            &tx,
            &task_request,
            Some(b"task-content"),
            &Outcome::TaskReceipt(task_receipt(task_id, 1, &submitted, "owner")),
        )?;
        let mut tracked = vec![task_request];
        let outcomes = [
            ("start", Outcome::ExecutionReceipt(receipt), true),
            (
                "current-revision",
                Outcome::RevisionReceipt(onboard_skill_execution_sdk::execution::RevisionReceipt {
                    execution_id,
                    revision: 1,
                    consumed_event_id: None,
                }),
                true,
            ),
            (
                "different-revision",
                Outcome::RevisionReceipt(onboard_skill_execution_sdk::execution::RevisionReceipt {
                    execution_id,
                    revision: 2,
                    consumed_event_id: None,
                }),
                false,
            ),
            (
                "cancelled-before-admission",
                crate::admission::failure(FailureCode::Cancelled, "fixture disposition"),
                false,
            ),
        ];
        let mut settled = Vec::new();
        for (operation, outcome, retain) in outcomes {
            let id = RequestId {
                operation_id: operation.into(),
                window: Some(window.clone()),
                ..RequestId::default()
            };
            let digest =
                (operation != "cancelled-before-admission").then_some(b"content".as_slice());
            remember(&tx, &id, digest, &outcome)?;
            if retain {
                tracked.push(id);
            } else {
                settled.push(id);
            }
        }
        assert_eq!(expire(&tx, 20)?, Some(10));
        assert_eq!(expire(&tx, 20)?, None);
        assert_eq!(open_cancellations(&tx, 1, 19)?, 1);
        assert_eq!(open_cancellations(&tx, 1, 20)?, 0);
        let mut cursor = RequestExpiry::default();
        assert_eq!(next_request_expiration(&tx, "current", &cursor)?, Some(20));
        for _ in 0..tracked.len() + settled.len() {
            assert_eq!(next_request_expiration(&tx, "current", &cursor)?, Some(20));
            prune_next_request(&tx, "current", &mut cursor, 20)?;
        }
        assert_eq!(next_request_expiration(&tx, "current", &cursor)?, None);
        for id in &settled {
            assert!(prior(&tx, id)?.is_none());
        }
        for id in &tracked {
            assert!(prior(&tx, id)?.is_some());
        }
        let closed = DeviceAction {
            release: Some(DeviceReceipt {
                outcome: serde_json::to_vec(&ControlOutcome::Closed {
                    grant: 1,
                    device_generation: Some(1),
                    handed_back: true,
                    evidence: "confirmed fixture handback".into(),
                })
                .unwrap(),
                reason: String::new(),
            }),
            ..pending
        };
        assert!(record_device(&tx, &closed, None)?);
        cursor.rewind_to(window.query_until_ms)?;
        for _ in &tracked {
            prune_next_request(&tx, "current", &mut cursor, 21)?;
        }
        assert_eq!(next_request_expiration(&tx, "current", &cursor)?, None);
        for id in &tracked {
            assert!(prior(&tx, id)?.is_none());
        }
        assert_eq!(device_readback(&tx, execution_id)?.0, closed);
        Ok(())
    }

    #[test]
    fn failed_explicit_cancel_retains_expired_requests_until_its_retry_settles() -> Result<()> {
        use onboard_skill_execution_sdk::execution::DeviceSubmission;

        let mut database = Connection::open_in_memory()?;
        let tx = database.transaction()?;
        store_schema::create(&tx)?;
        let submission_window = AdmissionWindow {
            generation: 1,
            deadline_ms: 10,
            query_until_ms: 20,
            clock_epoch: "current".into(),
            ..AdmissionWindow::default()
        };
        let start_window = AdmissionWindow {
            deadline_ms: 15,
            query_until_ms: 25,
            ..submission_window.clone()
        };
        let submit_id = RequestId {
            operation_id: "submit".into(),
            window: Some(submission_window),
            ..RequestId::default()
        };
        let start_id = RequestId {
            operation_id: "start".into(),
            window: Some(start_window.clone()),
            ..RequestId::default()
        };
        let submit = SubmitTask {
            request_id: Some(submit_id.clone()),
            ..SubmitTask::default()
        };
        let task_id = insert_task(&tx, &submit, None, "owner", "owner")?;
        let execution = insert_execution(
            &tx,
            ExecutionReceipt {
                task_id,
                deadline_ms: 15,
                operation_window: Some(start_window),
                binding: Some(Binding::default()),
                ..ExecutionReceipt::default()
            },
            &Value::default(),
        )?;
        let execution_id = execution.execution_id;
        let closed = |handed_back| DeviceReceipt {
            outcome: serde_json::to_vec(&ControlOutcome::Closed {
                grant: 7,
                device_generation: Some(9),
                handed_back,
                evidence: String::new(),
            })
            .unwrap(),
            reason: String::new(),
        };
        let mut device = DeviceAction {
            execution_id,
            revision: 1,
            acquisition: Some(closed(true)),
            release: Some(closed(false)),
            recovery_release: Some(DeviceSubmission {
                operation: 3,
                receipt: Some(closed(true)),
            }),
            cancel_release: Some(DeviceSubmission {
                operation: 4,
                receipt: Some(closed(false)),
            }),
            ..DeviceAction::default()
        };
        assert!(record_device(&tx, &device, None)?);
        let submitted = Outcome::TaskReceipt(task_receipt(task_id, 1, &submit, "owner"));
        remember(&tx, &submit_id, Some(b"submit"), &submitted)?;
        remember(
            &tx,
            &start_id,
            Some(b"start"),
            &Outcome::ExecutionReceipt(execution),
        )?;

        let mut cursor = RequestExpiry::default();
        for _ in 0..2 {
            prune_next_request(&tx, "current", &mut cursor, 25)?;
        }
        for id in [&submit_id, &start_id] {
            assert!(prior(&tx, id)?.is_some());
        }
        assert_eq!(next_request_expiration(&tx, "current", &cursor)?, None);
        assert!(request_has_device_obligation(
            &tx,
            &submitted,
            true,
            &mut BTreeMap::new()
        )?);
        assert!(!request_has_device_obligation(
            &tx,
            &submitted,
            false,
            &mut BTreeMap::new()
        )?);

        device.cancel_recovery_release = Some(DeviceSubmission {
            operation: 5,
            receipt: Some(DeviceReceipt::default()),
        });
        assert!(record_device(&tx, &device, None)?);
        assert!(request_has_device_obligation(
            &tx,
            &submitted,
            false,
            &mut BTreeMap::new()
        )?);
        device.cancel_recovery_release.as_mut().unwrap().receipt = Some(closed(false));
        assert!(record_device(&tx, &device, None)?);
        assert!(request_has_device_obligation(
            &tx,
            &submitted,
            true,
            &mut BTreeMap::new()
        )?);
        assert!(!request_has_device_obligation(
            &tx,
            &submitted,
            false,
            &mut BTreeMap::new()
        )?);
        device
            .cancel_recovery_history
            .push(device.cancel_recovery_release.take().unwrap());
        device.cancel_recovery_release = Some(DeviceSubmission {
            operation: 6,
            receipt: Some(closed(true)),
        });
        assert!(record_device(&tx, &device, None)?);
        let (epoch, boundary) = request_revisit_boundary(&tx, execution_id)?;
        assert_eq!((epoch.as_str(), boundary), ("current", 20));
        cursor.rewind_to(boundary)?;
        for _ in 0..2 {
            prune_next_request(&tx, "current", &mut cursor, 25)?;
        }
        for id in [&submit_id, &start_id] {
            assert!(prior(&tx, id)?.is_none());
        }
        assert_eq!(device_readback(&tx, execution_id)?.0, device);
        Ok(())
    }

    #[test]
    fn previous_boot_device_requests_become_reclaimable_after_handback() -> Result<()> {
        let mut database = Connection::open_in_memory()?;
        let tx = database.transaction()?;
        store_schema::create(&tx)?;
        let submission = |clock_epoch: &str| SubmitTask {
            request_id: Some(RequestId {
                window: Some(AdmissionWindow {
                    clock_epoch: clock_epoch.into(),
                    ..AdmissionWindow::default()
                }),
                ..RequestId::default()
            }),
            ..SubmitTask::default()
        };
        let submitted = submission("previous");
        let task_id = insert_task(&tx, &submitted, NonZeroU64::new(100), "owner", "owner")?;
        let receipt = insert_execution(
            &tx,
            ExecutionReceipt {
                task_id,
                task_revision: 1,
                deadline_ms: 100,
                binding: Some(Binding::default()),
                ..ExecutionReceipt::default()
            },
            &Value::default(),
        )?;
        let mut action = DeviceAction {
            execution_id: receipt.execution_id,
            revision: 1,
            release: Some(DeviceReceipt {
                outcome: serde_json::to_vec(&ControlOutcome::Pending).unwrap(),
                reason: String::new(),
            }),
            ..DeviceAction::default()
        };
        assert!(record_device(&tx, &action, None)?);
        let unrelated_task = insert_task(
            &tx,
            &submission("current"),
            NonZeroU64::new(100),
            "owner",
            "owner",
        )?;
        let unrelated = insert_execution(
            &tx,
            ExecutionReceipt {
                task_id: unrelated_task,
                task_revision: 1,
                deadline_ms: 100,
                binding: Some(Binding::default()),
                ..ExecutionReceipt::default()
            },
            &Value::default(),
        )?;
        // A whole-history device scan would attempt to decode this unrelated row.
        tx.execute(
            "UPDATE executions SET device = X'80' WHERE id = ?1",
            [integer(unrelated.execution_id)?],
        )?;
        assert_eq!(
            execution_window(&tx, action.execution_id)?.clock_epoch,
            "previous"
        );
        assert_eq!(
            execution_window(&tx, unrelated.execution_id)?.clock_epoch,
            "current"
        );

        let outcomes = [
            Outcome::TaskReceipt(task_receipt(task_id, 1, &submitted, "owner")),
            Outcome::ExecutionReceipt(receipt),
            crate::admission::failure(FailureCode::NotAdmitted, "fixture disposition"),
        ];
        let mut ids = Vec::new();
        for (position, outcome) in outcomes.into_iter().enumerate() {
            let id = RequestId {
                operation_id: position.to_string(),
                window: Some(AdmissionWindow {
                    generation: if position < 2 { 1 } else { 2 },
                    clock_epoch: "previous".into(),
                    ..AdmissionWindow::default()
                }),
                ..RequestId::default()
            };
            remember(&tx, &id, None, &outcome)?;
            ids.push(id);
        }
        prune_previous_boot_requests(&tx, "current", 1)?;
        for id in &ids {
            assert!(prior(&tx, id)?.is_some());
        }

        action.release.as_mut().unwrap().outcome = serde_json::to_vec(&ControlOutcome::Closed {
            grant: 1,
            device_generation: Some(1),
            handed_back: true,
            evidence: "confirmed fixture handback".into(),
        })
        .unwrap();
        assert!(record_device(&tx, &action, None)?);
        prune_previous_boot_requests(&tx, "current", 1)?;
        assert!(prior(&tx, &ids[0])?.is_none());
        assert!(prior(&tx, &ids[1])?.is_none());
        assert!(prior(&tx, &ids[2])?.is_some());
        assert_eq!(device_readback(&tx, action.execution_id)?.0, action);
        Ok(())
    }

    #[test]
    fn closing_admissions_unblocks_a_query_waiting_for_its_client() {
        let path = std::env::temp_dir().join(format!(
            "skill-query-stop-{}-{}.sqlite",
            std::process::id(),
            crate::now_ms()
        ));
        let mut store = Store::open(
            &path,
            "fixture",
            2,
            device_lookup_slots(1).unwrap(),
            AdmissionState::Open,
        )
        .unwrap();
        let (mut reply, _client) = UnixStream::pair().unwrap();
        rustix::net::sockopt::set_socket_send_buffer_size(&reply, 4096).unwrap();
        reply.set_nonblocking(true).unwrap();
        let mut fill = Ok(0);
        while fill.is_ok() {
            fill = reply.write(&[0; 4096]);
        }
        assert_eq!(fill.unwrap_err().kind(), io::ErrorKind::WouldBlock);
        reply.set_nonblocking(false).unwrap();
        reply
            .set_write_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let (settlement, _provider) = UnixStream::pair().unwrap();
        for (owner, socket) in [
            (DeviceLookupOwner::Query(0), reply.try_clone().unwrap()),
            (DeviceLookupOwner::Settlement, settlement),
        ] {
            *store.device_lookup(owner) = Some(DeviceLookup {
                deadline_ms: u64::MAX,
                until_cancelled: None,
                socket,
            });
        }
        let (sent, received) = mpsc::channel();
        std::thread::scope(|scope| {
            scope.spawn(move || sent.send(reply.write_all(b"receipt")).unwrap());
            assert!(received.recv_timeout(Duration::from_millis(20)).is_err());
            store.revoke_device_queries();
            assert_eq!(
                received
                    .recv_timeout(Duration::from_secs(1))
                    .unwrap()
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::BrokenPipe
            );
        });
        assert!(store.device_lookup(DeviceLookupOwner::Settlement).is_some());
        drop(store);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn revision_discards_evidence_delivered_before_the_next_claim()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let path = std::env::temp_dir().join(format!(
            "skill-revision-{}-{}.sqlite",
            std::process::id(),
            crate::now_ms()
        ));
        let mut store = Store::open(
            &path,
            "fixture",
            2,
            device_lookup_slots(0)?,
            AdmissionState::Open,
        )?;
        let target = Value {
            scalar: Some(Scalar::Boolean(true)),
        };
        let tx = store.transaction()?;
        let task_id = insert_task(
            &tx,
            &SubmitTask::default(),
            NonZeroU64::new(100),
            "owner",
            "owner",
        )?;
        let receipt = insert_execution(
            &tx,
            ExecutionReceipt {
                task_id,
                task_revision: 1,
                deadline_ms: 100,
                binding: Some(Binding::default()),
                ..ExecutionReceipt::default()
            },
            &target,
        )?;
        let (work, _) = claim_work(&tx, 1, None, false, None)?.expect("original execution");
        assert!(finish(
            &tx,
            &work,
            ExecutionState::AwaitingEvidence,
            None,
            "",
            false,
            false
        )?);
        tx.commit()?;
        let sample = Observation {
            value: Some(target.clone()),
            ..Observation::default()
        };
        assert!(deliver_observation(
            &store.connection,
            receipt.execution_id,
            1,
            2,
            &sample
        )?);
        let tx = store.transaction()?;
        apply_revision(&tx, receipt.execution_id, 2, 100, &target, None)?;
        let (revised, synchronized) =
            claim_work(&tx, 3, None, false, None)?.expect("revised execution");
        tx.commit()?;
        drop(store);
        std::fs::remove_file(path)?;
        assert_eq!(revised.receipt, receipt);
        assert_eq!(revised.revision, 2);
        assert!(synchronized.is_none());
        Ok(())
    }
}
