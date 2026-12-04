// SPDX-FileCopyrightText: 2026 mimicverse.ai
// SPDX-License-Identifier: GPL-3.0-only

use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use onboard_skill_execution_sdk::identity::Binding;
use onboard_skill_execution_sdk::motion::{MotionBasis, MotionReply, MotionRequest};
use onboard_skill_execution_sdk::skill::Observation;
use onboard_skill_execution_sdk::wire::{read_frame, write_frame};
use rustix::net::{SocketAddrUnix, sockopt::socket_peercred};
use serde::Deserialize;

use crate::catalog::hex_digest;
use crate::local_io::{DeadlineStream, connect_local};
use crate::{EvidenceUnavailable, MotionSource, ObservationSource, now_ms};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Settings {
    socket_path: PathBuf,
    provider_uid: u32,
    machine: String,
    reference_frame: String,
    reference_point: String,
    calibration_version: String,
    calibration_sha256: String,
}

impl Settings {
    fn validate(&self) -> io::Result<(SocketAddrUnix, [u8; 32])> {
        let calibration = hex_digest(&self.calibration_sha256).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid motion calibration SHA-256",
            )
        })?;
        if !self.socket_path.is_absolute()
            || [
                &self.machine,
                &self.reference_frame,
                &self.reference_point,
                &self.calibration_version,
            ]
            .iter()
            .any(|value| value.trim().is_empty())
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid motion source settings",
            ));
        }
        Ok((SocketAddrUnix::new(&self.socket_path)?, calibration))
    }

    pub(crate) fn resolve(self, io_timeout: Duration) -> io::Result<Arc<Source>> {
        let (address, calibration) = self.validate()?;
        Ok(Arc::new(Source {
            address,
            provider_uid: self.provider_uid,
            basis: MotionBasis {
                machine: self.machine,
                reference_frame: self.reference_frame,
                reference_point: self.reference_point,
                calibration_version: self.calibration_version,
                calibration_sha256: calibration.to_vec(),
            },
            io_timeout,
        }))
    }
}

pub(crate) struct Source {
    address: SocketAddrUnix,
    provider_uid: u32,
    basis: MotionBasis,
    io_timeout: Duration,
}

impl ObservationSource for Source {
    fn supports_snapshots(&self) -> bool {
        false
    }

    fn motion_source(&self) -> Option<&dyn MotionSource> {
        Some(self)
    }

    fn snapshot(&self, _: &Binding, _: &str, _: u64) -> Result<Observation, EvidenceUnavailable> {
        Err(EvidenceUnavailable::Unknown(
            "the motion provider supplies completed windows".into(),
        ))
    }
}

impl Source {
    pub(crate) fn basis(&self) -> &MotionBasis {
        &self.basis
    }

    fn exchange(&self, request: &MotionRequest) -> io::Result<MotionReply> {
        let budget = self.io_timeout.min(Duration::from_millis(
            request.deadline_ms.saturating_sub(now_ms()),
        ));
        let deadline = Instant::now()
            .checked_add(budget)
            .filter(|_| !budget.is_zero())
            .ok_or_else(|| io::Error::new(io::ErrorKind::TimedOut, "motion deadline reached"))?;
        let socket = connect_local(&self.address)?;
        if socket_peercred(&socket)?.uid.as_raw() != self.provider_uid {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "motion provider UID mismatch",
            ));
        }
        let mut socket = DeadlineStream::until(socket, deadline);
        write_frame(&mut socket, request)?;
        let reply = read_frame(&mut socket)?;
        if Instant::now() >= deadline || now_ms() >= request.deadline_ms {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "motion deadline reached",
            ));
        }
        Ok(reply)
    }
}

impl MotionSource for Source {
    fn read(&self, request: &MotionRequest) -> Result<MotionReply, String> {
        let reply = self
            .exchange(request)
            .map_err(|error| format!("motion provider: {error}"))?;
        if reply.basis.as_ref() != Some(&self.basis) {
            return Err("motion provider basis does not match the configured source".into());
        }
        Ok(reply)
    }
}
