// SPDX-FileCopyrightText: 2026 mimicverse.ai
// SPDX-License-Identifier: GPL-3.0-only

use prost::{Enumeration, Message, UnknownEnumValue};

use crate::identity::{ReleaseRef, TypeRef};
use crate::skill::WalkTarget;
pub use onboard_task_api::choice::{ChoiceAuthority, ChoiceContract};

/// A verified Boolean target for the bounded Robot Control HoldAndEnable action.
pub const HOLD_AND_ENABLE_SCOPE: &str = "device_hold_and_enable";
/// A verified three-phase Walk plan on one original Control activation.
pub const WALK_PLAN_SCOPE: &str = "device_walk_plan";
/// A verified affirmative target for the transition selected by the Control mode.
pub const POSTURE_TRANSITION_SCOPE: &str = "device_posture_transition";

/// An immutable release declares its contracts, entries, and implementation dependencies.
#[derive(Clone, PartialEq, Message)]
pub struct LibraryRelease {
    #[prost(string, tag = "1")]
    pub publisher: String,
    #[prost(string, tag = "2")]
    pub library: String,
    #[prost(string, tag = "3")]
    pub version: String,
    #[prost(message, repeated, tag = "4")]
    pub contracts: Vec<SkillContract>,
    #[prost(message, repeated, tag = "5")]
    pub entries: Vec<VerifiedEntry>,
    #[prost(message, repeated, tag = "6")]
    pub dependencies: Vec<ReleaseRef>,
}

#[derive(Clone, PartialEq, Message)]
pub struct SkillContract {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(string, tag = "2")]
    pub version: String,
    #[prost(message, optional, tag = "3")]
    pub target_type: Option<TypeRef>,
    #[prost(message, optional, tag = "4")]
    pub observation_type: Option<TypeRef>,
    #[prost(message, repeated, tag = "5")]
    pub results: Vec<ResultSlot>,
    #[prost(string, tag = "6")]
    pub role: String,
    #[prost(uint64, tag = "7")]
    pub max_sample_age_ms: u64,
    #[prost(uint64, tag = "8")]
    pub max_runtime_ms: u64,
    #[prost(string, tag = "9")]
    pub applicable_scenario: String,
    #[prost(string, tag = "10")]
    pub predispatch_information: String,
    #[prost(string, tag = "11")]
    pub exit_condition: String,
    #[prost(message, optional, tag = "12")]
    pub choice: Option<ChoiceContract>,
    #[prost(message, optional, tag = "13")]
    pub walk_plan: Option<WalkPlan>,
}

/// The verified initial hold, motion and terminal stop phases on one grid.
#[derive(Clone, PartialEq, Message)]
pub struct WalkPlan {
    #[prost(message, optional, tag = "1")]
    pub target: Option<WalkTarget>,
    #[prost(uint64, tag = "2")]
    pub period_ms: u64,
    #[prost(uint32, tag = "3")]
    pub hold_slots: u32,
    #[prost(uint32, tag = "4")]
    pub walk_slots: u32,
    #[prost(uint32, tag = "5")]
    pub stop_slots: u32,
    #[prost(uint32, tag = "6")]
    pub settling_slots: u32,
}

#[derive(Clone, PartialEq, Message)]
pub struct ResultSlot {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(message, optional, tag = "2")]
    pub value_type: Option<TypeRef>,
    #[prost(string, tag = "3")]
    pub effect: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct SkillEntry {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(string, tag = "2")]
    pub contract_id: String,
    #[prost(bytes = "vec", tag = "3")]
    pub contract_sha256: Vec<u8>,
    #[prost(bytes = "vec", tag = "4")]
    pub artifact_sha256: Vec<u8>,
    #[prost(string, tag = "5")]
    pub load_abi: String,
    #[prost(string, tag = "6")]
    pub target_abi: String,
    #[prost(string, tag = "7")]
    pub operating_scope: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct VerifiedEntry {
    #[prost(message, optional, tag = "1")]
    pub entry: Option<SkillEntry>,
    #[prost(bytes = "vec", tag = "2")]
    pub entry_sha256: Vec<u8>,
    #[prost(bytes = "vec", tag = "3")]
    pub verification_report_sha256: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
pub struct VerificationReport {
    #[prost(bytes = "vec", tag = "1")]
    pub entry_sha256: Vec<u8>,
    #[prost(string, tag = "2")]
    pub verification_scope: String,
    #[prost(bytes = "vec", tag = "3")]
    pub test_evidence_sha256: Vec<u8>,
    #[prost(bool, tag = "4")]
    pub passed: bool,
    /// Approved use of a verified Walk or posture-transition entry.
    #[prost(enumeration = "MotionPurpose", optional, tag = "5")]
    pub motion_purpose: Option<i32>,
}

/// The purpose of the approval bound to the report's evidence and entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enumeration)]
#[repr(i32)]
pub enum MotionPurpose {
    ColdValidation = 1,
    BoundedSimulationExecution = 2,
    QualifiedEffect = 3,
}

impl VerificationReport {
    /// Preserves an absent purpose and rejects unrecognized encoded values.
    pub fn checked_motion_purpose(&self) -> Result<Option<MotionPurpose>, UnknownEnumValue> {
        self.motion_purpose.map(MotionPurpose::try_from).transpose()
    }
}
