// Copyright 2023 Greptime Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Model-based tests of the region role state machine.
//!
//! The reference model in this module specifies the decision layer of [`super`]: the
//! [`next_state`] table, the staging partition info, the end-of-staging session and the start of
//! a downgrade. The system under test is a real [`MitoRegion`] over a real [`ManifestContext`],
//! so every transition it takes comes from production code. A step of the model and a step of
//! the system must agree on the state, on the staging info and on what the call returned.
//!
//! Some decisions are inputs of the state machine rather than transitions: the result of the end
//! commit, the Leader lease, the promotion fence's downgrade mark and whether the task that ends
//! staging still runs. The actions below drive them one at a time, so a trace can interleave a
//! role change into the middle of an end of staging, which is where a lost update would hide.
//!
//! Two production calls are not atomic (a role change sets the state, then clears the staging
//! info; `finish_entering_staging` publishes the info, then CAS, then rolls back). `RoleCasOnly`
//! and `RoleClearOnly`, `PublishInfo` and `FinishCas` run the two halves in that order, so the
//! traces also cover the windows a concurrent reader can see. `role_state_mbt_splits_match_production`
//! checks that a split call and the production call agree.
//!
//! `artifacts/region-role-mbt/MODEL.md` maps the model onto the code and lists the properties.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use common_datasource::compression::CompressionType;
use proptest::prelude::*;
use proptest::test_runner::{
    Config, FileFailurePersistence, RngAlgorithm, TestCaseError, TestRng, TestRunner,
};
use store_api::logstore::provider::Provider;
use store_api::metadata::RegionMetadataRef;
use store_api::region_engine::{RegionRole, SettableRegionRoleState};
use store_api::region_request::StagingPartitionDirective;
use store_api::storage::RegionId;

use super::{
    ManifestContext, ManifestStats, MitoRegion, RegionLeaderState, RegionRoleState, RegionStats,
    RoleTransition, StagingPartitionInfo, next_state,
};
use crate::error::{Error, ManifestVersionConflictSnafu, RegionLeaseExpiredSnafu, UnexpectedSnafu};
use crate::lease::NodeLease;
use crate::manifest::manager::{RegionManifestManager, RegionManifestOptions};
use crate::sst::FormatType;
use crate::test_util::new_noop_file_purger;
use crate::test_util::scheduler_util::SchedulerEnv;
use crate::test_util::version_util::VersionControlBuilder;
use crate::time_provider::StdTimeProvider;

fn writable() -> RegionRoleState {
    RegionRoleState::Leader(RegionLeaderState::Writable)
}

fn entering() -> RegionRoleState {
    RegionRoleState::Leader(RegionLeaderState::EnteringStaging)
}

fn staging() -> RegionRoleState {
    RegionRoleState::Leader(RegionLeaderState::Staging)
}

fn ending() -> RegionRoleState {
    RegionRoleState::Leader(RegionLeaderState::EndingStaging)
}

fn downgrading() -> RegionRoleState {
    RegionRoleState::Leader(RegionLeaderState::Downgrading)
}

fn is_leader(state: RegionRoleState) -> bool {
    matches!(state, RegionRoleState::Leader(_))
}

fn staging_info() -> StagingPartitionInfo {
    StagingPartitionInfo::from_partition_directive(StagingPartitionDirective::RejectAllWrites)
}

// ---------------------------------------------------------------------------------------------
// System under test
// ---------------------------------------------------------------------------------------------

/// A real region whose role state the actions drive.
struct Subj {
    region: MitoRegion,
    lease: Arc<NodeLease>,
    lease_enabled: bool,
    /// The clock the Leader lease is read at while it is live.
    clock_base: Instant,
}

impl Subj {
    async fn new(env: &SchedulerEnv, lease_enabled: bool, tag: &str) -> Subj {
        let lease = Arc::new(NodeLease::default());
        if lease_enabled {
            lease.enable();
        }
        // Reading the clock first puts `clock_base` after the deadline epoch, so the lease
        // deadline and the frozen clock share one origin.
        let _ = lease.now();
        let clock_base = Instant::now();
        lease.freeze_clock(clock_base);

        let version_control = Arc::new(VersionControlBuilder::new().build());
        let metadata: RegionMetadataRef = version_control.current().version.metadata.clone();
        let manager = RegionManifestManager::new(
            metadata.clone(),
            0,
            RegionManifestOptions {
                file_metadata_interner: Default::default(),
                manifest_dir: format!("role_state_mbt/{tag}"),
                object_store: env.access_layer.object_store().clone(),
                compress_type: CompressionType::Uncompressed,
                checkpoint_distance: 10,
                remove_file_options: Default::default(),
                manifest_cache: None,
                conditional_publication: false,
            },
            FormatType::PrimaryKey,
            false,
            &Default::default(),
        )
        .await
        .unwrap();

        let manifest_ctx = Arc::new(ManifestContext::new(
            manager,
            writable(),
            None,
            lease.clone(),
        ));
        manifest_ctx
            .leader_deadline
            .extend(clock_base + Duration::from_secs(3600));

        let region = MitoRegion {
            region_id: metadata.region_id,
            compaction_state: Default::default(),
            version_control,
            access_layer: env.access_layer.clone(),
            manifest_ctx,
            file_purger: new_noop_file_purger(),
            provider: Provider::noop_provider(),
            last_flush_millis: Default::default(),
            last_schedule_compaction_millis: Default::default(),
            time_provider: Arc::new(StdTimeProvider),
            topic_latest_entry_id: Default::default(),
            region_stats: RegionStats::new(),
            stats: ManifestStats::default(),
        };

        Subj {
            region,
            lease,
            lease_enabled,
            clock_base,
        }
    }

    /// Returns the region to the state every sequence starts from.
    fn reset(&self) {
        let ctx = &self.region.manifest_ctx;
        ctx.state.store(writable());
        ctx.clear_staging_partition_info();
        // A mark older than any end of staging the sequence begins, as no downgrade has begun.
        ctx.promotion_fence.lock().unwrap().downgrade_started_at = Instant::now()
            .checked_sub(Duration::from_secs(3600))
            .unwrap();
        self.lease.freeze_clock(self.clock_base);
    }

    fn state(&self) -> RegionRoleState {
        self.region.state()
    }

    fn info(&self) -> bool {
        self.region.manifest_ctx.staging_partition_info().is_some()
    }

    /// The real predicate of the region, not a model of it.
    fn in_staging_session(&self) -> bool {
        self.region.in_staging_session()
    }

    fn freeze_lease(&self, expired: bool) {
        let at = if expired {
            self.clock_base + Duration::from_secs(7200)
        } else {
            self.clock_base
        };
        self.lease.freeze_clock(at);
    }

    /// Enters staging through the publishing workflow the worker runs.
    fn enter_staging(&self) {
        self.region.set_entering_staging().unwrap();
        self.region.finish_entering_staging(staging_info()).unwrap();
    }
}

// ---------------------------------------------------------------------------------------------
// Actions
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CommitOutcome {
    /// The staged actions are committed as the next manifest version.
    Committed,
    /// Another writer advanced the manifest.
    VersionConflict,
    /// The Leader lease expired before the commit.
    LeaseExpired,
    /// Any other failure, such as a storage error.
    Failed,
}

impl CommitOutcome {
    fn to_result(self) -> Result<(), Error> {
        match self {
            CommitOutcome::Committed => Ok(()),
            CommitOutcome::VersionConflict => ManifestVersionConflictSnafu {
                version: 1u64,
                manifest_dir: "role_state_mbt/",
                reason: "model-based test",
            }
            .fail(),
            CommitOutcome::LeaseExpired => RegionLeaseExpiredSnafu {
                region_id: RegionId::new(1024, 0),
            }
            .fail(),
            CommitOutcome::Failed => UnexpectedSnafu {
                reason: "model-based test",
            }
            .fail(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LeaseMark {
    Live,
    Expired,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DdlAction {
    /// Writable -> Altering.
    SetAltering,
    /// Writable -> Truncating.
    SetTruncating,
    /// Writable -> Editing.
    SetEditing,
    /// Editing -> Writable.
    RecoverEditing,
    /// Altering -> Writable.
    RecoverAltering,
    /// Truncating -> Writable.
    RecoverTruncating,
}

impl DdlAction {
    /// Returns the state the CAS expects and the state it sets.
    fn cas(self) -> (RegionRoleState, RegionRoleState) {
        let leader = RegionRoleState::Leader;
        match self {
            DdlAction::SetAltering => (writable(), leader(RegionLeaderState::Altering)),
            DdlAction::SetTruncating => (writable(), leader(RegionLeaderState::Truncating)),
            DdlAction::SetEditing => (writable(), leader(RegionLeaderState::Editing)),
            DdlAction::RecoverEditing => (leader(RegionLeaderState::Editing), writable()),
            DdlAction::RecoverAltering => (leader(RegionLeaderState::Altering), writable()),
            DdlAction::RecoverTruncating => (leader(RegionLeaderState::Truncating), writable()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Action {
    /// `MitoRegion::set_role` with one of the four roles.
    SetRole(RegionRole),
    /// The CAS half of `set_role`, leaving its clear for [`Action::RoleClearOnly`].
    RoleCasOnly(RegionRole),
    /// The clear half of `set_role`.
    RoleClearOnly,
    /// `ManifestContext::clear_staging_partition_info` alone.
    ClearInfo,
    /// The publish half of `MitoRegion::finish_entering_staging`.
    PublishInfo,
    /// The CAS and rollback half of `MitoRegion::finish_entering_staging`.
    FinishCas,
    /// The whole `MitoRegion::finish_entering_staging`.
    FinishEnteringStaging,
    /// `MitoRegion::set_entering_staging`.
    SetEnteringStaging,
    /// `ManifestContext::begin_ending_staging`.
    BeginEndingStaging,
    /// The end commit returns.
    EndCommit(CommitOutcome),
    /// `ManifestContext::leave_ending_staging`.
    LeaveEndingStaging,
    /// `ManifestContext::begin_downgrade`.
    BeginDowngrade,
    /// The task that would leave ending staging is dropped.
    CancelEndOwner,
    /// A write admitted by the staging session.
    WriteStaged(u64),
    /// Another node becomes the leader and persists its own value.
    ForeignStore(u64),
    /// The Leader lease of this node is renewed or expires.
    SetLease(LeaseMark),
    /// `MitoRegion::exit_staging`.
    ExitStaging,
    /// A DDL CAS.
    Ddl(DdlAction),
}

impl Action {
    fn name(self) -> &'static str {
        match self {
            Action::SetRole(RegionRole::Follower) => "set_role(Follower)",
            Action::SetRole(RegionRole::Leader) => "set_role(Leader)",
            Action::SetRole(RegionRole::StagingLeader) => "set_role(StagingLeader)",
            Action::SetRole(RegionRole::DowngradingLeader) => "set_role(DowngradingLeader)",
            Action::RoleCasOnly(_) => "role_cas_only",
            Action::RoleClearOnly => "role_clear_only",
            Action::ClearInfo => "clear_info",
            Action::PublishInfo => "publish_info",
            Action::FinishCas => "finish_cas",
            Action::FinishEnteringStaging => "finish_entering_staging",
            Action::SetEnteringStaging => "set_entering_staging",
            Action::BeginEndingStaging => "begin_ending_staging",
            Action::EndCommit(_) => "end_commit",
            Action::LeaveEndingStaging => "leave_ending_staging",
            Action::BeginDowngrade => "begin_downgrade",
            Action::CancelEndOwner => "cancel_end_owner",
            Action::WriteStaged(_) => "write_staged",
            Action::ForeignStore(_) => "foreign_store",
            Action::SetLease(_) => "set_lease",
            Action::ExitStaging => "exit_staging",
            Action::Ddl(_) => "ddl",
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Reference model
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Owner {
    Alive,
    Cancelled,
}

#[derive(Debug, Clone, Copy)]
struct EndSession {
    started_tick: u64,
    started_at: Instant,
    commit: Option<CommitOutcome>,
    owner: Owner,
}

#[derive(Debug, Clone, Copy)]
struct StagedWrite {
    session: Option<u64>,
    value: u64,
}

#[derive(Debug, Clone, Copy)]
struct ForeignStore {
    session: u64,
    value: u64,
}

/// The reference model of the decision layer.
///
/// `state`, `info`, `lease_live` and the leave decision are the specification. `end`, `staged`,
/// `foreign` and the owner record what the environment did, so the harness keeps them current
/// after a divergence and still drives the same trace.
#[derive(Debug)]
struct Model {
    state: RegionRoleState,
    info: bool,
    tick: u64,
    end: Option<EndSession>,
    downgrade_tick: Option<u64>,
    lease_live: bool,
    lease_enabled: bool,
    staged: Option<StagedWrite>,
    foreign: Option<ForeignStore>,
}

impl Model {
    fn new(lease_enabled: bool) -> Model {
        Model {
            state: writable(),
            info: false,
            tick: 0,
            end: None,
            downgrade_tick: None,
            lease_live: true,
            lease_enabled,
            staged: None,
            foreign: None,
        }
    }

    /// The staging session of the region, as `MitoRegion::in_staging_session` defines it.
    fn in_staging_session(&self) -> bool {
        self.state.in_staging_session()
            || (self.state == RegionRoleState::Leader(RegionLeaderState::Editing) && self.info)
    }

    /// The state `leave_ending_staging` picks for `commit`, after an end of staging begun at
    /// `started_tick`, in the order the production priority list gives.
    fn leave_decision(&self, started_tick: u64, commit: CommitOutcome) -> RegionRoleState {
        match commit {
            CommitOutcome::VersionConflict | CommitOutcome::LeaseExpired => {
                RegionRoleState::Follower
            }
            _ if self.downgrade_tick.is_some_and(|tick| tick > started_tick) => downgrading(),
            _ if self.lease_enabled && !self.lease_live => RegionRoleState::Follower,
            CommitOutcome::Committed => writable(),
            CommitOutcome::Failed => staging(),
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Violations
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
enum Violation {
    StateMismatch {
        step: usize,
        action: &'static str,
        model: RegionRoleState,
        sut: RegionRoleState,
    },
    InfoMismatch {
        step: usize,
        action: &'static str,
        model: bool,
        sut: bool,
    },
    ReturnMismatch {
        step: usize,
        action: &'static str,
        model: String,
        sut: String,
    },
    SessionPredicateMismatch {
        step: usize,
        action: &'static str,
        model: bool,
        sut: bool,
    },
    /// A cleanup point completed while the staging info stayed published.
    CleanupPointLeaksInfo { step: usize, point: &'static str },
    /// `Follower` must be outside the staging session, which the real predicate must report.
    FollowerInStagingSession { step: usize, action: &'static str },
    /// No direct role change may move a region out of `EndingStaging`.
    EndingStagingAcceptedRoleChange {
        step: usize,
        role: RegionRole,
        after: RegionRoleState,
    },
    /// An end of staging whose owner runs and whose commit returned must leave it.
    LivenessStuckInEnding { step: usize },
    /// A region that left for another leader resumed as a leader while the other value is the
    /// one the manifest holds.
    SafetyStaleOwnerResumed { step: usize, foreign: u64 },
    /// The staged write of the end session is overwritten by the value another node persisted.
    SuccessfulWriteOverwritten {
        step: usize,
        staged: u64,
        foreign: u64,
    },
}

impl Violation {
    fn diverges(&self) -> bool {
        matches!(
            self,
            Violation::StateMismatch { .. }
                | Violation::InfoMismatch { .. }
                | Violation::ReturnMismatch { .. }
                | Violation::SessionPredicateMismatch { .. }
        )
    }
}

#[derive(Debug, Default)]
struct Report {
    violations: Vec<Violation>,
    applied: Vec<&'static str>,
    skipped: Vec<(&'static str, &'static str)>,
    diverged_at: Option<usize>,
    seen_w1: bool,
    seen_w2: bool,
    seen_expired_leave: bool,
}

impl Report {
    fn push(&mut self, violation: Violation) {
        self.violations.push(violation);
    }

    fn diverged(&self) -> bool {
        self.diverged_at.is_some()
    }

    fn skip(&mut self, action: Action, reason: &'static str) {
        self.skipped.push((action.name(), reason));
    }

    fn clean(&self) -> bool {
        self.violations.is_empty()
    }

    fn message(&self, actions: &[Action]) -> String {
        let mut out = String::from("role state model-based test failed\n");
        for violation in &self.violations {
            out.push_str(&format!("  - {violation:?}\n"));
        }
        out.push_str(&format!("  actions: {actions:?}\n"));
        out.push_str(&format!(
            "  applied: {:?}\n  skipped: {:?}\n",
            self.applied, self.skipped
        ));
        out
    }
}

// ---------------------------------------------------------------------------------------------
// Mutations of the test-local wrapper
// ---------------------------------------------------------------------------------------------

/// A deliberate defect of the test-local wrapper, never of the production transition table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mutation {
    None,
    /// A role change to Follower out of `EndingStaging` is accepted instead of refused.
    EndingStagingAcceptsFollower,
    /// A role change clears no staging info.
    SkipClearOnRoleChange,
    /// A late `finish_entering_staging` leaves the published info behind.
    SkipFinishRollback,
}

fn sut_role_cas(
    subj: &Subj,
    role: RegionRole,
    accept_late_follower: bool,
) -> Option<RegionRoleState> {
    let ctx: &ManifestContext = &subj.region.manifest_ctx;
    ctx.state
        .fetch_update(|current| {
            if accept_late_follower && role == RegionRole::Follower && current == ending() {
                return Some(RegionRoleState::Follower);
            }
            match next_state(current, role) {
                RoleTransition::To(next) => Some(next),
                RoleTransition::Keep | RoleTransition::Refuse => None,
            }
        })
        .ok()
}

fn sut_set_role(subj: &Subj, role: RegionRole, mutation: Mutation) -> Option<RegionRoleState> {
    if mutation == Mutation::None {
        return subj.region.set_role(role);
    }
    let previous = sut_role_cas(
        subj,
        role,
        mutation == Mutation::EndingStagingAcceptsFollower,
    )?;
    if mutation != Mutation::SkipClearOnRoleChange
        && (previous == staging() || role == RegionRole::Follower)
    {
        subj.region.manifest_ctx.clear_staging_partition_info();
    }
    Some(previous)
}

fn sut_publish_info(subj: &Subj) {
    subj.region
        .manifest_ctx
        .set_staging_partition_info(staging_info());
}

fn sut_finish_cas(subj: &Subj, mutation: Mutation) -> bool {
    let ok = subj
        .region
        .compare_exchange_state(RegionLeaderState::EnteringStaging, staging())
        .is_ok();
    if !ok && mutation != Mutation::SkipFinishRollback {
        subj.region.manifest_ctx.clear_staging_partition_info();
    }
    ok
}

fn sut_finish_entering_staging(subj: &Subj, mutation: Mutation) -> bool {
    match mutation {
        Mutation::SkipFinishRollback => {
            sut_publish_info(subj);
            sut_finish_cas(subj, mutation)
        }
        _ => subj.region.finish_entering_staging(staging_info()).is_ok(),
    }
}

// ---------------------------------------------------------------------------------------------
// The harness
// ---------------------------------------------------------------------------------------------

fn run_sequence(subj: &Subj, actions: &[Action], mutation: Mutation) -> Report {
    subj.reset();
    run_sequence_from(subj, actions, mutation, Model::new(subj.lease_enabled))
}

/// Runs a sequence from the state the region is in, for probes that set the state themselves.
fn run_sequence_at(subj: &Subj, actions: &[Action], mutation: Mutation) -> Report {
    let mut model = Model::new(subj.lease_enabled);
    model.state = subj.state();
    model.info = subj.info();
    run_sequence_from(subj, actions, mutation, model)
}

fn run_sequence_from(
    subj: &Subj,
    actions: &[Action],
    mutation: Mutation,
    mut model: Model,
) -> Report {
    let mut report = Report::default();
    // The clear half of a role change that has not run yet, with the role it belongs to.
    let mut deferred_clear: Option<RegionRole> = None;

    for (step, action) in actions.iter().copied().enumerate() {
        let before = subj.state();
        let violations_before = report.violations.len();
        if action != Action::RoleClearOnly {
            deferred_clear = None;
        }
        let compared = !report.diverged();
        let mut cleanup: Option<&'static str> = None;

        match action {
            Action::SetRole(role) => {
                let sut = sut_set_role(subj, role, mutation);
                if compared {
                    let current = model.state;
                    let expected = match next_state(current, role) {
                        RoleTransition::To(next) => {
                            model.state = next;
                            if current == staging() || role == RegionRole::Follower {
                                model.info = false;
                            }
                            Some(current)
                        }
                        RoleTransition::Keep | RoleTransition::Refuse => None,
                    };
                    if sut != expected {
                        report.push(Violation::ReturnMismatch {
                            step,
                            action: action.name(),
                            model: format!("{expected:?}"),
                            sut: format!("{sut:?}"),
                        });
                    }
                }
                if sut.is_some() {
                    if role == RegionRole::Follower {
                        cleanup = Some("set_role(Follower)");
                    } else if sut == Some(staging()) {
                        cleanup = Some("set_role from Staging");
                    }
                }
            }
            Action::RoleCasOnly(role) => {
                let sut = sut_role_cas(subj, role, false);
                if compared {
                    let current = model.state;
                    let expected = match next_state(current, role) {
                        RoleTransition::To(next) => {
                            model.state = next;
                            Some(current)
                        }
                        RoleTransition::Keep | RoleTransition::Refuse => None,
                    };
                    if sut != expected {
                        report.push(Violation::ReturnMismatch {
                            step,
                            action: action.name(),
                            model: format!("{expected:?}"),
                            sut: format!("{sut:?}"),
                        });
                    }
                }
                deferred_clear = match sut {
                    Some(previous) if previous == staging() || role == RegionRole::Follower => {
                        Some(role)
                    }
                    _ => None,
                };
            }
            Action::RoleClearOnly => {
                if deferred_clear.is_none() {
                    report.skip(action, "no role change waits for its clear");
                    continue;
                }
                subj.region.manifest_ctx.clear_staging_partition_info();
                deferred_clear = None;
                if compared {
                    model.info = false;
                }
                cleanup = Some("role change clear half");
            }
            Action::ClearInfo => {
                if subj.state() == staging() || subj.state() == ending() {
                    report.skip(action, "the staging session is open");
                    continue;
                }
                subj.region.manifest_ctx.clear_staging_partition_info();
                if compared {
                    model.info = false;
                }
                cleanup = Some("clear_info");
            }
            Action::PublishInfo => {
                if subj.info() {
                    report.skip(action, "the staging info is still published");
                    continue;
                }
                sut_publish_info(subj);
                if compared {
                    model.info = true;
                }
            }
            Action::FinishEnteringStaging => {
                if subj.info() {
                    report.skip(action, "the staging info is still published");
                    continue;
                }
                let ok = sut_finish_entering_staging(subj, mutation);
                if compared {
                    let expected = if model.state == entering() {
                        model.state = staging();
                        model.info = true;
                        true
                    } else {
                        model.info = false;
                        false
                    };
                    if ok != expected {
                        report.push(Violation::ReturnMismatch {
                            step,
                            action: action.name(),
                            model: format!("{expected}"),
                            sut: format!("{ok}"),
                        });
                    }
                }
                if !ok {
                    cleanup = Some("finish_entering_staging rollback");
                }
            }
            Action::FinishCas => {
                if !subj.info() && subj.state() == entering() {
                    report.skip(action, "the publish half has not run");
                    continue;
                }
                let ok = sut_finish_cas(subj, mutation);
                if compared {
                    let expected = if model.state == entering() {
                        model.state = staging();
                        true
                    } else {
                        model.info = false;
                        false
                    };
                    if ok != expected {
                        report.push(Violation::ReturnMismatch {
                            step,
                            action: action.name(),
                            model: format!("{expected}"),
                            sut: format!("{ok}"),
                        });
                    }
                }
                if !ok {
                    cleanup = Some("finish_cas rollback");
                }
            }
            Action::SetEnteringStaging => {
                let ok = subj.region.set_entering_staging().is_ok();
                if compared {
                    let expected = if model.state == writable() {
                        model.state = entering();
                        true
                    } else {
                        false
                    };
                    if ok != expected {
                        report.push(Violation::ReturnMismatch {
                            step,
                            action: action.name(),
                            model: format!("{expected}"),
                            sut: format!("{ok}"),
                        });
                    }
                }
            }
            Action::BeginEndingStaging => {
                if subj.state() != staging() {
                    report.skip(action, "only a staging region begins to end it");
                    continue;
                }
                let started = subj
                    .region
                    .manifest_ctx
                    .begin_ending_staging(subj.region.region_id);
                let ok = started.is_ok();
                model.tick += 1;
                if let Ok(started_at) = started {
                    model.end = Some(EndSession {
                        started_tick: model.tick,
                        started_at,
                        commit: None,
                        owner: Owner::Alive,
                    });
                }
                if compared {
                    let expected = if model.state == staging() {
                        model.state = ending();
                        true
                    } else {
                        false
                    };
                    if ok != expected {
                        report.push(Violation::ReturnMismatch {
                            step,
                            action: action.name(),
                            model: format!("{expected}"),
                            sut: format!("{ok}"),
                        });
                    }
                }
            }
            Action::EndCommit(outcome) => {
                let Some(end) = model.end.as_mut() else {
                    report.skip(action, "no end of staging is running");
                    continue;
                };
                if end.commit.is_some() {
                    report.skip(action, "the end commit returned once");
                    continue;
                }
                end.commit = Some(outcome);
            }
            Action::LeaveEndingStaging => {
                let Some(end) = model.end else {
                    report.skip(action, "no end of staging is running");
                    continue;
                };
                let Some(commit) = end.commit else {
                    report.skip(action, "the end commit has not returned");
                    continue;
                };
                if end.owner == Owner::Cancelled {
                    report.skip(action, "the task that would leave was dropped");
                    continue;
                }
                if model.lease_enabled && !model.lease_live {
                    report.seen_expired_leave = true;
                }
                let result = commit.to_result();
                let sut = subj.region.manifest_ctx.leave_ending_staging(
                    subj.region.region_id,
                    end.started_at,
                    &result,
                );
                model.end = None;
                if compared {
                    let expected = model.leave_decision(end.started_tick, commit);
                    model.state = expected;
                    if expected != staging() {
                        model.info = false;
                    }
                    if sut != expected {
                        report.push(Violation::ReturnMismatch {
                            step,
                            action: action.name(),
                            model: format!("{expected:?}"),
                            sut: format!("{sut:?}"),
                        });
                    }
                }
                if sut != staging() {
                    cleanup = Some("leave_ending_staging");
                }
                if sut == ending() {
                    report.push(Violation::LivenessStuckInEnding { step });
                }
                check_safety(&mut report, step, &model, end, sut);
            }
            Action::BeginDowngrade => {
                subj.region
                    .manifest_ctx
                    .begin_downgrade(subj.region.region_id);
                model.tick += 1;
                model.downgrade_tick = Some(model.tick);
                if compared {
                    let current = model.state;
                    if let RoleTransition::To(next) =
                        next_state(current, RegionRole::DowngradingLeader)
                    {
                        model.state = next;
                        if current == staging() {
                            model.info = false;
                        }
                    }
                }
            }
            Action::CancelEndOwner => {
                let Some(end) = model.end.as_mut() else {
                    report.skip(action, "no end of staging is running");
                    continue;
                };
                end.owner = Owner::Cancelled;
            }
            Action::WriteStaged(value) => {
                if !subj.in_staging_session() {
                    report.skip(action, "the region admits no staged write");
                    continue;
                }
                model.staged = Some(StagedWrite {
                    session: model.end.map(|end| end.started_tick),
                    value,
                });
            }
            Action::ForeignStore(value) => {
                if subj.state() != RegionRoleState::Follower {
                    report.skip(action, "this node is the leader");
                    continue;
                }
                if let Some(end) = model.end
                    && model.foreign.is_none()
                {
                    model.foreign = Some(ForeignStore {
                        session: end.started_tick,
                        value,
                    });
                }
            }
            Action::SetLease(mark) => {
                if !subj.lease_enabled {
                    report.skip(action, "the node lease is disabled");
                    continue;
                }
                subj.freeze_lease(mark == LeaseMark::Expired);
                model.lease_live = mark == LeaseMark::Live;
            }
            Action::ExitStaging => {
                let ok = subj.region.exit_staging().is_ok();
                if compared {
                    let expected = if model.state == staging() {
                        model.state = writable();
                        model.info = false;
                        true
                    } else {
                        false
                    };
                    if ok != expected {
                        report.push(Violation::ReturnMismatch {
                            step,
                            action: action.name(),
                            model: format!("{expected}"),
                            sut: format!("{ok}"),
                        });
                    }
                }
                if ok {
                    cleanup = Some("exit_staging");
                }
            }
            Action::Ddl(ddl) => {
                let (expect, target) = ddl.cas();
                let before = subj.state();
                let ok = match ddl {
                    DdlAction::SetAltering => subj.region.set_altering().is_ok(),
                    DdlAction::SetTruncating => subj.region.set_truncating().is_ok(),
                    DdlAction::SetEditing => {
                        subj.region.set_editing(RegionLeaderState::Writable).is_ok()
                    }
                    DdlAction::RecoverEditing => {
                        subj.region
                            .switch_state_to_writable(RegionLeaderState::Editing);
                        before == expect && subj.state() == target
                    }
                    DdlAction::RecoverAltering => {
                        subj.region
                            .switch_state_to_writable(RegionLeaderState::Altering);
                        before == expect && subj.state() == target
                    }
                    DdlAction::RecoverTruncating => {
                        subj.region
                            .switch_state_to_writable(RegionLeaderState::Truncating);
                        before == expect && subj.state() == target
                    }
                };
                if compared {
                    let expected = if model.state == expect {
                        model.state = target;
                        true
                    } else {
                        false
                    };
                    if ok != expected {
                        report.push(Violation::ReturnMismatch {
                            step,
                            action: action.name(),
                            model: format!("{expected}"),
                            sut: format!("{ok}"),
                        });
                    }
                }
            }
        }

        report.applied.push(action.name());

        // --- properties that do not read the model ---

        let after = subj.state();
        if let Some(point) = cleanup
            && subj.info()
        {
            report.push(Violation::CleanupPointLeaksInfo { step, point });
        }
        if after == RegionRoleState::Follower && subj.in_staging_session() {
            report.push(Violation::FollowerInStagingSession {
                step,
                action: action.name(),
            });
        }
        if let Action::SetRole(role) = action
            && before == ending()
            && after != ending()
        {
            report.push(Violation::EndingStagingAcceptedRoleChange { step, role, after });
        }
        if after == entering() && subj.info() {
            report.seen_w1 = true;
        }
        if after == RegionRoleState::Follower && subj.info() {
            report.seen_w2 = true;
        }

        // --- the model and the system agree ---

        if compared {
            if model.state != after {
                report.push(Violation::StateMismatch {
                    step,
                    action: action.name(),
                    model: model.state,
                    sut: after,
                });
            }
            if model.info != subj.info() {
                report.push(Violation::InfoMismatch {
                    step,
                    action: action.name(),
                    model: model.info,
                    sut: subj.info(),
                });
            }
            if model.in_staging_session() != subj.in_staging_session() {
                report.push(Violation::SessionPredicateMismatch {
                    step,
                    action: action.name(),
                    model: model.in_staging_session(),
                    sut: subj.in_staging_session(),
                });
            }
        }
        if report.violations[violations_before..]
            .iter()
            .any(Violation::diverges)
        {
            report.diverged_at.get_or_insert(step);
        }
    }

    report
}

fn check_safety(
    report: &mut Report,
    step: usize,
    model: &Model,
    end: EndSession,
    after: RegionRoleState,
) {
    let Some(foreign) = model.foreign else {
        return;
    };
    if foreign.session != end.started_tick || !is_leader(after) {
        return;
    }
    report.push(Violation::SafetyStaleOwnerResumed {
        step,
        foreign: foreign.value,
    });
    if let Some(staged) = model.staged
        && staged.session == Some(end.started_tick)
        && staged.value != foreign.value
    {
        report.push(Violation::SuccessfulWriteOverwritten {
            step,
            staged: staged.value,
            foreign: foreign.value,
        });
    }
}

// ---------------------------------------------------------------------------------------------
// Strategies and reports over a corpus
// ---------------------------------------------------------------------------------------------

fn role_strategy() -> impl Strategy<Value = RegionRole> {
    prop_oneof![
        Just(RegionRole::Follower),
        Just(RegionRole::Leader),
        Just(RegionRole::StagingLeader),
        Just(RegionRole::DowngradingLeader),
    ]
}

fn commit_strategy() -> impl Strategy<Value = CommitOutcome> {
    prop_oneof![
        Just(CommitOutcome::Committed),
        Just(CommitOutcome::VersionConflict),
        Just(CommitOutcome::LeaseExpired),
        Just(CommitOutcome::Failed),
    ]
}

fn action_strategy() -> impl Strategy<Value = Action> {
    prop_oneof![
        4 => role_strategy().prop_map(Action::SetRole),
        2 => role_strategy().prop_map(Action::RoleCasOnly),
        2 => Just(Action::RoleClearOnly),
        2 => Just(Action::ClearInfo),
        2 => Just(Action::PublishInfo),
        2 => Just(Action::FinishCas),
        2 => Just(Action::FinishEnteringStaging),
        2 => Just(Action::SetEnteringStaging),
        4 => Just(Action::BeginEndingStaging),
        3 => commit_strategy().prop_map(Action::EndCommit),
        4 => Just(Action::LeaveEndingStaging),
        3 => Just(Action::BeginDowngrade),
        2 => Just(Action::CancelEndOwner),
        3 => (0u64..4).prop_map(Action::WriteStaged),
        2 => (0u64..4).prop_map(Action::ForeignStore),
        3 => prop_oneof![Just(LeaseMark::Live), Just(LeaseMark::Expired)]
            .prop_map(Action::SetLease),
        1 => Just(Action::ExitStaging),
        1 => Just(Action::Ddl(DdlAction::SetAltering)),
        1 => Just(Action::Ddl(DdlAction::SetTruncating)),
        1 => Just(Action::Ddl(DdlAction::SetEditing)),
        1 => Just(Action::Ddl(DdlAction::RecoverEditing)),
        1 => Just(Action::Ddl(DdlAction::RecoverAltering)),
        1 => Just(Action::Ddl(DdlAction::RecoverTruncating)),
    ]
}

fn sequence_strategy() -> impl Strategy<Value = Vec<Action>> {
    prop::collection::vec(action_strategy(), 0..40)
}

/// A sequence that enters staging, ends it and then changes the role or the commit state.
fn ending_biassed_strategy() -> impl Strategy<Value = Vec<Action>> {
    let head = (
        Just(Action::SetEnteringStaging),
        Just(Action::PublishInfo),
        Just(Action::FinishCas),
        Just(Action::BeginEndingStaging),
        Just(Action::WriteStaged(1)),
        commit_strategy().prop_map(Action::EndCommit),
    );
    let tail = prop_oneof![
        4 => role_strategy().prop_map(Action::SetRole),
        3 => Just(Action::LeaveEndingStaging),
        3 => (0u64..4).prop_map(Action::ForeignStore),
        1 => Just(Action::BeginDowngrade),
        1 => Just(Action::CancelEndOwner),
        1 => Just(Action::SetLease(LeaseMark::Expired)),
    ];
    (head, prop::collection::vec(tail, 0..12)).prop_map(|(head, tail)| {
        let (entering, publish, finish, begin, write, commit) = head;
        let mut actions = vec![entering, publish, finish, begin, write, commit];
        actions.extend(tail);
        actions
    })
}

/// A sequence that publishes the staging info and then changes the role, so the two windows
/// where the info is published outside a completion point are reached.
fn window_strategy() -> impl Strategy<Value = Vec<Action>> {
    let tail = prop_oneof![
        6 => Just(Action::RoleCasOnly(RegionRole::Follower)),
        2 => Just(Action::RoleCasOnly(RegionRole::Leader)),
        2 => Just(Action::RoleCasOnly(RegionRole::DowngradingLeader)),
        2 => Just(Action::RoleClearOnly),
        2 => Just(Action::SetRole(RegionRole::Follower)),
        1 => Just(Action::ClearInfo),
        1 => Just(Action::FinishCas),
    ];
    (
        Just(Action::SetEnteringStaging),
        Just(Action::PublishInfo),
        prop::collection::vec(tail, 1..8),
    )
        .prop_map(|(enter, publish, tail)| {
            let mut actions = vec![enter, publish];
            actions.extend(tail);
            actions
        })
}

const MBT_SEED: [u8; 32] = [
    0x72, 0x6f, 0x6c, 0x65, 0x2d, 0x73, 0x74, 0x61, 0x74, 0x65, 0x2d, 0x6d, 0x62, 0x74, 0x2d, 0x73,
    0x65, 0x65, 0x64, 0x2d, 0x72, 0x65, 0x67, 0x69, 0x6f, 0x6e, 0x2d, 0x72, 0x6f, 0x6c, 0x65, 0x73,
];

fn seeded(tag: u8) -> [u8; 32] {
    let mut seed = MBT_SEED;
    seed[31] = tag;
    seed
}

#[allow(clippy::print_stderr)]
fn runner(tag: u8, cases: u32) -> TestRunner {
    let seed = seeded(tag);
    eprintln!("role_state_mbt: seed={seed:02x?} cases={cases} algorithm=ChaCha");
    TestRunner::new_with_rng(
        Config {
            cases,
            failure_persistence: Some(Box::new(FileFailurePersistence::Off)),
            ..Config::default()
        },
        TestRng::from_seed(RngAlgorithm::ChaCha, &seed),
    )
}

/// What a corpus covered and which properties it broke.
#[derive(Debug, Default)]
struct Marker {
    applied: BTreeSet<&'static str>,
    violations: Vec<Violation>,
    seen_w1: bool,
    seen_w2: bool,
    seen_expired_leave: bool,
}

impl Marker {
    fn merge(&mut self, report: &Report) {
        for action in &report.applied {
            self.applied.insert(action);
        }
        for violation in &report.violations {
            if !self.violations.contains(violation) {
                self.violations.push(violation.clone());
            }
        }
        self.seen_w1 |= report.seen_w1;
        self.seen_w2 |= report.seen_w2;
        self.seen_expired_leave |= report.seen_expired_leave;
    }

    fn has(&self, kind: impl Fn(&Violation) -> bool) -> bool {
        self.violations.iter().any(kind)
    }

    fn describe(&self) -> String {
        let mut out = String::new();
        for violation in &self.violations {
            out.push_str(&format!("  - {violation:?}\n"));
        }
        out.push_str(&format!("  applied actions: {:?}\n", self.applied));
        out
    }
}

/// Runs the sequences and fails on the first violation, with a shrunk counterexample.
fn run_clean(
    subj: &Subj,
    marker: &RefCell<Marker>,
    tag: u8,
    cases: u32,
    mutation: Mutation,
    strategy: impl Strategy<Value = Vec<Action>>,
) {
    let mut runner = runner(tag, cases);
    runner
        .run(&strategy, |actions| {
            let report = run_sequence(subj, &actions, mutation);
            marker.borrow_mut().merge(&report);
            if report.clean() {
                Ok(())
            } else {
                Err(TestCaseError::fail(report.message(&actions)))
            }
        })
        .unwrap();
}

/// Runs the sequences without failing and returns what the mutation did.
fn collect(
    subj: &Subj,
    tag: u8,
    cases: u32,
    mutation: Mutation,
    strategy: impl Strategy<Value = Vec<Action>>,
) -> Marker {
    let mut runner = runner(tag, cases);
    let marker = RefCell::new(Marker::default());
    runner
        .run(&strategy, |actions| {
            let report = run_sequence(subj, &actions, mutation);
            marker.borrow_mut().merge(&report);
            Ok(())
        })
        .unwrap();
    marker.into_inner()
}

fn collect_one(subj: &Subj, actions: &[Action], mutation: Mutation) -> Marker {
    let mut marker = Marker::default();
    marker.merge(&run_sequence(subj, actions, mutation));
    marker
}

// ---------------------------------------------------------------------------------------------
// Randomized runs of the correct implementation
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn role_state_mbt_lease_disabled() {
    let env = SchedulerEnv::new().await;
    let subj = Subj::new(&env, false, "lease_disabled").await;
    let marker = RefCell::new(Marker::default());
    run_clean(&subj, &marker, 1, 256, Mutation::None, sequence_strategy());
    let marker = marker.into_inner();
    for required in [
        "set_role(Follower)",
        "set_role(Leader)",
        "set_role(DowngradingLeader)",
        "set_entering_staging",
        "publish_info",
        "finish_cas",
        "finish_entering_staging",
        "begin_ending_staging",
        "end_commit",
        "leave_ending_staging",
        "begin_downgrade",
        "cancel_end_owner",
        "write_staged",
        "foreign_store",
        "clear_info",
        "role_cas_only",
        "role_clear_only",
        "exit_staging",
        "ddl",
    ] {
        assert!(
            marker.applied.contains(required),
            "{required} never applied"
        );
    }
}

#[tokio::test]
async fn role_state_mbt_lease_enabled() {
    let env = SchedulerEnv::new().await;
    let subj = Subj::new(&env, true, "lease_enabled").await;
    let marker = RefCell::new(Marker::default());
    run_clean(&subj, &marker, 2, 256, Mutation::None, sequence_strategy());
    run_clean(
        &subj,
        &marker,
        12,
        256,
        Mutation::None,
        ending_biassed_strategy(),
    );
    let marker = marker.into_inner();
    assert!(marker.applied.contains("set_lease"), "{:?}", marker.applied);
    assert!(
        marker.applied.contains("leave_ending_staging"),
        "{:?}",
        marker.applied
    );
    assert!(
        marker.seen_expired_leave,
        "no end of staging left while the Leader lease had expired"
    );
}

/// The staging info may be published while the region is still `EnteringStaging`, and a role
/// change leaves the info published until its clear half runs. Neither window is a violation; a
/// completed cleanup point that keeps the info is.
#[tokio::test]
async fn role_state_mbt_visibility_windows() {
    let env = SchedulerEnv::new().await;
    let subj = Subj::new(&env, false, "visibility").await;
    let marker = RefCell::new(Marker::default());
    run_clean(&subj, &marker, 3, 256, Mutation::None, window_strategy());
    let marker = marker.into_inner();
    assert!(
        marker.seen_w1,
        "the publish-before-Staging window was never reached"
    );
    assert!(
        marker.seen_w2,
        "a Follower that still publishes the info before its clear was never reached"
    );
}

// ---------------------------------------------------------------------------------------------
// Scripted traces
// ---------------------------------------------------------------------------------------------

fn assert_clean(subj: &Subj, actions: &[Action], mutation: Mutation) -> Report {
    let report = run_sequence(subj, actions, mutation);
    assert!(report.clean(), "{}", report.message(actions));
    report
}

fn entering_script() -> Vec<Action> {
    vec![
        Action::SetEnteringStaging,
        Action::PublishInfo,
        Action::FinishCas,
    ]
}

/// Enters staging, begins to end it, stages a write and lets the commit return.
fn ending_script(commit: CommitOutcome) -> Vec<Action> {
    vec![
        Action::SetEnteringStaging,
        Action::PublishInfo,
        Action::FinishCas,
        Action::BeginEndingStaging,
        Action::WriteStaged(1),
        Action::EndCommit(commit),
    ]
}

/// The same, with `action` between the staged write and the commit result.
fn ending_script_with(action: Action, commit: CommitOutcome) -> Vec<Action> {
    vec![
        Action::SetEnteringStaging,
        Action::PublishInfo,
        Action::FinishCas,
        Action::BeginEndingStaging,
        Action::WriteStaged(1),
        action,
        Action::EndCommit(commit),
    ]
}

#[tokio::test]
async fn role_state_mbt_scripts() {
    let env = SchedulerEnv::new().await;
    let subj = Subj::new(&env, false, "scripts").await;

    assert_clean(&subj, &entering_script(), Mutation::None);
    assert_eq!(subj.state(), staging());
    assert!(subj.info());

    for commit in [
        CommitOutcome::Committed,
        CommitOutcome::VersionConflict,
        CommitOutcome::LeaseExpired,
        CommitOutcome::Failed,
    ] {
        let mut actions = ending_script(commit);
        actions.push(Action::LeaveEndingStaging);
        assert_clean(&subj, &actions, Mutation::None);
        let expected = match commit {
            CommitOutcome::Committed => writable(),
            CommitOutcome::Failed => staging(),
            _ => RegionRoleState::Follower,
        };
        assert_eq!(subj.state(), expected, "{commit:?}");
        assert_eq!(subj.info(), commit == CommitOutcome::Failed, "{commit:?}");
    }

    // A downgrade that began while the commit ran wins over a successful commit.
    let mut actions = ending_script_with(Action::BeginDowngrade, CommitOutcome::Committed);
    actions.push(Action::LeaveEndingStaging);
    assert_clean(&subj, &actions, Mutation::None);
    assert_eq!(subj.state(), downgrading());

    // Every role leaves the state and the info of a region that ends staging alone, and the end
    // of staging still leaves it afterwards.
    for role in [
        RegionRole::Follower,
        RegionRole::Leader,
        RegionRole::StagingLeader,
        RegionRole::DowngradingLeader,
    ] {
        let mut actions = ending_script_with(Action::SetRole(role), CommitOutcome::Committed);
        assert_clean(&subj, &actions, Mutation::None);
        assert_eq!(subj.state(), ending(), "{role}");
        assert!(subj.info(), "{role}");

        actions.push(Action::LeaveEndingStaging);
        assert_clean(&subj, &actions, Mutation::None);
        assert_eq!(subj.state(), writable(), "{role}");
    }

    // An end of staging whose owner is gone keeps its state and its info, and the leave action
    // no longer runs.
    let mut actions = ending_script_with(Action::CancelEndOwner, CommitOutcome::Committed);
    actions.push(Action::LeaveEndingStaging);
    let report = assert_clean(&subj, &actions, Mutation::None);
    assert_eq!(subj.state(), ending());
    assert!(subj.info());
    assert!(
        report
            .skipped
            .iter()
            .any(|(action, _)| *action == "leave_ending_staging"),
        "{:?}",
        report.skipped
    );
}

/// The two halves of `set_role` and of `finish_entering_staging` add up to the production call.
#[tokio::test]
async fn role_state_mbt_splits_match_production() {
    let env = SchedulerEnv::new().await;
    let subj = Subj::new(&env, false, "splits").await;

    // set_role: the path out of a staging session.
    subj.reset();
    subj.enter_staging();
    subj.region.set_role(RegionRole::Follower);
    let production = (subj.state(), subj.info());
    subj.reset();
    subj.enter_staging();
    assert_eq!(
        sut_role_cas(&subj, RegionRole::Follower, false),
        Some(staging())
    );
    assert!(subj.info());
    subj.region.manifest_ctx.clear_staging_partition_info();
    assert_eq!(production, (subj.state(), subj.info()));

    // set_role: a change that keeps the info of a writable leader and clears nothing.
    subj.reset();
    subj.region.set_role(RegionRole::Leader);
    let production = (subj.state(), subj.info());
    subj.reset();
    assert_eq!(sut_role_cas(&subj, RegionRole::Leader, false), None);
    assert_eq!(production, (subj.state(), subj.info()));

    // finish_entering_staging: the success path.
    subj.reset();
    subj.enter_staging();
    let production = (subj.state(), subj.info());
    subj.reset();
    subj.region.set_entering_staging().unwrap();
    sut_publish_info(&subj);
    assert!(sut_finish_cas(&subj, Mutation::None));
    assert_eq!(production, (subj.state(), subj.info()));

    // finish_entering_staging: a role change won the race, so the publish lands, the CAS fails
    // and the rollback clears the info again.
    subj.reset();
    subj.region.set_entering_staging().unwrap();
    subj.region.set_role(RegionRole::Follower);
    assert!(subj.region.finish_entering_staging(staging_info()).is_err());
    let production = (subj.state(), subj.info());
    assert_eq!(production, (RegionRoleState::Follower, false));
    subj.reset();
    subj.region.set_entering_staging().unwrap();
    subj.region.set_role(RegionRole::Follower);
    sut_publish_info(&subj);
    assert!(!sut_finish_cas(&subj, Mutation::None));
    assert_eq!(production, (subj.state(), subj.info()));
}

/// `begin_downgrade` raises the fence mark before it tries the role, so an end of staging that
/// began earlier leaves for `Downgrading` even though the role change was refused.
#[tokio::test]
async fn role_state_mbt_downgrade_marks_before_role() {
    let env = SchedulerEnv::new().await;
    let subj = Subj::new(&env, false, "downgrade").await;

    let mut actions = ending_script_with(Action::BeginDowngrade, CommitOutcome::Committed);
    actions.push(Action::LeaveEndingStaging);
    assert_clean(&subj, &actions, Mutation::None);
    assert_eq!(subj.state(), downgrading());

    // The mark alone does not move a region that ends staging.
    subj.reset();
    subj.enter_staging();
    subj.region
        .manifest_ctx
        .begin_ending_staging(subj.region.region_id)
        .unwrap();
    subj.region
        .manifest_ctx
        .begin_downgrade(subj.region.region_id);
    assert_eq!(subj.state(), ending());

    // Without a downgrade the successful commit makes the region writable again.
    subj.reset();
    let mut actions = ending_script(CommitOutcome::Committed);
    actions.push(Action::LeaveEndingStaging);
    assert_clean(&subj, &actions, Mutation::None);
    assert_eq!(subj.state(), writable());
}

/// With the owner of the end gone, no direct action of the decision layer rescues the region.
#[tokio::test]
async fn role_state_mbt_cancelled_owner_has_no_direct_rescue() {
    let env = SchedulerEnv::new().await;
    let subj = Subj::new(&env, false, "cancel_owner").await;

    let probes: Vec<Action> = vec![
        Action::SetRole(RegionRole::Follower),
        Action::SetRole(RegionRole::Leader),
        Action::SetRole(RegionRole::StagingLeader),
        Action::SetRole(RegionRole::DowngradingLeader),
        Action::RoleCasOnly(RegionRole::Follower),
        Action::RoleCasOnly(RegionRole::Leader),
        Action::RoleCasOnly(RegionRole::DowngradingLeader),
        Action::ClearInfo,
        Action::PublishInfo,
        Action::FinishCas,
        Action::FinishEnteringStaging,
        Action::SetEnteringStaging,
        Action::BeginEndingStaging,
        Action::BeginDowngrade,
        Action::ExitStaging,
        Action::Ddl(DdlAction::SetAltering),
        Action::Ddl(DdlAction::SetTruncating),
        Action::Ddl(DdlAction::SetEditing),
        Action::Ddl(DdlAction::RecoverEditing),
        Action::Ddl(DdlAction::RecoverAltering),
        Action::Ddl(DdlAction::RecoverTruncating),
    ];

    for published in [true, false] {
        for action in probes.iter().copied() {
            subj.reset();
            subj.enter_staging();
            subj.region
                .manifest_ctx
                .begin_ending_staging(subj.region.region_id)
                .unwrap();
            if !published {
                subj.region.manifest_ctx.clear_staging_partition_info();
            }
            assert_eq!(subj.state(), ending());
            let report = run_sequence_at(&subj, &[action], Mutation::None);
            assert!(
                report.clean(),
                "published={published}: {}",
                report.message(&[action])
            );
            assert_eq!(
                subj.state(),
                ending(),
                "published={published}: {} rescued it",
                action.name()
            );
        }
    }
}

/// A graceful role change takes the manifest lock and reports success, but it does not reset a
/// region that ends staging: the state stays until an end leaves it.
#[tokio::test]
#[allow(clippy::print_stderr)]
async fn role_state_mbt_graceful_change_does_not_rescue() {
    let env = SchedulerEnv::new().await;
    let subj = Subj::new(&env, false, "graceful").await;

    subj.enter_staging();
    subj.region
        .manifest_ctx
        .begin_ending_staging(subj.region.region_id)
        .unwrap();
    assert_eq!(subj.state(), ending());

    let result = subj
        .region
        .set_role_state_gracefully(
            SettableRegionRoleState::Follower,
            std::future::pending::<()>(),
        )
        .await;
    eprintln!("role_state_mbt: graceful demote while ending staging returned {result:?}");
    assert_eq!(subj.state(), ending());
    assert!(subj.info());
}

// ---------------------------------------------------------------------------------------------
// Negative controls
// ---------------------------------------------------------------------------------------------

#[allow(clippy::print_stderr)]
fn assert_detected(marker: &Marker, mutation: Mutation, expected: impl Fn(&Violation) -> bool) {
    assert!(
        !marker.violations.is_empty(),
        "{mutation:?} was not detected\n{}",
        marker.describe()
    );
    assert!(
        marker.has(expected),
        "{mutation:?} was detected, but not by the expected property\n{}",
        marker.describe()
    );
    eprintln!(
        "role_state_mbt: {mutation:?} detected\n{}",
        marker.describe()
    );
}

#[tokio::test]
async fn role_state_mbt_mutation_ending_staging_accepts_follower() {
    let env = SchedulerEnv::new().await;
    let subj = Subj::new(&env, false, "mutation_ending").await;
    let mutation = Mutation::EndingStagingAcceptsFollower;

    // A successful staged write, then a role change production refuses, then a value another
    // node persists while this node reports Follower, then the end of staging runs anyway.
    let actions = vec![
        Action::SetEnteringStaging,
        Action::PublishInfo,
        Action::FinishCas,
        Action::BeginEndingStaging,
        Action::WriteStaged(1),
        Action::SetRole(RegionRole::Follower),
        Action::ForeignStore(2),
        Action::EndCommit(CommitOutcome::Committed),
        Action::LeaveEndingStaging,
    ];
    let marker = collect_one(&subj, &actions, mutation);
    assert_detected(&marker, mutation, |violation| {
        matches!(
            violation,
            Violation::SuccessfulWriteOverwritten { .. }
                | Violation::SafetyStaleOwnerResumed { .. }
        )
    });
    assert!(
        marker.has(|violation| matches!(violation, Violation::StateMismatch { .. })),
        "{}",
        marker.describe()
    );

    // The random corpus finds it too.
    let marker = collect(&subj, 5, 256, mutation, ending_biassed_strategy());
    assert_detected(&marker, mutation, |violation| {
        matches!(violation, Violation::StateMismatch { .. })
    });
}

#[tokio::test]
async fn role_state_mbt_mutation_skips_clear_on_role_change() {
    let env = SchedulerEnv::new().await;
    let subj = Subj::new(&env, false, "mutation_clear").await;
    let mutation = Mutation::SkipClearOnRoleChange;

    let actions = vec![
        Action::SetEnteringStaging,
        Action::PublishInfo,
        Action::SetRole(RegionRole::Follower),
    ];
    let marker = collect_one(&subj, &actions, mutation);
    assert_detected(&marker, mutation, |violation| {
        matches!(
            violation,
            Violation::CleanupPointLeaksInfo {
                point: "set_role(Follower)",
                ..
            }
        )
    });

    let marker = collect(&subj, 6, 256, mutation, sequence_strategy());
    assert_detected(&marker, mutation, |violation| {
        matches!(violation, Violation::CleanupPointLeaksInfo { .. })
    });
}

#[tokio::test]
async fn role_state_mbt_mutation_skips_finish_rollback() {
    let env = SchedulerEnv::new().await;
    let subj = Subj::new(&env, false, "mutation_rollback").await;
    let mutation = Mutation::SkipFinishRollback;

    // The late finish: a role change demoted the region before it ran, so the publish lands and
    // the CAS fails. Only the rollback keeps the info from outliving the staging entry.
    let actions = vec![
        Action::SetEnteringStaging,
        Action::SetRole(RegionRole::Follower),
        Action::FinishEnteringStaging,
    ];
    let marker = collect_one(&subj, &actions, mutation);
    assert_detected(&marker, mutation, |violation| {
        matches!(
            violation,
            Violation::CleanupPointLeaksInfo {
                point: "finish_entering_staging rollback",
                ..
            } | Violation::InfoMismatch { .. }
        )
    });

    let marker = collect(&subj, 7, 256, mutation, sequence_strategy());
    assert_detected(&marker, mutation, |violation| {
        matches!(violation, Violation::InfoMismatch { .. })
    });
}
