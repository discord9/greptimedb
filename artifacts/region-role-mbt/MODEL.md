# Region role state machine — model-based test model

Target: `src/mito2/src/region.rs` at commit `f622bb1cbab7e3b5748b14bd89db28c6832f2439`.
Harness: `src/mito2/src/region/role_state_mbt_test.rs` (`#[cfg(test)] mod role_state_mbt_test`,
mounted from `region.rs:21`). No production code, no `pub`, and no persisted format is changed.

The system under test is a real `MitoRegion` with a real `ManifestContext` over an in-memory
object store (`SchedulerEnv`), so every transition it takes is production code. The model is the
specification below; a step of the model and a step of the system must agree.

## Why the decision layer

Loom over the whole engine is out of scope. What decides who may write is a small synchronous
machine: an `AtomicCell<RegionRoleState>` plus the staging partition info, the end-of-staging
session, the promotion fence's downgrade mark and the Leader lease. Its transitions are the
`next_state` table and the CAS/leave/finish protocols around it, all callable without a worker, a
WAL or an object store. Everything expensive (commit, drain, checkpoint) is an input to those
decisions, so the MBT drives the inputs as actions.

## Model state

| Model field | Type | Production element |
| --- | --- | --- |
| `state` | `RegionRoleState` | `ManifestContext.state` (`region.rs:1638`), read by `MitoRegion::state` (`region.rs:619`) |
| `info` | `bool` | `ManifestContext.staging_partition_info` (`region.rs:1663`), `is_some()` |
| `end` | `Option<EndSession>` | the end-of-staging session: `begin_ending_staging` (`region.rs:1746`) … `leave_ending_staging` (`region.rs:1771`) |
| `end.commit` | `Option<CommitOutcome>` | the `result` argument of `leave_ending_staging`, returned by `commit_staged_locked` in `end_staging_locked` (`region.rs:1398`, decision at `1779-1789`) |
| `end.owner` | `Alive / Cancelled` | whether the worker task that runs `end_staging_locked` still exists. Not a `RegionRoleState` field: it is the environment of the machine |
| `end.started_tick`, `end.started_at` | tick / `Instant` | the `Instant` `begin_ending_staging` returns, compared with the fence mark at `region.rs:1783` |
| `downgrade_tick` | `Option<tick>` | `PromotionFence.downgrade_started_at` (`region.rs:2871`), raised by `begin_downgrade` (`region.rs:2534`) |
| `lease_live`, `lease_enabled` | `bool` | `NodeLease::is_enabled()` and `is_leader_lease_expired()` (`region.rs:2366`), used at `region.rs:1778` |
| `staged` | `Option<(session, value)>` | a write the staging session admitted (`MitoRegion::in_staging_session`, `region.rs:569`) |
| `foreign` | `Option<(session, value)>` | the value another node persisted after this node reported `Follower` |

`Model::in_staging_session` mirrors `region.rs:569`: `Leader(Staging | EndingStaging)`, or
`Leader(Editing)` with a published info. The harness compares it against the real predicate on
every step, so a drift between the two is a violation, not an assumption.

## Actions

Applicability is decided from the system, never from the model. An inapplicable action is skipped
and recorded.

| Action | Production call | Model step |
| --- | --- | --- |
| `SetRole(role)` ×4 | `MitoRegion::set_role` (`region.rs:625`) → `ManifestContext::set_role` (`region.rs:2799`) | `next_state` (`region.rs:199`) applied to `state`; clear `info` when the previous state is `Staging` or the role is `Follower` (`region.rs:2814-2818`) |
| `RoleCasOnly(role)` | `AtomicCell::fetch_update` with `next_state`, no clear | same transition, no clear. First half of `set_role` |
| `RoleClearOnly` | `clear_staging_partition_info` (`region.rs:1715`) | `info = false`. Second half of `set_role` |
| `PublishInfo` | `set_staging_partition_info` (`region.rs:1709`) | `info = true`. First half of `finish_entering_staging` |
| `FinishCas` | `compare_exchange_state` (`region.rs:1112`) + clear on failure | `EnteringStaging → Staging`, or rollback `info = false`. Second half of `finish_entering_staging` |
| `FinishEnteringStaging` | `MitoRegion::finish_entering_staging` (`region.rs:1030`) | the two halves above, in one step |
| `SetEnteringStaging` | `set_entering_staging` (`region.rs:694`) | `Writable → EnteringStaging` CAS |
| `BeginEndingStaging` | `begin_ending_staging` (`region.rs:1746`) | `Staging → EndingStaging` CAS, opens `end` with the returned `Instant` |
| `EndCommit(outcome)` | the commit result the worker passes to `leave_ending_staging` | `end.commit` |
| `LeaveEndingStaging` | `leave_ending_staging` (`region.rs:1771`) | the priority list `1779-1789`, then `store` + clear unless `Staging` (`1791-1794`) |
| `BeginDowngrade` | `begin_downgrade` (`region.rs:2534`) | raise `downgrade_tick` **then** try `next_state(.., DowngradingLeader)` |
| `CancelEndOwner` | none; the worker task is dropped | `end.owner = Cancelled` |
| `WriteStaged(v)` | a write admitted by `in_staging_session()` | `staged` |
| `ForeignStore(v)` | another node persists a value while this one is `Follower` | `foreign` |
| `SetLease(Live \| Expired)` | `NodeLease::freeze_clock` | `lease_live` |
| `ExitStaging` | `exit_staging` (`region.rs:705` → `1719`) | `Staging → Writable` CAS + clear |
| `ClearInfo` | `clear_staging_partition_info` (`region.rs:1715`) | `info = false` |
| `Ddl(..)` ×6 | `set_altering` (`648`), `set_truncating` (`663`), `set_editing` (`672`), `switch_state_to_writable` (`1008`) | the CAS semantics of each, from its `expect` state |

The transition table itself is never copied: the model calls the production `next_state`, so
`SetRole`, `RoleCasOnly`, `BeginDowngrade` and `LeaveEndingStaging`'s downgrade branch all read
the one table at `region.rs:199`.

`LeaveEndingStaging`'s priority list *is* re-specified in the model
(`Model::leave_decision`), because that list is a decision outside the table and a wrong order
(conflict before downgrade, downgrade before lease) is exactly what the test must catch.

## Properties

Every step checks all of them; a failure names the step, the action and both values.

| Id | Property | Kind |
| --- | --- | --- |
| `P1` | the state of the model equals `MitoRegion::state()` | safety (equivalence) |
| `P2` | `info` of the model equals `staging_partition_info().is_some()` | safety (equivalence) |
| `P3` | the returned value of every call (replaced state, `Ok`/`Err`, leave's next state) equals the model's | safety (equivalence) |
| `P4` | the model's `in_staging_session` equals the real predicate | safety (equivalence) |
| `P5` | at a **cleanup point** the info is gone: after a successful `set_role(Follower)`, after a successful `set_role` whose previous state was `Staging`, after the clear half of a split role change, after a successful `exit_staging`, after `leave_ending_staging` that did not stay `Staging`, after a failed `finish_cas`/`finish_entering_staging` rollback | safety (visibility) |
| `P6` | a `Follower` reports `in_staging_session() == false` and its state implements `in_staging_session() == false` | safety (visibility) |
| `P7` | no role change (`SetRole` with any of the four roles) moves a region out of `EndingStaging` | safety |
| `P8` | after an end of staging whose owner is alive and whose commit returned, `leave_ending_staging` never yields `EndingStaging` | liveness (owner alive) |
| `P9` | if a foreign value was persisted while this node reported `Follower` during the session, `leave_ending_staging` must not return a leader state | safety (no split brain) |
| `P10` | additionally, if the session's staged write differs from the foreign value, `P9` is the lost-write case: the successful write of the session is overwritten by the store | safety (no lost write) |
| `P11` | no leave without an alive owner: the harness never calls it, and a cancelled owner is reported as skipped | liveness (owner cancelled, local) |

### The two visibility windows are legal, `Follower ⇒ info == None` is not an invariant

Production is not atomic in two places, and the harness runs both halves so the traces cover what
a concurrent reader can observe:

* **W1 — publish before `Staging`**: `finish_entering_staging` (`region.rs:1030-1036`) publishes
  the info, then CASes. A trace can sit in `EnteringStaging` with the info published
  (`PublishInfo` then read).
* **W2 — role change before its clear**: `set_role` (`region.rs:2804-2819`) CASes the state, then
  clears the info. A trace can sit in `Follower` with the info still published (`RoleCasOnly`
  then read); the clear half follows, or the failed finish's rollback clears it.

`role_state_mbt_visibility_windows` asserts both windows occur, and `P5` is checked only at
completed cleanup points. `role_state_mbt_mutation_skips_clear_on_role_change` is the counterpart:
skipping the clear forever is caught by `P5`, keeping `Follower ⇒ info == None` as a checked
invariant would flag a legal window instead.

## Negative controls

Each mutation lives in the test-local wrapper (`Mutation` in the harness), never in `next_state`.

| Mutation | Defect | Property that must fire |
| --- | --- | --- |
| `EndingStagingAcceptsFollower` | `EndingStaging + Follower` moves to `Follower` instead of `Refuse` | `P1` first, then `P9`/`P10`: the region resumes as a leader although another node persisted a value, and the session's successful write is overwritten |
| `SkipClearOnRoleChange` | `set_role` never clears the info | `P5` (`cleanup point set_role(Follower)`) and `P2` |
| `SkipFinishRollback` | a late `finish_entering_staging` keeps the published info when its CAS fails | `P5` (`cleanup point finish_cas rollback`) and `P2` |

The mutation tests can only pass when the harness reports the violation; a mutation that changes
nothing fails them.

## Corpus

Deterministic seeds (`MBT_SEED`, last byte per test) with `RngAlgorithm::ChaCha`, 256 cases of
0..40 actions each, shrinking on. Failure persistence is off, so no `proptest-regressions` files
are written.

## Not covered

* **The worker, the drain and the commit itself.** `end_staging_locked` (`region.rs:1398`), the
  manifest version conflict, `drain_stalled_writes` and the `StagingEnded` notification are
  inputs here. The real commit and its races stay with the existing engine tests
  (`engine/staging_test.rs`).
* **`set_staging`** (`region.rs:688`, `Writable → Staging` under the manifest lock, used by
  `SettableRegionRoleState::StagingLeader`). It needs the manifest write guard and skips the
  EnteringStaging workflow, so the MBT enters staging only through
  `set_entering_staging` + `finish_entering_staging`. Its clear of the staging manifest directory
  is not exercised.
* **Recovery after a cancelled owner beyond the decision layer.** `P11` states only the local
  result: no action of this machine resets the state, and
  `role_state_mbt_graceful_change_does_not_rescue` shows `set_role_state_gracefully(Follower)`
  returning `Ok` while the state stays `EndingStaging`. A reload (`region.rs:2373`,
  `fence_for_reload`), a close, or a reopen builds a new `ManifestContext`, which is outside the
  machine under test. **No claim is made that production hangs**; the test only says that the
  decision layer alone cannot rescue the state, and that the exit is elsewhere.
* **Concurrency.** The harness is single-threaded and interleaves by splitting the two
  non-atomic production calls. True data races and memory ordering stay with `AtomicCell`.
* **`catchup` / promotion fences** other than `downgrade_started_at` (`catching_up`,
  `reload_pending`, `stopped`), and `promote_unless_downgrade_started_after`.
* **The `Dropping` and `Altering`/`Truncating` → `Dropping` paths**: only the minimal DDL CAS set
  above is in the action table.
