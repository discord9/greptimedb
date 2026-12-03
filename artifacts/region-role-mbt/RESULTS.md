# Region role state machine — model-based test results

Target: `src/mito2/src/region.rs` at commit `f622bb1cbab7e3b5748b14bd89db28c6832f2439`.
Harness: `src/mito2/src/region/role_state_mbt_test.rs`. The model is in `MODEL.md`.

No production code changed. The system under test is the real `MitoRegion`/`ManifestContext`
over an in-memory object store, so every step runs the real `next_state`, the real CAS calls, the
real staging-info cell and the real promotion fence.

## Files

| File | Change |
| --- | --- |
| `src/mito2/src/region/role_state_mbt_test.rs` | new; the model, the harness, the scripts and the negative controls. `#[cfg(test)]` only |
| `src/mito2/src/region.rs` | one line: `#[cfg(test)] mod role_state_mbt_test;` |
| `Cargo.toml` | `proptest = "1.9"` in `[workspace.dependencies]` |
| `src/mito2/Cargo.toml` | `proptest.workspace = true` in `[dev-dependencies]` |
| `Cargo.lock` | only the `proptest` edge inside the existing `mito2` entry; `proptest 1.9.0` was already resolved for another crate, so no new package |
| `artifacts/region-role-mbt/` | `MODEL.md`, `RESULTS.md`, `logs/` |

## Commands

| # | Command | Result | Log |
| --- | --- | --- | --- |
| 1 | `cargo test -p mito2 --lib --no-run` | `Finished test profile in 3m 32s`, 0 errors, 1 warning (unused variable, then fixed) | `logs/02-compile.log` |
| 2 | `cargo test -p mito2 --lib role_state_mbt -- --skip mutation --nocapture` | `test result: ok. 8 passed; 0 failed; 0 ignored; 3037 filtered out` | `logs/08-run-clean-final.log` |
| 3 | `cargo test -p mito2 --lib role_state_mbt_mutation -- --nocapture` | `test result: ok. 3 passed; 0 failed` — each mutation test asserts its defect *is* reported, so `ok` is the expected outcome | `logs/10-run-mutations-final.log` (the earlier identical run is `logs/06`) |
| 4 | `cargo fmt -p mito2` then `cargo fmt --all -- --check` | clean (exit 0) | — |
| 5 | `hawkeye check` | `No missing header file has been found.` | — |
| 6 | `cargo test -p mito2 --lib 'region::'` | `test result: ok. 178 passed; 0 failed; 0 ignored; 2867 filtered out` — the whole `region` module, i.e. the pre-existing role/manifest/staging unit tests plus the 11 model-based tests | `logs/11-run-region-module.log` |
| 7 | `cargo clippy -p mito2 --all-targets` | `Finished dev profile in 1m 56s`, no warning, no error (log `09`). The first run of this command reported 3 × `clippy::print_stderr` in the harness (log `07`); they are allowed per function with `#[allow(clippy::print_stderr)]`, as other tests in the repo do, because the harness has to print its seed, its coverage and what a mutation did | `logs/09-clippy-final.log` |

`logs/03-run-clean.log` and `logs/04-run-clean.log` are the two clean runs that failed on
*harness* bugs, kept for the record; see "Iteration history".

## Seeds

`MBT_SEED` is the 32-byte ASCII `role-state-mbt-seed-region-roles` with the last byte replaced by
the tag, fed to `TestRng::from_seed(RngAlgorithm::ChaCha, ..)` with `cases = 256` and
`FileFailurePersistence::Off`. Sequences are 0..40 actions, the ending-biased tail 0..12, the
window tail 1..8. Restarting a run reproduces the same traces: the printed seed is the only input
to the RNG.

| Corpus | Strategy | Tag | Seed (hex) | Cases |
| --- | --- | --- | --- | --- |
| `role_state_mbt_lease_disabled` | `sequence_strategy` | 1 | `726f6c652d73746174652d6d62742d736565642d726567696f6e2d726f6c6501` | 256 |
| `role_state_mbt_lease_enabled` | `sequence_strategy` | 2 | `...6502` | 256 |
| `role_state_mbt_lease_enabled` | `ending_biassed_strategy` | 12 (`0x0c`) | `...650c` | 256 |
| `role_state_mbt_visibility_windows` | `window_strategy` | 3 | `...6503` | 256 |
| `role_state_mbt_mutation_ending_staging_accepts_follower` | script + `ending_biassed_strategy` | 5 | `...6505` | 1 + 256 |
| `role_state_mbt_mutation_skips_clear_on_role_change` | script + `sequence_strategy` | 6 | `...6506` | 1 + 256 |
| `role_state_mbt_mutation_skips_finish_rollback` | script + `sequence_strategy` | 7 | `...6507` | 1 + 256 |

No counterexample was shrunk to, because the correct implementation never fails: `proptest` only
shrinks on a failed property, and `collect` (the mutation corpora) always returns `Ok` so the
violations can be asserted afterwards. The mutations are reported through explicit scripts, not
through a shrink, and those scripts are the minimal traces in the tables below.

## What the corpora reached

Coverage is asserted, not claimed:

* `lease_disabled` (tag 1) requires all of
  `set_role(Follower)`, `set_role(Leader)`, `set_role(DowngradingLeader)`, `set_entering_staging`,
  `publish_info`, `finish_cas`, `finish_entering_staging`, `begin_ending_staging`, `end_commit`,
  `leave_ending_staging`, `begin_downgrade`, `cancel_end_owner`, `write_staged`, `foreign_store`,
  `clear_info`, `role_cas_only`, `role_clear_only`, `exit_staging`, `ddl` to have been applied.
* `lease_enabled` (tags 2 and 12) requires `set_lease`, `leave_ending_staging`, and
  `seen_expired_leave` — an end of staging that decided while the Leader lease had expired.
* `visibility_windows` (tag 3) requires `seen_w1` (info published while `EnteringStaging`) and
  `seen_w2` (`Follower` with the info still published, before the clear half).

## Negative controls

Three defects, each injected into the *test-local* wrapper (`Mutation`), never into `next_state`.
Each test passes only when the harness reports the defect, and requires it to be reported by the
property that is supposed to cover it.

### `EndingStagingAcceptsFollower`

`EndingStaging + Follower` is accepted instead of refused, so a region that keeps ending staging
after another node persisted a value resumes as a leader. Script:
`SetEnteringStaging, PublishInfo, FinishCas, BeginEndingStaging, WriteStaged(1), SetRole(Follower),
ForeignStore(2), EndCommit(Committed), LeaveEndingStaging`.

```text
role_state_mbt: EndingStagingAcceptsFollower detected
  - ReturnMismatch { step: 5, action: "set_role(Follower)", model: "None", sut: "Some(Leader(EndingStaging))" }
  - EndingStagingAcceptedRoleChange { step: 5, role: Follower, after: Follower }
  - StateMismatch { step: 5, action: "set_role(Follower)", model: Leader(EndingStaging), sut: Follower }
  - SafetyStaleOwnerResumed { step: 8, foreign: 2 }
  - SuccessfulWriteOverwritten { step: 8, staged: 1, foreign: 2 }
```

The random `ending_biassed_strategy` corpus finds the same two safety violations on its own
(`SafetyStaleOwnerResumed { step: 12, foreign: 1 }`, `step: 9, foreign: 3` plus
`SuccessfulWriteOverwritten { step: 9, staged: 1, foreign: 3 }`).

### `SkipClearOnRoleChange`

`set_role` CASes but never clears the staging info. Script:
`SetEnteringStaging, PublishInfo, SetRole(Follower)`.

```text
role_state_mbt: SkipClearOnRoleChange detected
  - CleanupPointLeaksInfo { step: 2, point: "set_role(Follower)" }
  - InfoMismatch { step: 2, action: "set_role(Follower)", model: false, sut: true }
```

### `SkipFinishRollback`

A late `finish_entering_staging` keeps the published info when its CAS fails. Script:
`SetEnteringStaging, SetRole(Follower), FinishEnteringStaging`.

```text
role_state_mbt: SkipFinishRollback detected
  - CleanupPointLeaksInfo { step: 2, point: "finish_entering_staging rollback" }
  - InfoMismatch { step: 2, action: "finish_entering_staging", model: false, sut: true }
```

The random corpus for this mutation also reports `CleanupPointLeaksInfo { point: "finish_cas
rollback" }` and `SessionPredicateMismatch`, i.e. the leaked info is visible through
`in_staging_session` as well.

## Liveness gap found by the model

`role_state_mbt_graceful_change_does_not_rescue` records a real asymmetry of the decision layer,
not a violation: from `EndingStaging`, `set_role_state_gracefully(Follower, pending())` returns
`Ok(())` and leaves the state in `EndingStaging` with the info published, because the role CAS is
refused and a refused `set_role` clears nothing.

```text
role_state_mbt: graceful demote while ending staging returned Ok(())
```

`role_state_mbt_cancelled_owner_has_no_direct_rescue` shows the same from the other side: after
the worker that owns the end of staging is dropped, none of 21 probe actions (the four roles, the
CAS half of three of them, a bare info clear, publish, the finish CAS, the whole finish, enter
staging, begin ending, begin downgrade, exit staging and six DDL CASes — each tried with the info
published and cleared, so 42 probes) moves the state off `EndingStaging`, and
`leave_ending_staging` is not called at all. **This is not a claim that production hangs**: the
decision layer alone cannot leave that state, and the exits are the reload/close/reopen paths
listed as not covered in `MODEL.md`.

## Iteration history (model bugs, no production change)

All three were found by the model disagreeing with the real code, and all three were fixed in the
harness:

1. The DDL probe for `switch_state_to_writable` reported "the state is `Writable` afterwards"
   instead of "the CAS ran". `switch_state_to_writable` returns `()` and only logs on a refused
   CAS, so a refusal from an already-`Writable` state looked like success and two clean corpora
   reported `ReturnMismatch { action: "ddl", model: "false", sut: "true" }` at step 0 and step 2.
   The probe now compares the state before the call with the expected one.
2. The cancelled-owner script did not contain `LeaveEndingStaging`, so "the leave is skipped"
   had nothing to observe. The action is now in the script.
3. With the plain sequence strategy, tag 2 never reached `leave_ending_staging` in 256 cases (the
   chain `set_entering_staging → publish → finish → begin_ending → commit → leave` is too deep for
   a uniform draw). The lease corpus now also runs the ending-biased strategy and asserts
   `seen_expired_leave`.

None of them weakened a property: 1 made a probe exact, 2 added coverage, 3 added coverage.
