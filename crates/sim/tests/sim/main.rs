//! Integration tests for lsr-sim: one binary, one module per former test file, so the
//! crate's tests link once instead of once per file.

// `cfg(test)` is always set here; it marks the helpers as test code, so clippy.toml's
// allow-*-in-tests cover them as they cover #[test] fns.
#[cfg(test)]
mod after_restart;
mod barrier;
#[cfg(test)]
mod boot_compare;
#[cfg(test)]
#[cfg(test)]
mod clock_reads;
#[cfg(test)]
mod crash_law;
#[cfg(test)]
mod create_only;
#[cfg(test)]
mod denied_part;
#[cfg(test)]
mod differential;
#[cfg(test)]
mod drain_backlog;
mod drain_foreign;
#[cfg(test)]
mod drain_report;
#[cfg(test)]
mod drain_staged;
mod dropped_created_at;
#[cfg(test)]
mod empty_replica_boot;
#[cfg(test)]
#[cfg(test)]
#[cfg(test)]
mod failstop;
#[cfg(test)]
mod faults;
mod final_retention;
mod final_snapshot;
#[cfg(test)]
mod fixed_seeds;
#[cfg(test)]
mod go_judge;
#[cfg(test)]
mod gray;
#[cfg(test)]
mod held_reader;
#[cfg(test)]
mod idle;
#[cfg(test)]
mod kill_after_fault;
#[cfg(test)]
mod ladder;
#[cfg(test)]
mod late;
#[cfg(test)]
mod late_put;
#[cfg(test)]
mod later_windows;
#[cfg(test)]
mod level_holes;
#[cfg(test)]
mod listed_foreign;
#[cfg(test)]
mod liveness;
#[cfg(test)]
mod marks;
#[cfg(test)]
mod metamorphic;
#[cfg(test)]
mod needless_snapshot;
#[cfg(test)]
mod outside_delete_torn;
#[cfg(test)]
mod paged_boot;
#[cfg(test)]
mod parts;
#[cfg(test)]
mod permanent_tail;
#[cfg(test)]
mod regrown_tail;
#[cfg(test)]
mod remote_corrupt;
#[cfg(test)]
mod remote_s3;
#[cfg(test)]
mod replay;
mod requests;
#[cfg(test)]
#[cfg(test)]
mod restore_budget;
#[cfg(test)]
mod restore_during_ticks;
#[cfg(test)]
mod restored_staging;
#[cfg(test)]
mod retention;
#[cfg(test)]
mod retention_windows;
#[cfg(test)]
mod short_write;
#[cfg(test)]
mod shrink;
#[cfg(test)]
mod sliced;
#[cfg(test)]
mod snapshot_causes;
#[cfg(test)]
mod soak;
#[cfg(test)]
mod sqlite_rules;
#[cfg(test)]
mod stall_liveness;
#[cfg(test)]
mod stops;
#[cfg(test)]
mod stripped_origin_torn;
#[cfg(test)]
mod survival;
#[cfg(test)]
mod tally;
#[cfg(test)]
mod torn_staged;
mod torn_tail;
#[cfg(test)]
mod unaided;
#[cfg(test)]
mod verify;
#[cfg(test)]
mod wall_steps;
#[cfg(test)]
mod write_barrier;
