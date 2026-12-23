use super::*;

fn seed(n: u64) -> Seed {
    Seed::new(n)
}

#[test]
fn history_is_prefix_stable() {
    let weights = Weights::default();
    for n in 0..16 {
        let long = history(seed(n), 300, &weights);
        for cut in [0, 1, 117, 299] {
            let short = history(seed(n), cut, &weights);
            assert_eq!(short[..], long[..usize::try_from(cut).unwrap()]);
        }
    }
}

#[test]
fn histories_differ_by_seed_and_repeat_by_seed() {
    let weights = Weights::default();
    assert_eq!(
        history(seed(1), 100, &weights),
        history(seed(1), 100, &weights)
    );
    assert_ne!(
        history(seed(1), 100, &weights),
        history(seed(2), 100, &weights)
    );
}

#[test]
fn the_default_weights_favour_ticks_and_commits_over_faults() {
    let ops = history(seed(7), 5_000, &Weights::default());
    let count = |f: fn(&Op) -> bool| ops.iter().filter(|op| f(op)).count();
    let ticks = count(|op| matches!(op, Op::Tick));
    let commits = count(|op| matches!(op, Op::Commit { .. }));
    let faults = count(|op| matches!(op, Op::StoreFault { .. } | Op::EnvFault(_) | Op::Crash(_)));
    assert!(ticks + commits > ops.len() / 2, "{ticks} {commits}");
    assert!(faults < ops.len() / 8, "{faults}");
}

#[test]
fn a_vacuum_keeps_the_page_size_when_resizes_are_off() {
    let weights = Weights {
        vacuum_resizes: false,
        ..Weights::default()
    };
    let ops = history(seed(3), 20_000, &weights);
    assert!(
        !ops.iter()
            .any(|op| matches!(op, Op::Vacuum { page_size: Some(_) }))
    );
}

#[test]
fn every_kind_of_operation_appears() {
    let ops = history(seed(3), 20_000, &Weights::default());
    let has = |f: fn(&Op) -> bool| ops.iter().any(f);
    assert!(has(|op| matches!(op, Op::CommitInTick { .. })));
    assert!(has(|op| matches!(op, Op::Spill)));
    assert!(has(|op| matches!(op, Op::Rollback)));
    assert!(has(|op| matches!(op, Op::Vacuum { page_size: None })));
    assert!(has(|op| matches!(op, Op::Vacuum { page_size: Some(_) })));
    assert!(has(|op| matches!(
        op,
        Op::OtherProcessReader { begin: true }
    )));
    assert!(has(|op| matches!(
        op,
        Op::OtherProcessReader { begin: false }
    )));
    assert!(has(|op| matches!(
        op,
        Op::OtherProcessCheckpoint(OtherProcessMode::Restart)
    )));
    assert!(has(|op| matches!(op, Op::Crash(CrashKind::Power))));
    assert!(has(|op| matches!(op, Op::Crash(CrashKind::Process))));
    assert!(has(|op| matches!(
        op,
        Op::StoreFault {
            shape: FaultShape::ErrorAfterPublish(_),
            ..
        }
    )));
    assert!(has(|op| matches!(
        op,
        Op::StoreFault {
            shape: FaultShape::SizeMismatch,
            ..
        }
    )));
    assert!(has(|op| matches!(op, Op::EnvFault(EnvFault::DeleteWal))));
    assert!(has(|op| matches!(op, Op::EnvFault(EnvFault::WipeStaging))));
    assert!(has(|op| matches!(op, Op::EnvFault(EnvFault::Source(..)))));
    assert!(has(|op| matches!(op, Op::ClockJump(ms) if *ms < 0)));
    assert!(has(|op| matches!(op, Op::Shutdown)));
    assert!(has(|op| matches!(op, Op::RequestSnapshot)));
    assert!(has(|op| matches!(op, Op::Restore)));
}

#[test]
fn a_fault_shape_only_pairs_with_the_operation_it_means() {
    let mut drawn = std::collections::BTreeSet::new();
    for op in history(seed(9), 20_000, &Weights::default()) {
        if let Op::StoreFault { op, shape, .. } = op {
            drawn.insert(crate::reach::variant(&shape));
            match shape {
                FaultShape::ErrorAfterPublish(_)
                | FaultShape::SizeMismatch
                | FaultShape::ChecksumMismatch => assert_eq!(op, StoreOp::Upload),
                FaultShape::Error(_) | FaultShape::Rate { .. } => {}
                // Retired from the random mix (docs/decisions/D748.md).
                FaultShape::CorruptPublish | FaultShape::FlipByteOnRead { .. } => {
                    panic!("drawn retired shape: {shape:?}")
                }
                // A scenario step: drawing it would move every frozen schedule.
                FaultShape::Scratch(_) => panic!("drawn: {shape:?}"),
                // Gray weather: the default mix draws none, so its histories keep their shape.
                FaultShape::Hang | FaultShape::HangAfterPublish | FaultShape::HangEvery => {
                    panic!("drawn by the default mix: {shape:?}")
                }
            }
        }
    }
    assert_eq!(drawn.len(), 5, "{drawn:?}");
}

#[test]
fn the_scenario_only_steps_are_drawn_too() {
    let ops = history(seed(4), 20_000, &Weights::default());
    let has = |f: fn(&Op) -> bool| ops.iter().any(f);
    assert!(has(|op| matches!(op, Op::Shrink { .. })));
    assert!(has(|op| matches!(op, Op::WalDamage { .. })));
    assert!(has(|op| matches!(op, Op::StagingDamage(_))));
    assert!(has(|op| matches!(op, Op::Heal)));
    assert!(has(|op| matches!(
        op,
        Op::StoreFault {
            op: StoreOp::Delete,
            ..
        }
    )));
}

#[test]
fn holds_replace_drawn_steps_and_leave_every_other_step_as_it_was() {
    let mut replaced = 0;
    for n in 0..50 {
        let mut weights = Weights::mixed(seed(n));
        // What follows a hold is the lost volume's to change (a separate test holds that).
        weights.volume_loss = 0;
        weights.hold = 50;
        let with = history(seed(n), 300, &weights);
        weights.hold = 0;
        let without = history(seed(n), 300, &weights);
        assert_eq!(with.len(), without.len());
        for (a, b) in with.iter().zip(&without) {
            if a != b {
                assert!(matches!(a, Op::Hold { .. }), "seed {n}: {a:?} for {b:?}");
                replaced += 1;
            }
        }
    }
    assert!(replaced > 0);
}

/// Gray weather replaces a step from its own stream: every step it does not replace is the
/// step the same mix draws with no weather, so turning it on moves no other step of a history.
#[test]
fn gray_weather_moves_no_step_it_does_not_replace() {
    for n in 0..32 {
        let mut weights = Weights::swarm(seed(n));
        weights.volume_loss = 0;
        weights.gray = 30;
        let calm = Weights {
            gray: 0,
            ..weights.clone()
        };
        let with = history(seed(n), 400, &weights);
        let without = history(seed(n), 400, &calm);
        let mut replaced = 0;
        for (a, b) in with.iter().zip(&without) {
            if a != b {
                replaced += 1;
                assert!(is_gray(a), "{a:?} replaced {b:?}");
            }
        }
        assert!(replaced <= 400, "{replaced}");
    }
}

fn is_gray(op: &Op) -> bool {
    matches!(
        op,
        Op::Pause { .. }
            | Op::Hold {
                hold: Hold::Hang(_) | Hold::SlowStaging(_),
                ..
            }
            | Op::HttpFault(HttpFault::Hang(_))
            | Op::StoreFault {
                shape: FaultShape::Hang | FaultShape::HangAfterPublish,
                ..
            }
    )
}

/// The weather's draw reaches every kind it has, and the default mix draws none of it.
#[test]
fn gray_weather_draws_every_kind_and_the_default_mix_none() {
    let entropy = SeededEntropy::new(3);
    let drawn: std::collections::BTreeSet<String> = (0..2000)
        .map(|_| {
            let op = gray(&entropy, true);
            if let Op::StoreFault { shape, .. } = &op {
                format!("{shape:?}")
            } else if let Op::Hold { hold, .. } = &op {
                format!("Hold.{}", crate::reach::variant(hold))
            } else {
                crate::reach::variant(&op)
            }
        })
        .collect();
    assert_eq!(drawn.len(), 6, "{drawn:?}");
    assert!(
        !history(seed(5), 20_000, &Weights::default())
            .iter()
            .any(is_gray)
    );
}

/// Late requests replace a step from a stream of their own, as the weather does, and draw both
/// sending one and landing one; the default mix draws neither.
#[test]
fn late_requests_move_no_step_they_do_not_replace() {
    let is_late = |op: &Op| matches!(op, Op::LandLate(_) | Op::HttpFault(HttpFault::LandsLate(_)));
    let (mut sent, mut landed) = (0, 0);
    for n in 0..32 {
        let mut weights = Weights::swarm(seed(n));
        weights.volume_loss = 0;
        weights.late = 30;
        let none = Weights {
            late: 0,
            ..weights.clone()
        };
        let with = history(seed(n), 400, &weights);
        let without = history(seed(n), 400, &none);
        for (a, b) in with.iter().zip(&without) {
            if a != b {
                assert!(is_late(a), "{a:?} replaced {b:?}");
            }
            sent += u32::from(is_late(a) && matches!(a, Op::HttpFault(_)));
            landed += u32::from(matches!(a, Op::LandLate(_)));
        }
    }
    assert!(sent > 0 && landed > 0, "{sent} {landed}");
    assert!(
        !history(seed(5), 20_000, &Weights::default())
            .iter()
            .any(is_late)
    );
}

#[test]
fn the_large_sizes_scale_commits_and_leave_every_draw_in_place() {
    let small = Weights::default();
    let large = Weights::default().with_large_sizes();
    let scale = large.size_scale;
    assert!(scale > 1);
    let mut commits = 0;
    for n in 0..8 {
        let (a, b) = (history(seed(n), 300, &small), history(seed(n), 300, &large));
        assert_eq!(a.len(), b.len());
        for (was, now) in a.iter().zip(&b) {
            match (was, now) {
                (Op::Commit { pages: p, grow: g }, Op::Commit { pages: q, grow: h }) => {
                    commits += 1;
                    assert_eq!(*q, p * scale);
                    assert!(!g || *h, "a commit that grew still grows");
                }
                (Op::CommitInTick { pages: p }, Op::CommitInTick { pages: q }) => {
                    assert_eq!(*q, p * scale);
                }
                (Op::Vacuum { .. }, Op::Vacuum { page_size }) => assert_eq!(*page_size, None),
                (was, now) => assert_eq!(was, now),
            }
        }
    }
    assert!(commits > 0);
}

/// A bulk load is a commit that writes many pages and grows the database, from a stream of its
/// own: every step it does not make one is the step the same mix draws without bulk loads.
#[test]
fn bulk_loads_replace_commits_and_move_no_other_step() {
    let mut bulks = 0;
    for n in 0..32 {
        let mut weights = Weights::swarm(seed(n));
        weights.bulk = 200;
        let calm = Weights {
            bulk: 0,
            ..weights.clone()
        };
        let with = history(seed(n), 400, &weights);
        let without = history(seed(n), 400, &calm);
        for (a, b) in with.iter().zip(&without) {
            if a != b {
                let (Op::Commit { pages, grow }, Op::Commit { .. }) = (a, b) else {
                    panic!("{a:?} replaced {b:?}");
                };
                assert!(*grow && (24..=96).contains(pages), "{a:?}");
                bulks += 1;
            }
        }
    }
    assert!(bulks > 100, "{bulks}");
}

/// After an outage of the replica the next step is a stop, a kill or a wiped volume, and after a
/// crash or a shutdown a wiped volume; every step the rule does not replace is the step the same
/// mix draws without it.
#[test]
fn an_outage_is_followed_by_a_restart_or_a_lost_volume() {
    let (mut after_outage, mut after_restart) = (0, 0);
    for n in 0..64 {
        let mut weights = Weights::swarm(seed(n));
        weights.hold = 60;
        weights.volume_loss = 1000;
        let calm = Weights {
            volume_loss: 0,
            ..weights.clone()
        };
        let with = history(seed(n), 400, &weights);
        let without = history(seed(n), 400, &calm);
        for at in 1..with.len() {
            let (a, b) = (&with[at], &without[at]);
            if a == b {
                continue;
            }
            let before = &without[at - 1];
            let outage = matches!(
                before,
                Op::Hold {
                    hold: Hold::StoreDown(_)
                        | Hold::CredentialsRevoked
                        | Hold::StoreDownAll
                        | Hold::Hang(_),
                    ..
                }
            );
            let restart = matches!(before, Op::Crash(_) | Op::Shutdown);
            assert!(outage || restart, "{a:?} replaced {b:?} after {before:?}");
            if outage {
                assert!(
                    matches!(
                        a,
                        Op::Shutdown
                            | Op::Crash(CrashKind::Process)
                            | Op::EnvFault(EnvFault::WipeStaging)
                    ),
                    "{a:?}"
                );
                after_outage += 1;
            } else {
                assert_eq!(a, &Op::EnvFault(EnvFault::WipeStaging));
                after_restart += 1;
            }
        }
    }
    assert!(
        after_outage > 0 && after_restart > 0,
        "{after_outage} {after_restart}"
    );
}

/// A mix that draws no bulk loads and no lost volumes draws neither, whatever the seed.
#[test]
fn the_default_mix_draws_no_bulk_load_and_no_lost_volume_after_an_outage() {
    let weights = Weights::default();
    assert_eq!(
        (weights.bulk, weights.volume_loss, weights.upload_doubt),
        (0, 0, false)
    );
    for op in history(seed(5), 5_000, &weights) {
        if let Op::Commit { pages, .. } = op {
            assert!(pages <= 4, "{pages}");
        }
    }
}

/// Doubting uploads draw a lost answer half the time instead of an eighth.
#[test]
fn doubting_uploads_draw_more_lost_answers() {
    let count = |doubt: bool| {
        let entropy = SeededEntropy::new(11);
        let error = StoreError::Transient {
            op: StoreOp::Upload,
            kind: std::io::ErrorKind::ConnectionReset,
        };
        let mut lost = 0;
        for _ in 0..4_000 {
            match shape(&entropy, StoreOp::Upload, error.clone(), doubt) {
                FaultShape::ErrorAfterPublish(_) => {
                    lost += 1;
                }
                FaultShape::Error(_)
                | FaultShape::Rate { .. }
                | FaultShape::SizeMismatch
                | FaultShape::ChecksumMismatch
                | FaultShape::CorruptPublish
                | FaultShape::FlipByteOnRead { .. }
                | FaultShape::Hang
                | FaultShape::HangAfterPublish
                | FaultShape::HangEvery
                | FaultShape::Scratch(_) => {}
            }
        }
        lost
    };
    let (plain, doubting) = (count(false), count(true));
    assert!(doubting > plain * 2, "{plain} {doubting}");
}

/// In a capped run no cause makes two faults within its rest, a lost volume among them; one
/// failed call is not held to it. Over the seeds, causes do strike again after their rest.
#[test]
fn a_capped_cause_rests_between_two_faults() {
    let mut again = 0;
    for n in 1..=400 {
        let seed = Seed::new(n);
        let weights = Weights::capped(seed).with_nightly_laws(seed);
        let rest = weights.cap.expect("a capped mix").rest;
        assert!((30..=150).contains(&rest), "seed {n}: {rest}");
        let mut last: Vec<(Cause, u32)> = Vec::new();
        for (step, op) in (0_u32..).zip(history(seed, 300, &weights)) {
            let one_call = matches!(
                op,
                Op::StoreFault { .. }
                    | Op::HttpFault(_)
                    | Op::LandLate(_)
                    | Op::EnvFault(EnvFault::Source(..))
            );
            let Some(cause) = Cause::of(&op).filter(|_| !one_call) else {
                continue;
            };
            if let Some((_, before)) = last.iter().rev().find(|(made, _)| *made == cause) {
                assert!(
                    step.saturating_sub(*before) > rest,
                    "seed {n}: {cause:?} at {before} and {step}"
                );
                again += 1;
            }
            last.push((cause, step));
        }
    }
    assert!(again > 100, "{again}");
}

/// A capped run draws faults of at most two causes, at most one of them an operator's mistake,
/// and none lands late beside a mistake; over the seeds every cause is drawn, alone and paired.
#[test]
fn a_capped_history_has_at_most_two_causes() {
    let mut alone = Vec::new();
    let mut paired = Vec::new();
    for n in 1..=400 {
        let seed = Seed::new(n);
        let weights = Weights::capped(seed).with_nightly_laws(seed);
        let ops = history(seed, 300, &weights);
        let mut causes: Vec<Cause> = Vec::new();
        // A volume lost with an outage belongs to that outage and its restart.
        let lost_volume =
            |op: &&Op| weights.volume_loss > 0 && **op == Op::EnvFault(EnvFault::WipeStaging);
        for cause in ops
            .iter()
            .filter(|op| !lost_volume(op))
            .filter_map(Cause::of)
        {
            if !causes.contains(&cause) {
                causes.push(cause);
            }
        }
        let mistakes = causes.iter().filter(|cause| cause.is_misuse()).count();
        assert!(causes.len() <= 2 && mistakes <= 1, "seed {n}: {causes:?}");
        if mistakes == 1 {
            let late = ops
                .iter()
                .any(|op| matches!(op, Op::LandLate(_) | Op::HttpFault(HttpFault::LandsLate(_))));
            assert!(!late, "seed {n}: {causes:?}");
        }
        if causes.len() == 1 {
            &mut alone
        } else {
            &mut paired
        }
        .extend(causes);
    }
    for cause in [
        Cause::Replica,
        Cause::Crash,
        Cause::Clock,
        Cause::Local,
        Cause::SecondWriter,
        Cause::StagingDamage,
        Cause::WalDamage,
    ] {
        assert!(alone.contains(&cause), "{cause:?} never alone");
        assert!(paired.contains(&cause), "{cause:?} never paired");
    }
}
