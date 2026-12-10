//! Replays one run, printing every operation.
//!
//! `just sim-replay 0x<seed> [steps]` sets `LSR_SIM_SEED` and `LSR_SIM_STEPS`
//! and runs this test with output shown, under the seed's mix
//! (`Weights::mixed`), as the fixed and rotating sets run it, with the overrides of
//! `unaided::weights` (`LSR_SIM_BLOCK_LAW`, `LSR_SIM_AFTER_RESTART`, `LSR_SIM_SWARM`,
//! `LSR_SIM_HOLD`, `LSR_SIM_NIGHTLY_LAWS`, `LSR_SIM_LARGE`, which the rotating and long sets' replay lines carry), or under
//! the default mix with `LSR_SIM_WEIGHTS=default` (what the unit
//! tests in `run` draw from). Without `LSR_SIM_SEED` the test does nothing, so `just test`
//! stays quiet.

use lsr_sim::{Opts, Seed, Weights, replay_line, run_with};

const DEFAULT_STEPS: u32 = 300;

/// The mix the replay and `just sim-shrink` run `seed` under: `LSR_SIM_WEIGHTS=default`, or the
/// seed's own mix with the overrides of `unaided::weights`.
pub fn weights(seed: Seed) -> Weights {
    match std::env::var("LSR_SIM_WEIGHTS").as_deref() {
        Ok("default") => Weights::default(),
        Ok(other) => panic!("LSR_SIM_WEIGHTS is `default` or unset, not {other}"),
        Err(_) => crate::unaided::weights(seed),
    }
}

/// The variables the mix is built from ([`crate::unaided::MIX_VARS`]), as this run had them, to
/// print before its replay line: a line without one (`LSR_SIM_REMOTE_S3`, `LSR_SIM_HTTP_FAULT`)
/// replays another mix.
fn mix() -> String {
    mix_with(&|name| std::env::var(name))
}

fn mix_with(var: &dyn Fn(&str) -> Result<String, std::env::VarError>) -> String {
    crate::unaided::MIX_VARS
        .iter()
        .filter_map(|name| Some(format!("{name}={} ", var(name).ok()?)))
        .collect()
}

/// Every variable the mix reads is printed on the failure line when set, so the line rebuilds
/// the same mix.
#[test]
fn a_failure_line_names_every_variable_the_mix_reads() {
    let read = std::cell::RefCell::new(Vec::new());
    let set = |name: &str| {
        read.borrow_mut().push(name.to_owned());
        Ok(match name {
            "LSR_SIM_HOLD" | "LSR_SIM_APP_IN_TICK" | "LSR_SIM_HTTP_FAULT" => "7".to_owned(),
            "LSR_SIM_AFTER_RESTART" => "busy".to_owned(),
            _ => "1".to_owned(),
        })
    };
    drop(crate::unaided::weights_with(Seed::new(1), &set));
    let line = mix_with(&set);
    let read = read.into_inner();
    assert!(!read.is_empty());
    for name in read {
        assert!(
            line.contains(&format!("{name}=")),
            "{name} is not on {line}"
        );
    }
}

#[test]
fn replay_the_named_run() {
    let Ok(text) = std::env::var("LSR_SIM_SEED") else {
        return;
    };
    let seed: Seed = text.parse().expect("LSR_SIM_SEED is a hex seed");
    let steps = std::env::var("LSR_SIM_STEPS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(DEFAULT_STEPS);
    let opts = Opts {
        plant: None,
        trace: true,
        ..Opts::default()
    };
    let weights = weights(seed);
    match run_with(seed, steps, &weights, &opts) {
        Ok(report) => {
            for line in &report.trace {
                println!("{line}");
            }
            println!("passed: {report:?}");
        }
        Err(failure) => {
            for line in &failure.trace {
                println!("{line}");
            }
            let line = replay_line(failure.seed, Some(failure.steps));
            panic!("{}", failure.told(&format!("{}{line}", mix())));
        }
    }
}
