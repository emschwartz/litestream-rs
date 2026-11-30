//! A part of a multipart upload refused while the engine's tick moves on: the refusal is the
//! engine's to report when it next polls the upload, or is overtaken by a stop it reports
//! instead (`docs/decisions/D340.md`).

use lsr_sim::generate::{DenialCode, HttpFault, HttpShape, Op};
use lsr_sim::remote::Parts;
use lsr_sim::run::run_ops;
use lsr_sim::{Opts, Seed};

/// The same refusal with no other writer: the engine polls the upload on a later tick and reports
/// the refusal, and publishes no file over the refused part (`docs/decisions/D340.md`).
#[test]
fn a_part_refused_in_flight_is_reported_at_the_next_poll_never_published_over() {
    let ops = [
        Op::Tick,
        Op::Tick,
        Op::Commit {
            pages: 0,
            grow: true,
        },
        Op::HttpFault(HttpFault::Denied(
            HttpShape::UploadPart,
            DenialCode::KmsDisabled,
        )),
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Tick,
    ];
    let opts = Opts {
        remote_s3: true,
        remote_parts: Parts::new(256, 1),
        ..Opts::default()
    };
    let failed: Vec<String> = (1..=64)
        .filter_map(|n| {
            run_ops(Seed::new(n), &ops, &opts)
                .err()
                .map(|failure| format!("seed {n}: {failure}"))
        })
        .collect();
    assert!(failed.is_empty(), "{failed:#?}");
}

/// The part's request is refused inside a tick that ends with the upload still sending; another
/// writer then stops the engine before it polls that upload again. The stop is the report.
#[test]
fn a_part_refused_in_flight_is_overtaken_by_a_stop_not_misreported() {
    let ops = [
        Op::Shutdown,
        Op::Tick,
        Op::Tick,
        Op::Commit {
            pages: 0,
            grow: true,
        },
        Op::HttpFault(HttpFault::Denied(
            HttpShape::UploadPart,
            DenialCode::KmsDisabled,
        )),
        Op::SecondWriter { ticks: 2 },
    ];
    let opts = Opts {
        remote_s3: true,
        remote_parts: Parts::new(256, 1),

        ..Opts::default()
    };
    // Which tick the part meets the fault in is the seed's draw: several seeds, none may fail.
    let failed: Vec<String> = (1..=64)
        .filter_map(|n| {
            run_ops(Seed::new(n), &ops, &opts)
                .err()
                .map(|failure| format!("seed {n}: {failure}"))
        })
        .collect();
    assert!(failed.is_empty(), "{failed:#?}");
}

/// A restart leaves an upload of the old file in flight; the next tick plans another file and the
/// engine ends the send it had (`take_for`), publishing the new one. A part of the ended upload
/// meeting the refusal in that tick is nothing the engine owes a report of
/// (`docs/decisions/D357.md`).
#[test]
fn a_part_refused_for_an_upload_the_engine_ended_is_not_owed() {
    let ops = [
        Op::Shutdown,
        Op::Tick,
        Op::Tick,
        Op::Commit {
            pages: 0,
            grow: true,
        },
        Op::HttpFault(HttpFault::Denied(
            HttpShape::UploadPart,
            DenialCode::KmsDisabled,
        )),
        Op::Tick,
        Op::Tick,
        Op::Tick,
        Op::Tick,
    ];
    let opts = Opts {
        remote_s3: true,
        remote_parts: Parts::new(256, 1),
        ..Opts::default()
    };
    let failed: Vec<String> = (1..=64)
        .filter_map(|n| {
            run_ops(Seed::new(n), &ops, &opts)
                .err()
                .map(|failure| format!("seed {n}: {failure}"))
        })
        .collect();
    assert!(failed.is_empty(), "{failed:#?}");
}
