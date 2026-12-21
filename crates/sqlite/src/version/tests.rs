use super::*;

/// The SQLite this crate links is accepted whenever its version is at least
/// [`MINIMUM_SQLITE_VERSION`], and refused below it: the bundled builds of every libsqlite3-sys
/// version in the range are verified, a newer or distro-patched system SQLite at or above 3.51.3
/// is accepted as untested, and an older system SQLite (`just sqlite-system` on Ubuntu 24.04's
/// 3.45.1) is refused with its own version and source id.
#[test]
fn the_linked_build_is_accepted_when_at_least_the_minimum() {
    let found = crate::capi::version_number();
    let source_id = crate::capi::source_id();
    let listed = VERIFIED
        .iter()
        .any(|build| build.number == found && build.source_id == source_id);
    match check_linked() {
        Ok(BuildStatus::Verified) => {
            assert!(found >= MINIMUM_SQLITE_VERSION);
            assert!(listed, "{found} {source_id} is not listed");
        }
        Ok(BuildStatus::Untested {
            version,
            source_id: observed_id,
        }) => {
            assert!(found >= MINIMUM_SQLITE_VERSION);
            assert!(!listed, "{found} {source_id} is listed");
            assert_eq!((version, observed_id.as_str()), (found, source_id.as_str()));
        }
        Err(OpenError::SqliteBuild {
            found: refused,
            source_id: refused_id,
            minimum,
        }) => {
            assert!(
                found < MINIMUM_SQLITE_VERSION,
                "{found} {source_id} meets the minimum but was refused"
            );
            assert_eq!((refused, refused_id.as_str()), (found, source_id.as_str()));
            assert_eq!(minimum, MINIMUM_SQLITE_VERSION);
        }
        Err(other) => panic!("not a build refusal: {other:?}"),
    }
}

#[test]
fn every_listed_build_is_verified() {
    for build in VERIFIED {
        assert_eq!(
            check(build.number, build.source_id).unwrap(),
            BuildStatus::Verified
        );
    }
    let numbers = VERIFIED.map(|build| build.number);
    assert!(
        numbers
            .iter()
            .zip(numbers.iter().skip(1))
            .all(|(a, b)| a < b),
        "oldest first, one entry per version"
    );
    assert!(
        numbers.first() >= Some(&MINIMUM_SQLITE_VERSION),
        "nothing older than 3.51.3, whose predecessor shipped a WAL-reset bug"
    );
}

#[test]
fn sqlite_below_the_minimum_is_refused() {
    let [_, _, _, _, newest] = VERIFIED;
    let wal_reset_bug = check(3_051_002, newest.source_id);
    assert!(
        matches!(
            wal_reset_bug,
            Err(OpenError::SqliteBuild {
                found: 3_051_002,
                minimum: MINIMUM_SQLITE_VERSION,
                ..
            })
        ),
        "{wal_reset_bug:?}"
    );
    let old_system = check(3_045_001, "2024-01-30 16:01:20 e876e51a");
    assert!(
        matches!(
            old_system,
            Err(OpenError::SqliteBuild {
                found: 3_045_001,
                minimum: MINIMUM_SQLITE_VERSION,
                ..
            })
        ),
        "{old_system:?}"
    );
}

#[test]
fn newer_and_unrecognized_builds_at_or_above_the_minimum_are_accepted_as_untested() {
    let distro_min = check(3_051_003, "2026-03-13 10:38:09 distro-patch");
    assert_eq!(
        distro_min.unwrap(),
        BuildStatus::Untested {
            version: 3_051_003,
            source_id: "2026-03-13 10:38:09 distro-patch".to_owned(),
        }
    );

    let [_, _, _, _, newest] = VERIFIED;
    let patched_newest = check(newest.number, "2026-10-16 14:45:20 0000");
    assert_eq!(
        patched_newest.unwrap(),
        BuildStatus::Untested {
            version: newest.number,
            source_id: "2026-10-16 14:45:20 0000".to_owned(),
        }
    );

    let future = check(3_055_000, "2027-01-15 00:00:00 future");
    assert_eq!(
        future.unwrap(),
        BuildStatus::Untested {
            version: 3_055_000,
            source_id: "2027-01-15 00:00:00 future".to_owned(),
        }
    );
}

#[test]
fn the_refusal_names_the_build_found_and_the_minimum() {
    let message = check(3_045_001, "2024-01-30 16:01:20 e876e51a")
        .unwrap_err()
        .to_string();
    assert!(message.contains("3.45.1"), "{message}");
    assert!(
        message.contains("2024-01-30 16:01:20 e876e51a"),
        "{message}"
    );
    assert!(message.contains("3.51.3"), "{message}");
}
