//! What this library says it can run
//! (specs/lakehouse/modules/06h-lake-io-frame.md, "Support record v1").

use anvai_io_contracts::support::{BuildIdentity, ScanUnitSupport, SupportRecord};

/// The record of the loaded library. It performs no I/O and needs no grant.
///
/// The release build sets `ANVAI_LAKE_IO_SOURCE_COMMIT` and
/// `ANVAI_LAKE_IO_BUILD_SETTINGS` when it compiles an unchanged tree. Any
/// other build has no identity and lists nothing. A missing or malformed
/// variable is not an error here, so the release build must check that the
/// record names the build it meant.
///
/// # Panics
///
/// Panics if an entry in this source breaks a rule of the record. There is
/// none now.
#[must_use]
pub fn support_record() -> SupportRecord {
    let build = identity(
        option_env!("ANVAI_LAKE_IO_SOURCE_COMMIT"),
        option_env!("ANVAI_LAKE_IO_BUILD_SETTINGS"),
    );
    record(build, entries())
}

/// What this source can run, whichever build it ends up in. The list is empty,
/// because no executor for scan units exists. An entry may be added only
/// together with the tests of its complete profile.
fn entries() -> Vec<ScanUnitSupport> {
    Vec::new()
}

fn record(build: Option<BuildIdentity>, mut entries: Vec<ScanUnitSupport>) -> SupportRecord {
    if build.is_none() {
        entries.clear();
    }
    SupportRecord::new(build, entries).expect("the entries in this source are valid")
}

/// Both parts, well formed, or no identity at all.
fn identity(commit: Option<&str>, settings: Option<&str>) -> Option<BuildIdentity> {
    let build = BuildIdentity {
        source_commit: commit?.to_owned(),
        settings: settings?.to_owned(),
    };
    SupportRecord::new(Some(build), Vec::new())
        .ok()?
        .build()
        .cloned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use anvai_io_contracts::scan_unit::SCAN_UNIT_VERSION;
    use anvai_io_contracts::support::{admit, ReaderProfile, SupportRefusal};

    const COMMIT: &str = "0123456789abcdef0123456789abcdef01234567";

    #[test]
    fn an_identity_needs_both_well_formed_parts() {
        let settings = "ab".repeat(32);
        let build = identity(Some(COMMIT), Some(&settings)).unwrap();
        assert_eq!(
            (build.source_commit.as_str(), build.settings.as_str()),
            (COMMIT, settings.as_str())
        );
        for (commit, settings) in [
            (None, Some(settings.as_str())),
            (Some(COMMIT), None),
            (Some(""), Some(settings.as_str())),
            (Some(&COMMIT[1..]), Some(settings.as_str())),
            (
                Some("0123456789abcdef0123456789abcdef01234567-dirty"),
                Some(settings.as_str()),
            ),
            (Some(COMMIT), Some("")),
        ] {
            assert_eq!(identity(commit, settings), None, "{commit:?} {settings:?}");
        }
    }

    // CI sets neither variable. Run this with both set to check their names.
    #[test]
    fn the_record_names_the_build_that_was_passed_in() {
        let loaded = support_record();
        if let (Some(commit), Some(settings)) = (
            option_env!("ANVAI_LAKE_IO_SOURCE_COMMIT"),
            option_env!("ANVAI_LAKE_IO_BUILD_SETTINGS"),
        ) {
            let build = loaded.build().unwrap();
            assert_eq!(
                (&*build.source_commit, &*build.settings),
                (commit, settings)
            );
        } else {
            assert_eq!(loaded.build(), None);
        }
    }

    // `record` leaves the entries out of a build without an identity, as in CI.
    #[test]
    fn the_entries_are_valid_and_there_are_none_yet() {
        let build = identity(Some(COMMIT), Some(&"ab".repeat(32)));
        assert!(build.is_some());
        assert_eq!(record(build, entries()).scan_units(), []);
    }

    #[test]
    fn this_library_runs_no_scan_unit_even_if_a_release_lists_one() {
        let loaded = support_record();
        assert_eq!(loaded.scan_units(), []);
        assert_eq!(
            SupportRecord::decode(&loaded.encode().unwrap()).unwrap(),
            loaded
        );
        let part = || "x".to_owned();
        let profile = ReaderProfile {
            target: part(),
            architecture: part(),
            binding: part(),
            operation: part(),
            resolver: part(),
            storage: part(),
            authorization: part(),
            format: part(),
            deletes: part(),
            delivery: part(),
        };
        // The best case for admission: the release names this very build.
        let build = loaded
            .build()
            .cloned()
            .or_else(|| identity(Some(COMMIT), Some(&"ab".repeat(32))));
        let entry = ScanUnitSupport {
            profile: profile.clone(),
            versions: vec![SCAN_UNIT_VERSION],
        };
        // Without an identity even a listed entry is left out.
        assert_eq!(record(None, vec![entry.clone()]).scan_units(), []);
        assert_eq!(
            record(build.clone(), vec![entry.clone()])
                .scan_units()
                .len(),
            1
        );
        let qualified = SupportRecord::new(build.clone(), vec![entry]).unwrap();
        let loaded = SupportRecord::new(build, loaded.scan_units().to_vec()).unwrap();
        assert_eq!(
            admit(&qualified, &loaded, &profile, SCAN_UNIT_VERSION),
            Err(SupportRefusal::Unsupported)
        );
    }
}
