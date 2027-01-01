//! What this library says it can run
//! (specs/lakehouse/modules/06h-lake-io-frame.md, "Support record v1").

use anvai_io_contracts::support::{BuildIdentity, SupportRecord};

/// The record of the loaded library. It performs no I/O and needs no grant.
///
/// The list is empty, because no executor for scan units exists. An entry may
/// be added only together with the tests of its complete profile.
///
/// The release build sets `ANVAI_LAKE_IO_SOURCE_COMMIT` and
/// `ANVAI_LAKE_IO_BUILD_SETTINGS` when it compiles an unchanged tree. Any
/// other build has no identity, and so could not be admitted even with entries.
///
/// # Panics
///
/// Never. An empty list is valid with and without an identity.
#[must_use]
pub fn support_record() -> SupportRecord {
    let build = identity(
        option_env!("ANVAI_LAKE_IO_SOURCE_COMMIT"),
        option_env!("ANVAI_LAKE_IO_BUILD_SETTINGS"),
    );
    SupportRecord::new(build, Vec::new()).expect("an empty list is valid")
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
    use anvai_io_contracts::support::{admit, ReaderProfile, ScanUnitSupport, SupportRefusal};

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
        let qualified = SupportRecord::new(build.clone(), vec![entry]).unwrap();
        let loaded = SupportRecord::new(build, loaded.scan_units().to_vec()).unwrap();
        assert_eq!(
            admit(&qualified, &loaded, &profile, SCAN_UNIT_VERSION),
            Err(SupportRefusal::Unsupported)
        );
    }
}
