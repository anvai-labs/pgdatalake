//! What a provider error becomes, and what a read error must not repeat.
use super::*;
use object_store::Error as Provider;

fn plain(error: Provider) -> StorageError {
    provider_error(error)
}

fn read(error: Provider) -> StorageError {
    provider_read_error(error)
}

const PATH: &str = "warehouse/part.parquet";
/// Provider messages can hold a signed URL.
const BODY: &str = "https://store/part.parquet?X-Amz-Signature=secret";

type Named = fn(String, Box<dyn std::error::Error + Send + Sync>) -> Provider;

const NAMED: [(Named, &str, &str); 6] = [
    (
        |path, source| Provider::NotFound { path, source },
        "object not found: PATH: BODY",
        "object not found: PATH: BODY",
    ),
    (
        |path, source| Provider::Precondition { path, source },
        "storage precondition failed: PATH: BODY",
        "storage precondition failed: object is not the one the condition named",
    ),
    (
        |path, source| Provider::PermissionDenied { path, source },
        "storage IO error: The operation lacked the necessary privileges to complete for path PATH: BODY",
        "storage read denied: object provider denied access",
    ),
    (
        |path, source| Provider::Unauthenticated { path, source },
        "storage IO error: The operation lacked valid authentication credentials for path PATH: BODY",
        "storage read denied: object provider rejected authentication",
    ),
    (
        |path, source| Provider::AlreadyExists { path, source },
        "storage IO error: Object at location PATH already exists: BODY",
        "storage IO error: Object at location PATH already exists: BODY",
    ),
    (
        |_, source| Provider::Generic {
            store: "S3",
            source,
        },
        "storage IO error: Generic S3 error: BODY",
        "storage IO error: Generic S3 error: BODY",
    ),
];

#[test]
fn provider_errors_keep_their_meaning() {
    for (make, as_plain, as_read) in NAMED {
        let make = || make(PATH.into(), BODY.into());
        let expected = |text: &str| text.replace("PATH", PATH).replace("BODY", BODY);
        assert_eq!(plain(make()).to_string(), expected(as_plain));
        assert_eq!(read(make()).to_string(), expected(as_read));
    }
}

/// A refused read names neither the object nor what the provider said.
#[test]
fn a_refused_read_repeats_nothing_from_the_provider() {
    for (make, _, as_read) in NAMED.iter().filter(|(_, _, text)| !text.contains("BODY")) {
        let text = read(make(PATH.into(), BODY.into())).to_string();
        assert!(
            !text.contains(PATH) && !text.contains("secret"),
            "{as_read}"
        );
    }
}
