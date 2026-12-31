//! Immutable storage-price snapshots for the host's read-policy selector.
//! Provider and meter identities come from verified deployment configuration.

use std::collections::BTreeMap;
use std::fmt;
use std::fs::File;
use std::io::{self, Read};
use std::path::Path;
use std::sync::{Arc, PoisonError, RwLock};

use serde::{Deserialize, Serialize};

use crate::float_conv::u64_to_f64;

const MAX_CATALOG_BYTES: usize = 1024 * 1024;
const BUILTIN_CATALOG: &[u8] = include_bytes!("read_pricing_defaults.json");

/// The protocol family visible in an admitted object locator. This identifies
/// available routing adapters without attesting a cloud account or tariff.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StorageFamily {
    S3Compatible,
    AzureDataLake,
    AzureBlob,
    OneLake,
    Gcs,
    Local,
    Unknown,
}

impl StorageFamily {
    #[must_use]
    pub fn from_location(location: &str) -> Self {
        if location.starts_with('/') {
            return Self::Local;
        }
        let Ok(uri) = reqwest::Url::parse(location) else {
            return Self::Unknown;
        };
        if uri.scheme() == "file" {
            return if uri.host_str().is_none_or(|host| host == "localhost") {
                Self::Local
            } else {
                Self::Unknown
            };
        }
        let Some(host) = uri.host_str().filter(|host| !host.is_empty()) else {
            return Self::Unknown;
        };
        match uri.scheme() {
            "s3" | "s3a" | "s3n" => Self::S3Compatible,
            "gs" => Self::Gcs,
            "abfs" | "abfss" | "wasb" | "wasbs"
                if host
                    .to_ascii_lowercase()
                    .trim_end_matches('.')
                    .ends_with(".fabric.microsoft.com") =>
            {
                Self::OneLake
            }
            "abfs" | "abfss" => Self::AzureDataLake,
            "wasb" | "wasbs" => Self::AzureBlob,
            _ => Self::Unknown,
        }
    }

    fn accepts(self, provider: StorageProvider) -> bool {
        matches!(
            (self, provider),
            (Self::S3Compatible, StorageProvider::AwsS3)
                | (
                    Self::AzureDataLake | Self::AzureBlob,
                    StorageProvider::AzureBlob
                )
                | (Self::Gcs, StorageProvider::Gcs)
                | (Self::Local, StorageProvider::Local)
        )
    }
}

/// Optional billing evidence supplied by the host after storage admission.
/// A proxy address or URI scheme alone is insufficient for either case.
#[derive(Clone, Copy, Debug)]
pub enum VerifiedPricing<'a> {
    Cloud(&'a PricingScope),
    Emulator,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum StorageProvider {
    AwsS3,
    AzureBlob,
    Gcs,
    Local,
}

/// The host resolves these values for the actual route and account. In
/// particular, an S3-compatible endpoint does not establish AWS pricing.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(deny_unknown_fields)]
pub struct PricingScope {
    pub provider: StorageProvider,
    #[serde(default)]
    pub region: String,
    #[serde(default)]
    pub storage_class: String,
    #[serde(default)]
    pub route: String,
    /// For example Azure account kind and redundancy or GCS namespace mode.
    #[serde(default)]
    pub variant: String,
    /// Required for Azure because the Blob and Data Lake endpoints bill
    /// different operation units even for the same account and tier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_family: Option<StorageFamily>,
}

impl PricingScope {
    fn valid_cloud_scope(&self) -> bool {
        self.provider != StorageProvider::Local
            && [
                &self.region,
                &self.storage_class,
                &self.route,
                &self.variant,
            ]
            .iter()
            .all(|value| !value.trim().is_empty())
            && self
                .storage_family
                .map_or(self.provider != StorageProvider::AzureBlob, |family| {
                    family.accepts(self.provider)
                })
    }
}

/// Provider billing meters. Drivers translate API operations to these meters
/// after accounting for retries and provider-specific billing rules.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum StorageMeter {
    Read,
    List,
    ListCreateContainer,
    IterativeRead,
    IterativeWrite,
    Write,
    Other,
    ClassA,
    ClassB,
    ClassC,
    ClassD,
    TransferBytes,
    RetrievalBytes,
}

impl StorageMeter {
    fn supported(self, provider: StorageProvider) -> bool {
        use StorageMeter as M;
        use StorageProvider as P;
        match provider {
            P::AwsS3 => matches!(
                self,
                M::Read | M::List | M::Write | M::Other | M::TransferBytes | M::RetrievalBytes
            ),
            P::AzureBlob => matches!(
                self,
                M::Read
                    | M::ListCreateContainer
                    | M::IterativeRead
                    | M::IterativeWrite
                    | M::Write
                    | M::Other
                    | M::TransferBytes
                    | M::RetrievalBytes
            ),
            P::Gcs => matches!(
                self,
                M::ClassA
                    | M::ClassB
                    | M::ClassC
                    | M::ClassD
                    | M::TransferBytes
                    | M::RetrievalBytes
            ),
            P::Local => false,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rate {
    /// Number of operations or bytes per priced unit, as specified by the SKU.
    units: u64,
    usd: f64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Profile {
    scope: PricingScope,
    effective_date: String,
    source: String,
    currency: String,
    rates: BTreeMap<StorageMeter, Rate>,
    #[serde(skip)]
    revision: Arc<str>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Document {
    version: u32,
    revision: String,
    profiles: Vec<Profile>,
}

#[derive(Debug)]
pub enum PricingError {
    Json(serde_json::Error),
    Io(io::Error),
    Invalid(&'static str),
}

impl fmt::Display for PricingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Json(error) => write!(f, "invalid pricing catalog JSON: {error}"),
            Self::Io(error) => write!(f, "could not read pricing catalog: {error}"),
            Self::Invalid(reason) => f.write_str(reason),
        }
    }
}

impl std::error::Error for PricingError {}

pub struct PriceCatalog {
    revision: String,
    profiles: BTreeMap<PricingScope, Profile>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct TariffProvenance<'a> {
    pub scope: &'a PricingScope,
    pub revision: &'a str,
    pub source: &'a str,
    pub effective_date: &'a str,
}

#[derive(Debug, PartialEq, Serialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum PriceQuote<'a> {
    /// File-backed work has zero object API tariff and competes on latency and resources.
    LatencyOnly,
    /// Keep the qualified cloud policy when the price or billing coverage is unknown.
    Unpriced,
    Priced {
        tariff: TariffProvenance<'a>,
        api_usd: f64,
        retrieval_usd: f64,
        transfer_usd: f64,
    },
}

impl Default for PriceCatalog {
    fn default() -> Self {
        Self::decode(BUILTIN_CATALOG).expect("checked-in storage pricing catalog")
    }
}

impl PriceCatalog {
    /// An external profile replaces the entire matching built-in profile.
    /// Other built-in profiles remain available.
    ///
    /// # Errors
    ///
    /// Returns `PricingError::Invalid` when `bytes` exceed 1 MiB, when the
    /// version or revision is not supported, or when a profile is invalid or
    /// its scope repeated, and `PricingError::Json` when `bytes` are not a
    /// pricing document.
    pub fn from_json(bytes: &[u8]) -> Result<Self, PricingError> {
        let mut configured = Self::decode(bytes)?;
        let defaults = Self::default();
        for (scope, profile) in defaults.profiles {
            configured.profiles.entry(scope).or_insert(profile);
        }
        Ok(configured)
    }

    fn decode(bytes: &[u8]) -> Result<Self, PricingError> {
        if bytes.len() > MAX_CATALOG_BYTES {
            return Err(PricingError::Invalid("pricing catalog exceeds 1 MiB"));
        }
        let doc: Document = serde_json::from_slice(bytes).map_err(PricingError::Json)?;
        if doc.version != 1 || doc.revision.trim().is_empty() {
            return Err(PricingError::Invalid(
                "unsupported pricing catalog version or revision",
            ));
        }
        let revision = Arc::from(doc.revision.as_str());
        let mut profiles = BTreeMap::new();
        for mut profile in doc.profiles {
            if !profile.scope.valid_cloud_scope()
                || profile.effective_date.trim().is_empty()
                || profile.source.trim().is_empty()
                || profile.currency != "USD"
                || profile.rates.is_empty()
                || profile.rates.iter().any(|(meter, rate)| {
                    !meter.supported(profile.scope.provider)
                        || rate.units == 0
                        || !rate.usd.is_finite()
                        || rate.usd < 0.0
                })
            {
                return Err(PricingError::Invalid("invalid storage pricing profile"));
            }
            profile.revision = Arc::clone(&revision);
            if profiles.insert(profile.scope.clone(), profile).is_some() {
                return Err(PricingError::Invalid("duplicate storage pricing scope"));
            }
        }
        Ok(Self {
            revision: doc.revision,
            profiles,
        })
    }

    /// Read a catalog from the file at `path`, as [`Self::from_json`] reads its
    /// bytes.
    ///
    /// # Errors
    ///
    /// Returns `PricingError::Io` when the file cannot be opened or read, and
    /// every error of [`Self::from_json`] for its content.
    pub fn from_file(path: &Path) -> Result<Self, PricingError> {
        let mut bytes = Vec::new();
        File::open(path)
            .map_err(PricingError::Io)?
            .take(MAX_CATALOG_BYTES as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(PricingError::Io)?;
        Self::from_json(&bytes)
    }

    /// The matching profile may come from the embedded catalog even when an
    /// external catalog supplies the revision of this combined snapshot.
    #[must_use]
    pub fn provenance(&self, scope: &PricingScope) -> Option<TariffProvenance<'_>> {
        self.profiles.get(scope).map(Profile::provenance)
    }

    #[must_use]
    pub fn revision(&self) -> &str {
        &self.revision
    }

    /// Quote an admitted locator. Emulators keep their measured API shape
    /// and select by latency when there is no bill. To model a hypothetical
    /// cloud deployment, use `quote` explicitly with that deployment scope.
    /// Pass `None` when billable usage is unknown.
    #[must_use]
    pub fn quote_location(
        &self,
        location: &str,
        verification: Option<VerifiedPricing<'_>>,
        usage: Option<&BTreeMap<StorageMeter, u64>>,
    ) -> PriceQuote<'_> {
        let family = StorageFamily::from_location(location);
        match (verification, usage) {
            (Some(VerifiedPricing::Cloud(scope)), Some(usage))
                if scope.provider != StorageProvider::Local
                    && family.accepts(scope.provider)
                    && scope
                        .storage_family
                        .is_none_or(|expected| family == expected) =>
            {
                self.quote(scope, usage)
            }
            (Some(VerifiedPricing::Emulator), _) if family != StorageFamily::Unknown => {
                PriceQuote::LatencyOnly
            }
            (None, usage)
                if family == StorageFamily::Local
                    && usage.is_none_or(|usage| usage.values().all(|count| *count == 0)) =>
            {
                PriceQuote::LatencyOnly
            }
            _ => PriceQuote::Unpriced,
        }
    }

    /// Counts are already classified billable units. An omitted meter means
    /// measured zero. The host declines the quote when usage coverage is unknown.
    #[must_use]
    pub fn quote(
        &self,
        scope: &PricingScope,
        usage: &BTreeMap<StorageMeter, u64>,
    ) -> PriceQuote<'_> {
        if scope.provider == StorageProvider::Local {
            return if usage.values().all(|count| *count == 0) {
                PriceQuote::LatencyOnly
            } else {
                PriceQuote::Unpriced
            };
        }
        let Some(profile) = self.profiles.get(scope) else {
            return PriceQuote::Unpriced;
        };
        let (mut api_usd, mut retrieval_usd, mut transfer_usd) = (0.0, 0.0, 0.0);
        for (&meter, &count) in usage {
            if count == 0 {
                continue;
            }
            let Some(rate) = profile.rates.get(&meter) else {
                return PriceQuote::Unpriced;
            };
            // Cost is an estimate in USD: each count rounds to the nearest float8.
            let amount = u64_to_f64(count) / u64_to_f64(rate.units) * rate.usd;
            match meter {
                StorageMeter::TransferBytes => transfer_usd += amount,
                StorageMeter::RetrievalBytes => retrieval_usd += amount,
                _ => api_usd += amount,
            }
        }
        if !(api_usd + retrieval_usd + transfer_usd).is_finite() {
            return PriceQuote::Unpriced;
        }
        PriceQuote::Priced {
            tariff: profile.provenance(),
            api_usd,
            retrieval_usd,
            transfer_usd,
        }
    }
}

impl Profile {
    fn provenance(&self) -> TariffProvenance<'_> {
        TariffProvenance {
            scope: &self.scope,
            revision: &self.revision,
            source: &self.source,
            effective_date: &self.effective_date,
        }
    }
}

/// Server and embedded hosts load configuration outside scan, planner and
/// execution hot paths. Each decision pins one immutable catalog.
#[derive(Default)]
pub struct PricingHandle(RwLock<Arc<PriceCatalog>>);

impl PricingHandle {
    #[must_use]
    pub fn new(catalog: PriceCatalog) -> Self {
        Self(RwLock::new(Arc::new(catalog)))
    }

    /// The built-in catalog, or the one in the file at `path` if there is one.
    ///
    /// # Errors
    ///
    /// Fails as [`PriceCatalog::from_file`] does when `path` is given.
    pub fn load(path: Option<&Path>) -> Result<Self, PricingError> {
        path.map_or_else(
            || Ok(Self::default()),
            |path| PriceCatalog::from_file(path).map(Self::new),
        )
    }

    #[must_use]
    pub fn snapshot(&self) -> Arc<PriceCatalog> {
        Arc::clone(&self.0.read().unwrap_or_else(PoisonError::into_inner))
    }

    /// Validate a replacement before swapping it in. Existing snapshots and
    /// the current catalog on parse failure remain usable.
    ///
    /// # Errors
    ///
    /// Fails as [`PriceCatalog::from_json`] does; the current catalog then
    /// stays.
    pub fn refresh_json(&self, bytes: &[u8]) -> Result<(), PricingError> {
        let next = Arc::new(PriceCatalog::from_json(bytes)?);
        *self.0.write().unwrap_or_else(PoisonError::into_inner) = next;
        Ok(())
    }

    /// As [`Self::refresh_json`], from the file at `path`.
    ///
    /// # Errors
    ///
    /// Fails as [`PriceCatalog::from_file`] does; the current catalog then
    /// stays.
    pub fn refresh_file(&self, path: &Path) -> Result<(), PricingError> {
        let next = Arc::new(PriceCatalog::from_file(path)?);
        *self.0.write().unwrap_or_else(PoisonError::into_inner) = next;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_poisoned_price_handle_still_reads_and_refreshes() {
        let prices = PricingHandle::default();
        let before = prices.snapshot();
        crate::test_poison::poison(|| prices.0.write());
        assert!(Arc::ptr_eq(&prices.snapshot(), &before));
        prices.refresh_json(&config("next", 1.0)).unwrap();
        assert!(!Arc::ptr_eq(&prices.snapshot(), &before));
    }

    fn scope(provider: StorageProvider) -> PricingScope {
        PricingScope {
            provider,
            region: "region".into(),
            storage_class: "tier".into(),
            route: "route".into(),
            variant: "variant".into(),
            storage_family: (provider == StorageProvider::AzureBlob)
                .then_some(StorageFamily::AzureBlob),
        }
    }

    fn config(revision: &str, price: f64) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({
            "version": 1, "revision": revision,
            "profiles": [{
                "scope": scope(StorageProvider::AzureBlob),
                "currency": "USD", "source": "fixture", "effective_date": "2026-12-04",
                "rates": {"read": {"units": 10_000, "usd": price},
                          "transfer_bytes": {"units": 1, "usd": 0}}
            }]
        }))
        .unwrap()
    }

    #[test]
    fn exact_scope_and_explicit_local_fallback() {
        let azure = scope(StorageProvider::AzureBlob);
        let catalog = PriceCatalog::from_json(&config("a", 0.04)).unwrap();
        assert_eq!(
            catalog.quote(&azure, &BTreeMap::from([(StorageMeter::Read, 10_000)])),
            PriceQuote::Priced {
                tariff: TariffProvenance {
                    scope: &azure,
                    revision: "a",
                    source: "fixture",
                    effective_date: "2026-12-04",
                },
                api_usd: 0.04,
                retrieval_usd: 0.0,
                transfer_usd: 0.0
            }
        );
        assert_eq!(
            catalog.quote(
                &azure,
                &BTreeMap::from([(StorageMeter::ListCreateContainer, 1)])
            ),
            PriceQuote::Unpriced
        );
        assert_eq!(
            catalog.quote(&scope(StorageProvider::Gcs), &BTreeMap::new()),
            PriceQuote::Unpriced
        );
        assert_eq!(
            catalog.quote(&scope(StorageProvider::Local), &BTreeMap::new()),
            PriceQuote::LatencyOnly
        );
    }

    #[test]
    fn atomic_refresh_pins_current_queries_and_declines_invalid_replacements() {
        let handle = PricingHandle::load(None).unwrap();
        let initial = handle.snapshot();
        handle.refresh_json(&config("a", 0.04)).unwrap();
        let a = handle.snapshot();
        assert!(handle.refresh_json(b"{").is_err());
        assert_eq!(handle.snapshot().revision(), "a");
        handle.refresh_json(&config("b", 0.08)).unwrap();
        assert_eq!(handle.snapshot().revision(), "b");
        assert_eq!(a.revision(), "a");
        assert_eq!(initial.revision(), "public-storage-usd-2026-12-04");
    }

    #[test]
    fn lakekeeper_schemes_distinguish_family_from_pricing() {
        let fixtures = [
            ("s3://warehouse/table", StorageFamily::S3Compatible),
            ("s3a://warehouse/table", StorageFamily::S3Compatible),
            ("s3n://warehouse/table", StorageFamily::S3Compatible),
            (
                "abfs://files@account.dfs.core.windows.net/table",
                StorageFamily::AzureDataLake,
            ),
            (
                "abfss://files@account.dfs.core.windows.net/table",
                StorageFamily::AzureDataLake,
            ),
            (
                "wasbs://files@account.blob.core.windows.net/table",
                StorageFamily::AzureBlob,
            ),
            (
                "abfss://workspace@onelake.dfs.fabric.microsoft.com/item",
                StorageFamily::OneLake,
            ),
            ("gs://warehouse/table", StorageFamily::Gcs),
            ("file:///data/table", StorageFamily::Local),
            ("/data/table", StorageFamily::Local),
            ("file://remote/data/table", StorageFamily::Unknown),
            ("alds://warehouse/table", StorageFamily::Unknown),
            (
                "https://catalog.example/metadata.json",
                StorageFamily::Unknown,
            ),
        ];
        for (loc, family) in fixtures {
            assert_eq!(StorageFamily::from_location(loc), family, "{loc}");
        }

        let catalog = PriceCatalog::default();
        let usage = BTreeMap::from([(StorageMeter::Read, 1000)]);
        let locator = "s3://warehouse/table";
        assert_eq!(
            catalog.quote_location(locator, None, Some(&usage)),
            PriceQuote::Unpriced
        );
        assert_eq!(
            catalog.quote_location(locator, Some(VerifiedPricing::Emulator), Some(&usage)),
            PriceQuote::LatencyOnly
        );
        assert_eq!(
            catalog.quote_location("file:///data/table", None, None),
            PriceQuote::LatencyOnly
        );
    }

    /// The Azure Data Lake profile prices its own endpoint only: neither the
    /// Blob endpoint nor `OneLake` borrows it.
    fn assert_azure_is_priced_by_family_and_endpoint(catalog: &PriceCatalog) {
        let azure = PricingScope {
            provider: StorageProvider::AzureBlob,
            region: "eastus".into(),
            storage_class: "hot".into(),
            route: "same-region-direct".into(),
            variant: "adls-gen2-hns-lrs".into(),
            storage_family: Some(StorageFamily::AzureDataLake),
        };
        assert_eq!(
            catalog.quote_location(
                "abfss://files@account.dfs.core.windows.net/table",
                Some(VerifiedPricing::Cloud(&azure)),
                Some(&BTreeMap::from([(StorageMeter::IterativeRead, 10_000)]))
            ),
            PriceQuote::Priced {
                tariff: catalog.provenance(&azure).unwrap(),
                api_usd: 0.065,
                retrieval_usd: 0.0,
                transfer_usd: 0.0
            }
        );
        assert_eq!(
            catalog.quote_location(
                "wasbs://files@account.blob.core.windows.net/table",
                Some(VerifiedPricing::Cloud(&azure)),
                Some(&BTreeMap::from([(StorageMeter::Read, 10_000)]))
            ),
            PriceQuote::Unpriced
        );
        assert_eq!(
            catalog.quote_location(
                "abfss://workspace@onelake.dfs.fabric.microsoft.com/item",
                Some(VerifiedPricing::Cloud(&azure)),
                Some(&BTreeMap::new())
            ),
            PriceQuote::Unpriced
        );
    }

    #[test]
    fn default_price_profiles_require_exact_verified_cloud_scope() {
        let catalog = PriceCatalog::default();
        let aws = PricingScope {
            provider: StorageProvider::AwsS3,
            region: "us-east-1".into(),
            storage_class: "standard".into(),
            route: "same-region-gateway".into(),
            variant: "general-purpose".into(),
            storage_family: None,
        };
        let aws_usage = BTreeMap::from([
            (StorageMeter::List, 1000),
            (StorageMeter::TransferBytes, 123),
        ]);
        let s3 = "s3://warehouse/table";
        assert_eq!(
            catalog.quote_location(s3, Some(VerifiedPricing::Cloud(&aws)), Some(&aws_usage)),
            PriceQuote::Priced {
                tariff: TariffProvenance {
                    scope: &aws,
                    revision: "public-storage-usd-2026-12-04",
                    source: "https://aws.amazon.com/s3/pricing/",
                    effective_date: "2026-12-04",
                },
                api_usd: 0.005,
                retrieval_usd: 0.0,
                transfer_usd: 0.0
            }
        );
        assert_eq!(
            catalog.quote_location(s3, Some(VerifiedPricing::Cloud(&aws)), None),
            PriceQuote::Unpriced
        );
        assert_eq!(
            catalog.quote_location(
                "gs://warehouse/table",
                Some(VerifiedPricing::Cloud(&aws)),
                Some(&aws_usage)
            ),
            PriceQuote::Unpriced
        );
        let different_route = PricingScope {
            route: "cross-region".into(),
            ..aws.clone()
        };
        assert_eq!(
            catalog.quote_location(
                s3,
                Some(VerifiedPricing::Cloud(&different_route)),
                Some(&aws_usage)
            ),
            PriceQuote::Unpriced
        );
        let configured = PriceCatalog::from_json(&serde_json::to_vec(&serde_json::json!({
            "version": 1, "revision": "account", "profiles": [{
                "scope": aws, "effective_date": "2026-12-04", "source": "account", "currency": "USD",
                "rates": {"read": {"units": 1000, "usd": 0.001}}
            }]
        })).unwrap()).unwrap();
        // An account override replaces the whole profile. Do not borrow a
        // missing rate from another revision or pricing contract.
        assert_eq!(configured.quote(&aws, &aws_usage), PriceQuote::Unpriced);
        assert_eq!(configured.provenance(&aws).unwrap().revision, "account");

        let gcs = PricingScope {
            provider: StorageProvider::Gcs,
            region: "us-central1".into(),
            storage_class: "standard".into(),
            route: "same-location".into(),
            variant: "hierarchical-namespace".into(),
            storage_family: None,
        };
        assert_eq!(
            configured.quote_location(
                "gs://warehouse/table",
                Some(VerifiedPricing::Cloud(&gcs)),
                Some(&BTreeMap::from([(StorageMeter::ClassB, 1000)]))
            ),
            PriceQuote::Priced {
                tariff: TariffProvenance {
                    scope: &gcs,
                    revision: "public-storage-usd-2026-12-04",
                    source: "https://cloud.google.com/storage/pricing",
                    effective_date: "2026-12-04",
                },
                api_usd: 0.0005,
                retrieval_usd: 0.0,
                transfer_usd: 0.0
            }
        );
        assert_azure_is_priced_by_family_and_endpoint(&catalog);
    }

    #[test]
    fn file_configuration_and_failed_file_refresh() {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), config("first", 0.04)).unwrap();
        let handle = PricingHandle::load(Some(file.path())).unwrap();
        let first = handle.snapshot();
        assert_eq!(
            first.provenance(&scope(StorageProvider::AzureBlob)),
            Some(TariffProvenance {
                scope: &scope(StorageProvider::AzureBlob),
                revision: "first",
                source: "fixture",
                effective_date: "2026-12-04",
            })
        );
        std::fs::write(file.path(), b"incomplete refresh").unwrap();
        assert!(handle.refresh_file(file.path()).is_err());
        assert_eq!(handle.snapshot().revision(), "first");
        std::fs::write(file.path(), config("second", 0.06)).unwrap();
        handle.refresh_file(file.path()).unwrap();
        assert_eq!(handle.snapshot().revision(), "second");
        assert_eq!(first.revision(), "first");
    }
}
