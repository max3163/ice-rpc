//! Channel manifest carried in the iceoryx2 **service attributes** of the
//! response direction (`{channel}_resp`).
//!
//! The provider creates the response service once all of its services passed
//! `init()`, and writes the actual list of available services (`name:version`)
//! into its attributes. A consumer reads that list to obtain a per-service,
//! per-version verdict without sending a request.
//!
//! # Encoding
//!
//! One reserved attribute key, [`MANIFEST_ATTRIBUTE_KEY`], repeated up to
//! [`MANIFEST_MAX_ATTRIBUTES`] times. Each value is a comma-separated list of
//! `Name:version` entries, at most [`MANIFEST_VALUE_MAX_LEN`] bytes long.
//!
//! The key starts with `_`, which a logical service name cannot do (`#[service]`
//! rejects it), so no service name can collide with it.
//!
//! Decoding is **strict**: a missing key, a malformed entry, a duplicate name or
//! a value that is not valid UTF-8 is an error. There is no "empty means
//! legacy" fallback: a response service without a valid manifest is refused.

use std::fmt;

use iceoryx2::prelude::*;
use iceoryx2::service::attribute::{AttributeKey, AttributeValue};

/// Reserved attribute key carrying the service manifest.
pub(crate) const MANIFEST_ATTRIBUTE_KEY: &str = "_services";

/// Maximum length of one attribute value, matching iceoryx2's limit.
pub(crate) const MANIFEST_VALUE_MAX_LEN: usize = 256;

/// Maximum number of attributes, matching iceoryx2's `MAX_ATTRIBUTES`.
pub(crate) const MANIFEST_MAX_ATTRIBUTES: usize = 8;

/// Maximum length of a logical service name, matching `SERVICE_NAME_LEN`.
const SERVICE_NAME_MAX_LEN: usize = 64;

/// One service entry of a channel manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ManifestEntry {
    /// Logical service name.
    pub(crate) name: String,
    /// Interface version declared by the service.
    pub(crate) version: u16,
}

/// The list of services a provider registered on one channel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ChannelManifest {
    /// Entries sorted by name, so equality is independent of insertion order.
    entries: Vec<ManifestEntry>,
}

/// Why a manifest could not be encoded or decoded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ManifestError {
    /// A manifest must describe at least one service.
    Empty,
    /// The serialized list does not fit in the iceoryx2 attribute limits.
    TooLarge {
        /// Number of attributes needed.
        needed: usize,
        /// Number of attributes available.
        capacity: usize,
    },
    /// The reserved attribute key is absent: the response service has no
    /// manifest.
    Missing,
    /// An entry is malformed, duplicated or names an invalid service.
    InvalidEntry(String),
}

impl fmt::Display for ManifestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => f.write_str("a channel manifest must list at least one service"),
            Self::TooLarge { needed, capacity } => write!(
                f,
                "the channel manifest needs {needed} attributes but iceoryx2 allows {capacity}; \
                 split the group or shorten the service names"
            ),
            Self::Missing => f.write_str("the response service carries no service manifest"),
            Self::InvalidEntry(reason) => write!(f, "invalid channel manifest entry: {reason}"),
        }
    }
}

impl std::error::Error for ManifestError {}

/// Whether `name` is a valid logical service name (same rules as `#[service]`).
fn is_valid_service_name(name: &str) -> bool {
    if name.is_empty() || name.len() > SERVICE_NAME_MAX_LEN {
        return false;
    }
    let mut bytes = name.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    if !first.is_ascii_alphanumeric() {
        return false;
    }
    bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
}

impl ChannelManifest {
    /// Builds a manifest from the provider's registered services.
    ///
    /// Entries are canonicalized (sorted by name); an empty list, a duplicate
    /// name or an invalid service name is an error.
    pub(crate) fn from_services<I, S>(services: I) -> Result<Self, ManifestError>
    where
        I: IntoIterator<Item = (S, u16)>,
        S: AsRef<str>,
    {
        let mut entries = Vec::new();
        for (name, version) in services {
            let name = name.as_ref();
            if !is_valid_service_name(name) {
                return Err(ManifestError::InvalidEntry(format!(
                    "'{name}' is not a valid service name"
                )));
            }
            if entries
                .iter()
                .any(|entry: &ManifestEntry| entry.name == name)
            {
                return Err(ManifestError::InvalidEntry(format!(
                    "duplicate service name '{name}'"
                )));
            }
            entries.push(ManifestEntry {
                name: name.to_owned(),
                version,
            });
        }
        if entries.is_empty() {
            return Err(ManifestError::Empty);
        }
        entries.sort_by(|left, right| left.name.cmp(&right.name));
        Ok(Self { entries })
    }

    /// Serializes the manifest into iceoryx2 service attributes.
    ///
    /// The entries are packed into as few values as possible, never splitting
    /// an entry across two attributes.
    pub(crate) fn to_attributes(&self) -> Result<AttributeSpecifier, ManifestError> {
        if self.entries.is_empty() {
            return Err(ManifestError::Empty);
        }

        let key: AttributeKey = MANIFEST_ATTRIBUTE_KEY
            .try_into()
            .map_err(|_| ManifestError::InvalidEntry("invalid manifest key".to_string()))?;

        let mut chunks: Vec<String> = Vec::new();
        let mut current = String::new();
        for entry in &self.entries {
            let item = format!("{}:{}", entry.name, entry.version);
            if item.len() > MANIFEST_VALUE_MAX_LEN {
                return Err(ManifestError::InvalidEntry(format!(
                    "the entry '{item}' exceeds {MANIFEST_VALUE_MAX_LEN} bytes"
                )));
            }
            let extra = if current.is_empty() {
                item.len()
            } else {
                item.len() + 1
            };
            if !current.is_empty() && current.len() + extra > MANIFEST_VALUE_MAX_LEN {
                chunks.push(std::mem::take(&mut current));
            }
            if !current.is_empty() {
                current.push(',');
            }
            current.push_str(&item);
        }
        if !current.is_empty() {
            chunks.push(current);
        }

        if chunks.len() > MANIFEST_MAX_ATTRIBUTES {
            return Err(ManifestError::TooLarge {
                needed: chunks.len(),
                capacity: MANIFEST_MAX_ATTRIBUTES,
            });
        }

        let mut specifier = AttributeSpecifier::new();
        for (index, chunk) in chunks.into_iter().enumerate() {
            let value: AttributeValue = chunk
                .as_str()
                .try_into()
                .map_err(|_| ManifestError::InvalidEntry("invalid manifest value".to_string()))?;
            specifier = specifier
                .define(&key, &value)
                .map_err(|_| ManifestError::TooLarge {
                    needed: index + 1,
                    capacity: MANIFEST_MAX_ATTRIBUTES,
                })?;
        }
        Ok(specifier)
    }

    /// Decodes the manifest from the attributes of a response service.
    pub(crate) fn from_attributes(attributes: &AttributeSet) -> Result<Self, ManifestError> {
        let key: AttributeKey = MANIFEST_ATTRIBUTE_KEY
            .try_into()
            .map_err(|_| ManifestError::InvalidEntry("invalid manifest key".to_string()))?;

        let mut payload = String::new();
        let mut found = false;
        for attribute in attributes.iter() {
            if attribute.key() != &key {
                continue;
            }
            found = true;
            let value = std::str::from_utf8(attribute.value().as_bytes())
                .map_err(|_| ManifestError::InvalidEntry("non-UTF-8 manifest".to_string()))?;
            if value.is_empty() {
                return Err(ManifestError::InvalidEntry(
                    "empty manifest attribute".to_string(),
                ));
            }
            if !payload.is_empty() {
                payload.push(',');
            }
            payload.push_str(value);
        }
        if !found {
            return Err(ManifestError::Missing);
        }

        let mut services: Vec<(String, u16)> = Vec::new();
        for item in payload.split(',') {
            let (name, version) = item
                .split_once(':')
                .ok_or_else(|| ManifestError::InvalidEntry(format!("missing ':' in '{item}'")))?;
            if !is_valid_service_name(name) {
                return Err(ManifestError::InvalidEntry(format!(
                    "'{name}' is not a valid service name"
                )));
            }
            let version: u16 = version.parse().map_err(|_| {
                ManifestError::InvalidEntry(format!("invalid version '{version}' for '{name}'"))
            })?;
            services.push((name.to_owned(), version));
        }

        Self::from_services(services)
    }

    /// Returns `true` when the manifest lists `name` at exactly `version`.
    pub(crate) fn contains(&self, name: &str, version: u16) -> bool {
        self.entries
            .iter()
            .any(|entry| entry.name == name && entry.version == version)
    }

    /// Renders the manifest for diagnostics and error messages.
    pub(crate) fn describe(&self) -> String {
        self.entries
            .iter()
            .map(|entry| format!("{}:{}", entry.name, entry.version))
            .collect::<Vec<_>>()
            .join(",")
    }

    /// Number of services in the manifest.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key() -> AttributeKey {
        MANIFEST_ATTRIBUTE_KEY
            .try_into()
            .expect("the reserved key must fit")
    }

    fn value(text: &str) -> AttributeValue {
        text.try_into().expect("the test value must fit")
    }

    #[test]
    fn a_manifest_round_trips_through_attributes() {
        let manifest =
            ChannelManifest::from_services([("GetPerson", 1), ("SetPerson", 2)]).expect("valid");
        let specifier = manifest.to_attributes().expect("encodes");
        let decoded = ChannelManifest::from_attributes(specifier.attributes()).expect("decodes");
        assert_eq!(decoded, manifest);
        assert_eq!(decoded.len(), 2);
        assert!(decoded.contains("GetPerson", 1));
        assert!(decoded.contains("SetPerson", 2));
        assert!(!decoded.contains("GetPerson", 2));
        assert!(!decoded.contains("DeletePerson", 1));
    }

    #[test]
    fn entries_are_sorted_regardless_of_input_order() {
        let first = ChannelManifest::from_services([("Zeta", 1), ("Alpha", 1)]).expect("valid");
        let second = ChannelManifest::from_services([("Alpha", 1), ("Zeta", 1)]).expect("valid");
        assert_eq!(first, second);
    }

    #[test]
    fn a_long_list_is_chunked_and_decodes_identically() {
        let names: Vec<String> = (0..40).map(|index| format!("Service{index:02}")).collect();
        let manifest = ChannelManifest::from_services(names.iter().map(|name| (name.as_str(), 1)))
            .expect("valid");
        let specifier = manifest.to_attributes().expect("encodes");
        assert!(
            specifier.attributes().number_of_key_values(&key()) > 1,
            "the list must be split across several attribute values"
        );
        let decoded = ChannelManifest::from_attributes(specifier.attributes()).expect("decodes");
        assert_eq!(decoded, manifest);
    }

    #[test]
    fn a_manifest_beyond_the_attribute_capacity_is_refused() {
        let names: Vec<String> = (0..200)
            .map(|index| format!("AVeryLongServiceName{index:03}"))
            .collect();
        let manifest = ChannelManifest::from_services(names.iter().map(|name| (name.as_str(), 1)))
            .expect("valid");
        let error = manifest.to_attributes().expect_err("must not fit");
        assert!(
            matches!(error, ManifestError::TooLarge { .. }),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn an_empty_manifest_is_refused() {
        let error = ChannelManifest::from_services([] as [(&str, u16); 0])
            .expect_err("an empty manifest is invalid");
        assert_eq!(error, ManifestError::Empty);
    }

    #[test]
    fn a_duplicate_service_name_is_refused() {
        let error = ChannelManifest::from_services([("Echo", 1), ("Echo", 2)])
            .expect_err("duplicates are refused");
        assert!(
            matches!(error, ManifestError::InvalidEntry(_)),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn an_invalid_service_name_is_refused() {
        for name in ["", "_reserved", "has:colon", "has space", &"a".repeat(65)] {
            let error = ChannelManifest::from_services([(name, 1)])
                .expect_err("invalid name must be refused");
            assert!(
                matches!(error, ManifestError::InvalidEntry(_)),
                "unexpected error for {name:?}: {error}"
            );
        }
    }

    #[test]
    fn attributes_without_the_reserved_key_are_missing() {
        let specifier = AttributeSpecifier::new()
            .define(&"other".try_into().expect("key"), &value("x"))
            .expect("define");
        let error =
            ChannelManifest::from_attributes(specifier.attributes()).expect_err("no manifest key");
        assert_eq!(error, ManifestError::Missing);
    }

    #[test]
    fn a_malformed_entry_is_refused() {
        // An empty attribute value cannot exist in iceoryx2; the other shapes can.
        for text in ["no-colon", "Echo:notanumber", "Echo:", ":1", "Echo:1,"] {
            let specifier = AttributeSpecifier::new()
                .define(&key(), &value(text))
                .expect("define");
            let error = ChannelManifest::from_attributes(specifier.attributes())
                .expect_err("malformed entry must be refused");
            assert!(
                matches!(error, ManifestError::InvalidEntry(_)),
                "unexpected error for {text:?}: {error}"
            );
        }
    }

    #[test]
    fn a_duplicate_entry_across_chunks_is_refused() {
        let specifier = AttributeSpecifier::new()
            .define(&key(), &value("Echo:1"))
            .expect("define")
            .define(&key(), &value("Echo:2"))
            .expect("define");
        let error = ChannelManifest::from_attributes(specifier.attributes())
            .expect_err("duplicate across chunks");
        assert!(
            matches!(error, ManifestError::InvalidEntry(_)),
            "unexpected error: {error}"
        );
    }
}
