//! What a batch asks of forge: the `forge_…` keys of its `metadata`.
//!
//! There, and not in fields of their own, because the OpenAI SDKs send `metadata` as it is
//! and have no place for anything else.

use std::collections::BTreeMap;

const PRIORITY: &str = "forge_priority";
const ZONE: &str = "forge_zone";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Terms {
    /// Its share of an endpoint that other batches want too.
    pub weight: u32,
    /// Where it may run, if it says so.
    pub zones: Vec<String>,
}

impl Terms {
    /// An error, for the client, if a key or its value means nothing. A misspelled
    /// `forge_zone` that was let through would send the batch anywhere.
    pub fn of(metadata: Option<&BTreeMap<String, String>>) -> Result<Self, String> {
        let mut terms = Self {
            weight: weight("normal").expect("a priority"),
            zones: Vec::new(),
        };
        for (key, value) in metadata.into_iter().flatten() {
            match key.as_str() {
                PRIORITY => {
                    terms.weight = weight(value).ok_or_else(|| {
                        format!("`{PRIORITY}` must be `high`, `normal` or `low`, not {value:?}")
                    })?;
                }
                ZONE => {
                    let zones = forge_core::parse_zones(value);
                    terms.zones = zones.map_err(|e| format!("`{ZONE}`: {e}"))?;
                }
                key if key.starts_with("forge_") => {
                    return Err(format!(
                        "`metadata` has {key:?}, which forge does not know: it takes \
                         `{PRIORITY}` and `{ZONE}`"
                    ));
                }
                _ => {}
            }
        }
        Ok(terms)
    }
}

/// Each gets ten times the next. None gets nothing, or a stream of urgent batches would stop
/// the others for good.
fn weight(priority: &str) -> Option<u32> {
    match priority {
        "high" => Some(100),
        "normal" => Some(10),
        "low" => Some(1),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn of(pairs: &[(&str, &str)]) -> Result<Terms, String> {
        let pairs = pairs.iter().map(|(k, v)| (k.to_string(), v.to_string()));
        Terms::of(Some(&pairs.collect()))
    }

    #[test]
    fn a_batch_that_says_nothing_is_an_ordinary_one() {
        let plain = Terms::of(None).unwrap();
        assert_eq!((plain.weight, plain.zones.len()), (10, 0));
        assert_eq!(of(&[("team", "search")]).unwrap(), plain);
        assert_eq!(of(&[("forge_priority", "normal")]).unwrap(), plain);
    }

    #[test]
    fn the_keys_are_read() {
        let terms = of(&[("forge_priority", "high"), ("forge_zone", "eu, ch")]).unwrap();
        assert_eq!(terms.weight, 100);
        assert_eq!(terms.zones, ["eu", "ch"]);
        assert_eq!(of(&[("forge_priority", "low")]).unwrap().weight, 1);
    }

    #[test]
    fn what_means_nothing_is_refused() {
        for (key, value) in [
            ("forge_priority", "urgent"),
            ("forge_priority", ""),
            ("forge_zone", ""),
            ("forge_zone", "eu;us"),
            ("forge_zones", "eu"),
        ] {
            let why = of(&[(key, value)]).unwrap_err();
            assert!(why.contains(key), "{key}={value}: {why}");
        }
    }
}
