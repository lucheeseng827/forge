//! Keeping work in the places it may go.

use std::collections::BTreeSet;

use crate::{ForgeError, Worker, WorkerSpec};

/// The zone names in a comma-separated list.
pub fn parse_zones(list: &str) -> Result<Vec<String>, ForgeError> {
    let mut zones = Vec::new();
    for name in list.split(',').map(str::trim) {
        let plain = |b: u8| b.is_ascii_alphanumeric() || b"-_.".contains(&b);
        if name.is_empty() || !name.bytes().all(plain) {
            return Err(ForgeError::Config(format!(
                "{name:?} is not a zone name: use letters, digits, `-`, `_` and `.`"
            )));
        }
        if !zones.iter().any(|z| z == name) {
            zones.push(name.to_string());
        }
    }
    Ok(zones)
}

/// Whether work for `zones` may go to this worker. No zones: anywhere. A worker that does not
/// say where it is may be anywhere, so it is given none that has to stay in one.
pub fn in_zones(spec: &WorkerSpec, zones: &[String]) -> bool {
    let within = |z: &String| zones.contains(z);
    zones.is_empty() || spec.zone.as_ref().is_some_and(within)
}

/// The workers that may take work for `zones`. An error if one of the zones has no worker:
/// it is more likely misspelled than empty.
pub fn keep_to_zones<W: Worker>(workers: Vec<W>, zones: &[String]) -> Result<Vec<W>, ForgeError> {
    check_zones(workers.iter().map(Worker::spec), zones)?;
    let within = |w: &W| in_zones(w.spec(), zones);
    Ok(workers.into_iter().filter(within).collect())
}

/// An error if one of `zones` has no worker in `fleet`.
pub fn check_zones<'a>(
    fleet: impl Iterator<Item = &'a WorkerSpec>,
    zones: &[String],
) -> Result<(), ForgeError> {
    let known: BTreeSet<&str> = fleet.filter_map(|s| s.zone.as_deref()).collect();
    let Some(missing) = zones.iter().find(|z| !known.contains(z.as_str())) else {
        return Ok(());
    };
    let known = match known.is_empty() {
        true => "none of them says where it is".to_string(),
        false => {
            let known: Vec<&str> = known.into_iter().collect();
            format!("the zones there are: {}", known.join(", "))
        }
    };
    Err(ForgeError::Config(format!(
        "no worker is in zone {missing:?} ({known})"
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::EndpointKind;

    fn worker(zone: Option<&str>) -> WorkerSpec {
        let mut spec = WorkerSpec::new("w", "http://w", EndpointKind::Chat);
        spec.zone = zone.map(str::to_string);
        spec
    }

    #[test]
    fn work_goes_only_where_a_worker_says_it_is_in_the_zone() {
        let eu = parse_zones("eu").unwrap();
        assert!(in_zones(&worker(Some("eu")), &eu));
        for elsewhere in [Some("us"), Some("EU"), Some("eu-west"), None] {
            assert!(!in_zones(&worker(elsewhere), &eu), "{elsewhere:?}");
            assert!(in_zones(&worker(elsewhere), &[]));
        }
        let either = parse_zones(" eu, us ,eu").unwrap();
        assert_eq!(either, ["eu", "us"]);
        assert!(in_zones(&worker(Some("us")), &either));
    }

    #[test]
    fn a_zone_without_a_worker_is_refused_by_name() {
        let fleet = [worker(Some("eu")), worker(Some("eu")), worker(None)];
        let why = |zones: &str| {
            let zones = parse_zones(zones).unwrap();
            let checked = check_zones(fleet.iter(), &zones);
            checked.map_err(|e| e.to_string())
        };
        assert_eq!(why("eu"), Ok(()));
        let e = why("eu,uk").unwrap_err();
        assert!(e.contains("\"uk\"") && e.contains("are: eu)"), "{e}");
        let nowhere = [worker(None)];
        let e = check_zones(nowhere.iter(), &["eu".into()]).unwrap_err();
        assert!(e.to_string().contains("none of them"), "{e}");
    }

    #[test]
    fn a_list_that_is_not_names_is_refused() {
        for list in ["", " ", "eu,", "eu;us", "e u"] {
            assert!(parse_zones(list).is_err(), "{list:?}");
        }
    }
}
