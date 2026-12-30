//! What a `--workers` entry says after the URL: `;zone=eu;reserve;daily-tokens=5M`.

use forge_core::{ForgeError, WorkerSpec};

const KNOWN: &str = "`zone=NAME`, `reserve`, `daily-requests=N` and `daily-tokens=N`";

/// The entry without its options, and those.
pub fn split(entry: &str) -> (&str, Option<&str>) {
    match entry.split_once(';') {
        Some((worker, options)) => (worker.trim_end(), Some(options)),
        None => (entry, None),
    }
}

/// Apply the options of one entry to its worker.
pub fn apply(mut spec: WorkerSpec, options: &str) -> Result<WorkerSpec, ForgeError> {
    for option in options.split(';').map(str::trim) {
        let (name, value) = match option.split_once('=') {
            Some((name, value)) => (name.trim_end(), Some(value.trim_start())),
            None => (option, None),
        };
        spec = match (name, value) {
            ("zone", Some(zone)) => match &forge_core::parse_zones(zone)?[..] {
                [one] => spec.zone(one),
                _ => return Err(refuse(&spec, option, "a worker is in one zone")),
            },
            ("reserve", None) => spec.reserve(),
            ("daily-requests" | "daily-tokens", Some(n)) => {
                let Some(n) = count(n) else {
                    let why = "expected a number above 0, like `20000`, `500k` or `5M`";
                    return Err(refuse(&spec, option, why));
                };
                match name {
                    "daily-requests" => spec.daily_requests(n),
                    _ => spec.daily_tokens(n),
                }
            }
            _ => {
                let why = format!("the options are {KNOWN}");
                return Err(refuse(&spec, option, &why));
            }
        };
    }
    Ok(spec)
}

fn refuse(spec: &WorkerSpec, option: &str, why: &str) -> ForgeError {
    let who = &spec.worker_id;
    ForgeError::Config(format!("--workers: {option:?} on worker {who}: {why}"))
}

/// `20000`, `500k`, `5M`, `2G`.
fn count(s: &str) -> Option<u64> {
    let (n, unit) = match s.char_indices().last()? {
        (i, 'k' | 'K') => (&s[..i], 1_000),
        (i, 'M') => (&s[..i], 1_000_000),
        (i, 'G') => (&s[..i], 1_000_000_000),
        _ => (s, 1),
    };
    // `parse` alone would take a leading `+`.
    if !n.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    n.parse::<u64>().ok()?.checked_mul(unit).filter(|&n| n > 0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use forge_core::EndpointKind;

    fn parse(options: &str) -> Result<WorkerSpec, String> {
        let spec = WorkerSpec::new("spill", "https://api", EndpointKind::Chat);
        apply(spec, options).map_err(|e| e.to_string())
    }

    #[test]
    fn options_set_what_they_name() {
        let s = parse("zone=eu-west; reserve ;daily-requests=500k;daily-tokens=5M").unwrap();
        assert_eq!(s.zone.as_deref(), Some("eu-west"));
        assert!(s.reserve);
        assert_eq!(s.daily_requests, Some(500_000));
        assert_eq!(s.daily_tokens, Some(5_000_000));
    }

    /// `;zones=eu` taken for nothing would send the work anywhere.
    #[test]
    fn an_option_that_means_nothing_is_refused() {
        for options in [
            "",
            "zone",
            "zone=",
            "zones=eu",
            "zone=eu,us",
            "reserve=yes",
            "daily-tokens",
            "daily-tokens=0",
            "daily-tokens=-5",
            "daily-tokens=5m",
            "daily-tokens=1.5M",
            "daily-tokens=99999999999G",
            "reserve;;zone=eu",
        ] {
            let e = parse(options).unwrap_err();
            assert!(!e.is_empty(), "{options:?}");
        }
        assert!(parse("zones=eu").unwrap_err().contains("zone=NAME"));
    }
}
