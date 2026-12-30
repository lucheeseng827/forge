//! Lengths of time as they are written in a `completion_window`.

/// Seconds in `90m`, `24h`, `7d` and the like. `None` for anything else, `0h` included.
pub fn window_secs(window: &str) -> Option<i64> {
    let (n, unit) = window.split_at_checked(window.len().checked_sub(1)?)?;
    let unit = match unit {
        "m" => 60,
        "h" => 60 * 60,
        "d" => 24 * 60 * 60,
        _ => return None,
    };
    // `parse` alone would take a leading `+`.
    if !n.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let n: u32 = n.parse().ok().filter(|&n| n > 0)?;
    Some(i64::from(n) * unit)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn completion_windows_are_read_as_openai_writes_them() {
        assert_eq!(window_secs("24h"), Some(86_400));
        assert_eq!(window_secs("90m"), Some(5_400));
        assert_eq!(window_secs("7d"), Some(604_800));
        for other in [
            "0h",
            "+1h",
            "",
            "h",
            "24",
            "-1h",
            "1.5h",
            "24 h",
            "1é",
            "é",
            "99999999999h",
        ] {
            assert_eq!(window_secs(other), None, "{other}");
        }
    }
}
