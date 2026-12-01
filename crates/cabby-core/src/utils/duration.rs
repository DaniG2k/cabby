//! Go's `time.Duration.String()`.

use std::time::Duration;

/// Go's `time.Duration.String()`: `0s`, `1ns`, `1.5µs`, `2.25ms`, `1.5s`,
/// `5m0s`, `1h2m3.5s`.
pub fn go_duration(d: Duration) -> String {
    let nanos = d.as_nanos();
    let (unit, suffix): (u128, &str) = match nanos {
        0 => return "0s".to_owned(),
        1..1_000 => (1, "ns"),
        1_000..1_000_000 => (1_000, "\u{b5}s"),
        1_000_000..1_000_000_000 => (1_000_000, "ms"),
        _ => {
            let secs = d.as_secs();
            let (h, m) = (secs / 3600, secs / 60 % 60);
            let seconds =
                decimal(u128::from(secs % 60) * 1_000_000_000 + u128::from(d.subsec_nanos()), 1_000_000_000, "s");
            return match (h, m) {
                (0, 0) => seconds,
                (0, m) => format!("{m}m{seconds}"),
                (h, m) => format!("{h}h{m}m{seconds}"),
            };
        }
    };
    decimal(nanos, unit, suffix)
}

/// `value / unit` in decimal, the fraction without trailing zeros.
fn decimal(value: u128, unit: u128, suffix: &str) -> String {
    let (whole, rest) = (value / unit, value % unit);
    if rest == 0 {
        return format!("{whole}{suffix}");
    }
    let digits = format!("{rest:0width$}", width = unit.ilog10() as usize);
    format!("{whole}.{}{suffix}", digits.trim_end_matches('0'))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nanos(n: u64) -> String {
        go_duration(Duration::from_nanos(n))
    }

    #[test]
    fn zero() {
        assert_eq!("0s", go_duration(Duration::ZERO));
    }

    #[test]
    fn below_a_microsecond_in_nanoseconds() {
        assert_eq!("1ns", nanos(1));
        assert_eq!("999ns", nanos(999));
    }

    #[test]
    fn below_a_millisecond_in_microseconds() {
        assert_eq!("1\u{b5}s", nanos(1_000));
        assert_eq!("1.5\u{b5}s", nanos(1_500));
        assert_eq!("200\u{b5}s", nanos(200_000));
        assert_eq!("999.999\u{b5}s", nanos(999_999));
    }

    #[test]
    fn below_a_second_in_milliseconds() {
        assert_eq!("1ms", nanos(1_000_000));
        assert_eq!("250ms", nanos(250_000_000));
        assert_eq!("3.333333ms", nanos(3_333_333));
        assert_eq!("1.000001ms", nanos(1_000_001));
        assert_eq!("999.999999ms", nanos(999_999_999));
    }

    #[test]
    fn below_a_minute_in_seconds() {
        assert_eq!("1s", nanos(1_000_000_000));
        assert_eq!("1.5s", nanos(1_500_000_000));
        assert_eq!("1.000000001s", nanos(1_000_000_001));
        assert_eq!("59.999999999s", nanos(59_999_999_999));
    }

    #[test]
    fn minutes_and_seconds() {
        assert_eq!("1m0s", go_duration(Duration::from_secs(60)));
        assert_eq!("1m4s", go_duration(Duration::from_secs(64)));
        assert_eq!("5m0s", go_duration(Duration::from_secs(300)));
        assert_eq!("2m30.25s", go_duration(Duration::from_millis(150_250)));
        assert_eq!("59m59s", go_duration(Duration::from_secs(3599)));
    }

    #[test]
    fn hours_minutes_and_seconds() {
        assert_eq!("1h0m0s", go_duration(Duration::from_secs(3600)));
        assert_eq!("1h1m5s", go_duration(Duration::from_secs(3665)));
        assert_eq!("1h0m0.5s", go_duration(Duration::from_millis(3_600_500)));
        assert_eq!("50h0m0s", go_duration(Duration::from_secs(180_000)));
        // Go's largest duration (`math.MaxInt64` nanoseconds).
        assert_eq!("2562047h47m16.854775807s", nanos(i64::MAX as u64));
    }
}
