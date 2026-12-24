use std::hash::{BuildHasher, RandomState};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Deserializer, de::Error as _};

/// The server's limit for delays and waits: ten years.
pub(crate) const MAX_DELAY: Duration = Duration::from_millis(315_360_000_000);
/// The server's clock stops at the year 2200, and nothing may end later.
pub(crate) const MAX_TIME_MS: i64 = 7_258_118_400_000;

/// Whole milliseconds, rounded up, so that no wait is shorter than asked.
pub(crate) fn millis(duration: Duration) -> i64 {
    i64::try_from(duration.as_nanos().div_ceil(1_000_000)).unwrap_or(i64::MAX)
}

/// Unix milliseconds. Times before 1970 count as 1970: both are long past.
pub(crate) fn unix_millis(time: SystemTime) -> i64 {
    time.duration_since(UNIX_EPOCH).map_or(0, |since| i64::try_from(since.as_millis()).unwrap_or(i64::MAX))
}

fn from_unix_millis(ms: i64) -> Option<SystemTime> {
    let distance = Duration::from_millis(ms.unsigned_abs());
    if ms < 0 { UNIX_EPOCH.checked_sub(distance) } else { UNIX_EPOCH.checked_add(distance) }
}

pub(crate) fn time<'de, D: Deserializer<'de>>(input: D) -> Result<SystemTime, D::Error> {
    from_unix_millis(i64::deserialize(input)?).ok_or_else(|| D::Error::custom("a time out of range"))
}

pub(crate) fn optional_time<'de, D: Deserializer<'de>>(input: D) -> Result<Option<SystemTime>, D::Error> {
    let Some(ms) = Option::<i64>::deserialize(input)? else { return Ok(None) };
    from_unix_millis(ms).map(Some).ok_or_else(|| D::Error::custom("a time out of range"))
}

pub(crate) fn duration<'de, D: Deserializer<'de>>(input: D) -> Result<Duration, D::Error> {
    u64::deserialize(input).map(Duration::from_millis)
}

pub(crate) fn optional_duration<'de, D: Deserializer<'de>>(input: D) -> Result<Option<Duration>, D::Error> {
    Ok(Option::<u64>::deserialize(input)?.map(Duration::from_millis))
}

/// Good enough to spread clients out and to name workers. Not for secrets.
pub(crate) fn random() -> u64 {
    RandomState::new().hash_one(0u8)
}

/// Doubles from `base` to `max`. The random half keeps many clients from returning at once.
pub(crate) fn backoff(failures: u32, base: Duration, max: Duration) -> Duration {
    let full = base.saturating_mul(1 << failures.min(20)).min(max);
    let share = (random() % 1_000) as f64 / 1_000.0;
    full / 2 + (full / 2).mul_f64(share)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations_round_up_and_never_overflow() {
        assert_eq!(millis(Duration::from_micros(1)), 1);
        assert_eq!(millis(Duration::from_millis(5)), 5);
        assert_eq!(millis(Duration::MAX), i64::MAX);
        assert_eq!(unix_millis(UNIX_EPOCH - Duration::from_secs(1)), 0);
        assert_eq!(from_unix_millis(-1_000), Some(UNIX_EPOCH - Duration::from_secs(1)));
    }

    #[test]
    fn backoff_doubles_up_to_its_limit() {
        let (base, max) = (Duration::from_millis(200), Duration::from_secs(5));
        for (failures, full) in [(0, 200), (1, 400), (4, 3_200), (5, 5_000), (u32::MAX, 5_000)] {
            let wait = backoff(failures, base, max);
            assert!((Duration::from_millis(full / 2)..=Duration::from_millis(full)).contains(&wait), "{failures}: {wait:?}");
        }
    }
}
