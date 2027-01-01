use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::OnceLock;
use std::time::{Duration, SystemTime};

use liminal_ds_storage::{ServiceTime, Storage};

use crate::LiminalDsError;

/// Policy for checking the local clock against the write layer's service clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClockCheck {
    Off,
    Warn,
    Error,
}

impl FromStr for ClockCheck {
    type Err = LiminalDsError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "off" => Ok(Self::Off),
            "warn" => Ok(Self::Warn),
            "error" => Ok(Self::Error),
            _ => Err(LiminalDsError::InvalidParameter {
                name: "clock_check".into(),
                reason: format!("expected off, warn or error, got '{value}'"),
            }),
        }
    }
}

const TOLERANCE: Duration = Duration::from_secs(1);
const PROBE_TIMEOUT: Duration = Duration::from_secs(2);
static MEASUREMENT: OnceLock<Measurement> = OnceLock::new();
static WARNED: AtomicBool = AtomicBool::new(false);

#[derive(Debug, Clone, Copy)]
enum Measurement {
    WithinTolerance,
    Skewed(f64),
}

pub(crate) async fn check(
    policy: ClockCheck,
    storage: &dyn Storage,
    root: &str,
) -> Result<(), LiminalDsError> {
    if policy == ClockCheck::Off {
        return Ok(());
    }
    if let Some(measurement) = MEASUREMENT.get() {
        return apply(policy, *measurement, root);
    }
    match measure(storage, SystemTime::now).await {
        Ok(Some(measurement)) => {
            // Concurrent initial probes are allowed; the first measurement wins.
            let measurement = *MEASUREMENT.get_or_init(|| measurement);
            apply(policy, measurement, root)
        }
        result => finish_probe(policy, result, root),
    }
}

async fn measure(
    storage: &dyn Storage,
    now: impl Fn() -> SystemTime,
) -> Result<Option<Measurement>, String> {
    let t0 = now();
    let deadline = tokio::time::Instant::now() + PROBE_TIMEOUT;
    let answer = tokio::select! {
        biased;
        answer = storage.service_time() => answer,
        _ = async { tokio::time::sleep_until(deadline).await } => {
            return Err("service clock probe timed out after 2 s".to_string());
        }
    };
    let t1 = now();
    let answer = answer.map_err(|error| error.to_string())?;
    Ok(answer.map(
        |ServiceTime {
             time: s,
             resolution: r,
         }| {
            // Compare durations to avoid overflowing SystemTime at its bounds.
            let ahead = t0
                .duration_since(s)
                .is_ok_and(|difference| difference.saturating_sub(r) > TOLERANCE);
            let behind = s
                .duration_since(t1)
                .is_ok_and(|difference| difference > TOLERANCE);
            if ahead || behind {
                let offset =
                    signed_seconds(t0, s) + signed_seconds(t1, t0) / 2.0 - r.as_secs_f64() / 2.0;
                Measurement::Skewed(offset)
            } else {
                Measurement::WithinTolerance
            }
        },
    ))
}

fn signed_seconds(left: SystemTime, right: SystemTime) -> f64 {
    match left.duration_since(right) {
        Ok(duration) => duration.as_secs_f64(),
        Err(error) => -error.duration().as_secs_f64(),
    }
}

fn finish_probe(
    policy: ClockCheck,
    result: Result<Option<Measurement>, String>,
    root: &str,
) -> Result<(), LiminalDsError> {
    match result {
        Ok(Some(measurement)) => apply(policy, measurement, root),
        Ok(None) => Ok(()),
        Err(reason) if policy == ClockCheck::Error => Err(LiminalDsError::ClockCheckFailed {
            root: root.into(),
            reason: format!("local clock couldn't be measured: {reason}"),
        }),
        Err(reason) => {
            tracing::debug!(%root, %reason, "local clock couldn't be measured");
            Ok(())
        }
    }
}

fn apply(policy: ClockCheck, measurement: Measurement, root: &str) -> Result<(), LiminalDsError> {
    let Measurement::Skewed(offset) = measurement else {
        return Ok(());
    };
    match policy {
        ClockCheck::Off => Ok(()),
        ClockCheck::Warn => {
            if !WARNED.swap(true, Ordering::Relaxed) {
                tracing::warn!(
                    %root,
                    offset_seconds = %format_args!("{offset:+.3}"),
                    "local clock is skewed against the write layer's service clock; versions this process writes may order wrongly against other writers; synchronize the machine's clock"
                );
            }
            Ok(())
        }
        ClockCheck::Error => Err(LiminalDsError::ClockCheckFailed {
            root: root.into(),
            reason: format!("local clock is skewed (estimated offset {offset:+.3} s)"),
        }),
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use futures_util::{future::BoxFuture, stream::BoxStream};
    use liminal_ds_storage::{StorageEntry, StorageError, StorageObject};

    use super::*;

    struct ServiceClock(Result<Option<ServiceTime>, &'static str>);

    impl Storage for ServiceClock {
        fn service_time(&self) -> BoxFuture<'_, Result<Option<ServiceTime>, StorageError>> {
            Box::pin(async { self.0.map_err(|reason| StorageError::Other(reason.into())) })
        }

        fn put<'a>(&'a self, _: &'a str, _: Bytes) -> BoxFuture<'a, Result<(), StorageError>> {
            unreachable!()
        }

        fn get<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Bytes, StorageError>> {
            unreachable!()
        }

        fn get_range<'a>(
            &'a self,
            _: &'a str,
            _: std::ops::Range<u64>,
        ) -> BoxFuture<'a, Result<Bytes, StorageError>> {
            unreachable!()
        }

        fn compose<'a>(
            &'a self,
            _: &'a str,
            _: BoxStream<'a, Result<StorageObject, StorageError>>,
        ) -> BoxFuture<'a, Result<(), StorageError>> {
            unreachable!()
        }

        fn tag_disposable<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<(), StorageError>> {
            unreachable!()
        }

        fn list<'a>(
            &'a self,
            _: &'a str,
            _: Option<&'a str>,
        ) -> BoxStream<'a, Result<StorageObject, StorageError>> {
            unreachable!()
        }

        fn list_delimited<'a>(
            &'a self,
            _: &'a str,
        ) -> BoxStream<'a, Result<StorageEntry, StorageError>> {
            unreachable!()
        }
    }

    #[test]
    fn parses_clock_check_policy() {
        for (value, expected) in [
            ("off", Some(ClockCheck::Off)),
            ("warn", Some(ClockCheck::Warn)),
            ("error", Some(ClockCheck::Error)),
            ("bogus", None),
        ] {
            match (value.parse::<ClockCheck>(), expected) {
                (Ok(actual), Some(expected)) => assert_eq!(actual, expected),
                (Err(LiminalDsError::InvalidParameter { name, .. }), None) => {
                    assert_eq!(name, "clock_check");
                }
                other => panic!("unexpected parse result for {value}: {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn checks_service_clock() {
        let local = SystemTime::UNIX_EPOCH + Duration::from_secs(100);
        let service = |time| {
            Ok(Some(ServiceTime {
                time,
                resolution: Duration::from_secs(1),
            }))
        };
        for (name, answer, policy, sign, succeeds) in [
            ("local backend", Ok(None), ClockCheck::Error, 0, true),
            ("equal clocks", service(local), ClockCheck::Error, 0, true),
            (
                "ahead",
                service(local - Duration::from_secs(5)),
                ClockCheck::Error,
                1,
                false,
            ),
            (
                "behind",
                service(local + Duration::from_secs(5)),
                ClockCheck::Error,
                -1,
                false,
            ),
            (
                "resolution",
                service(local - Duration::from_millis(1500)),
                ClockCheck::Error,
                0,
                true,
            ),
            (
                "unavailable warn",
                Err("service unavailable"),
                ClockCheck::Warn,
                0,
                true,
            ),
            (
                "unavailable error",
                Err("service unavailable"),
                ClockCheck::Error,
                0,
                false,
            ),
        ] {
            let result = measure(&ServiceClock(answer), || local).await;
            match (&result, sign) {
                (Ok(Some(Measurement::Skewed(offset))), 1) => assert!(*offset > 0.0, "{name}"),
                (Ok(Some(Measurement::Skewed(offset))), -1) => assert!(*offset < 0.0, "{name}"),
                (Ok(Some(Measurement::Skewed(_))), _) => panic!("unexpected skew: {name}"),
                (_, 0) => {}
                _ => panic!("expected skew: {name}"),
            }
            let result = finish_probe(policy, result, "test-root");
            assert_eq!(result.is_ok(), succeeds, "{name}: {result:?}");
            if !succeeds {
                assert!(
                    matches!(result, Err(LiminalDsError::ClockCheckFailed { .. })),
                    "{name}"
                );
            }
        }
    }
}
