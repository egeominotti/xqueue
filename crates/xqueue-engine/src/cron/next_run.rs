//! Next-run computation for cron schedules with IANA timezone & DST transition handling.

use crate::cron::parser::CronParser;
use chrono::{DateTime, Datelike, TimeZone, Timelike, Utc};
use chrono_tz::Tz;
use xqueue_core::CronJob;
use xqueue_core::error::{XQueueError, XResult};

impl CronParser {
    /// Compute the next execution timestamp strictly after `after_ms` (in epoch ms),
    /// honoring optional IANA timezone and DST transitions.
    pub fn next_run(expr: &str, after_ms: i64, timezone: Option<&str>) -> XResult<i64> {
        let parsed = Self::parse(expr)?;
        let tz: Tz = match timezone {
            Some(tz_str) if !tz_str.is_empty() => tz_str
                .parse::<Tz>()
                .map_err(|_| XQueueError::validation(format!("Invalid timezone '{tz_str}'")))?,
            _ => Tz::UTC,
        };

        // Start strictly after `after_ms`, rounded up to the next second (or minute for 5-field).
        let start_secs = if parsed.has_seconds {
            (after_ms.div_euclid(1000)) + 1
        } else {
            ((after_ms.div_euclid(60_000)) + 1) * 60
        };

        let mut cur_utc = DateTime::<Utc>::from_timestamp(start_secs, 0)
            .ok_or_else(|| XQueueError::validation("Timestamp out of range for cron"))?;

        // Bound search to 5 years ahead to prevent infinite loops on impossible dates (e.g. Feb 31).
        let max_year = cur_utc.with_timezone(&tz).year() + 5;
        let step_secs = if parsed.has_seconds { 1i64 } else { 60i64 };
        let mut steps = 0usize;
        let max_steps = 4_000_000usize;

        while steps < max_steps {
            steps += 1;
            let local = cur_utc.with_timezone(&tz);
            if local.year() > max_year {
                return Err(XQueueError::validation(format!(
                    "Cron expression '{expr}' has no valid run within 5 years"
                )));
            }

            let m = local.month() as usize;
            if !parsed.month[m] {
                // Jump to 1st day of next month
                let (ny, nm) = if m == 12 {
                    (local.year() + 1, 1)
                } else {
                    (local.year(), (m + 1) as u32)
                };
                if let Some(next_dt) = advance_local_date(tz, ny, nm, 1, 0, 0, 0) {
                    cur_utc = next_dt;
                    continue;
                }
            }

            let d = local.day() as usize;
            let wd = local.weekday().num_days_from_sunday() as usize;
            let day_ok = if parsed.dom_wildcard && parsed.dow_wildcard {
                true
            } else if parsed.dom_wildcard {
                parsed.dow[wd]
            } else if parsed.dow_wildcard {
                parsed.dom[d]
            } else {
                parsed.dom[d] || parsed.dow[wd]
            };

            if !day_ok {
                cur_utc += chrono::Duration::hours(24 - local.hour() as i64)
                    - chrono::Duration::minutes(local.minute() as i64)
                    - chrono::Duration::seconds(local.second() as i64);
                continue;
            }

            let h = local.hour() as usize;
            if !parsed.hours[h] {
                let rem_secs = (60 - local.minute() as i64) * 60 - local.second() as i64;
                cur_utc += chrono::Duration::seconds(rem_secs.max(step_secs));
                continue;
            }

            let min = local.minute() as usize;
            if !parsed.minutes[min] {
                let rem_secs = 60 - local.second() as i64;
                cur_utc += chrono::Duration::seconds(rem_secs.max(step_secs));
                continue;
            }

            let sec = local.second() as usize;
            if parsed.has_seconds && !parsed.seconds[sec] {
                cur_utc += chrono::Duration::seconds(1);
                continue;
            }

            return Ok(cur_utc.timestamp_millis());
        }

        Err(XQueueError::validation(format!(
            "Cron expression '{expr}' search exceeded bounds"
        )))
    }
}

fn advance_local_date(
    tz: Tz,
    y: i32,
    m: u32,
    d: u32,
    h: u32,
    min: u32,
    s: u32,
) -> Option<DateTime<Utc>> {
    match tz.with_ymd_and_hms(y, m, d, h, min, s) {
        chrono::LocalResult::Single(dt) => Some(dt.with_timezone(&Utc)),
        chrono::LocalResult::Ambiguous(first, _) => Some(first.with_timezone(&Utc)),
        chrono::LocalResult::None => {
            // Spring-forward DST gap: shift forward 1 hour
            tz.with_ymd_and_hms(y, m, d, (h + 1).min(23), min, s)
                .earliest()
                .map(|dt| dt.with_timezone(&Utc))
        }
    }
}

/// Compute the first scheduled run for a `CronJob` bounded by `[startDate, endDate]`,
/// matching `bunqueue-ref/src/infrastructure/scheduler/cron/window.ts:10-29`.
/// With `startDate > now` and `repeatEvery`, the first fire is AT `startDate` (not `startDate + repeatEvery - 1`).
pub fn compute_initial_cron_run(
    cron: &CronJob,
    now: i64,
    immediately: bool,
    is_new: bool,
) -> XResult<i64> {
    if let Some(ed) = cron.end_date
        && now > ed
    {
        return Ok(0);
    }
    if let (Some(sd), Some(ed)) = (cron.start_date, cron.end_date)
        && sd > ed
    {
        return Ok(0);
    }
    let future_start = cron.start_date.filter(|&sd| sd > now);
    let candidate = if immediately && is_new {
        future_start.unwrap_or(now)
    } else if let Some(ref sched) = cron.schedule {
        let from = future_start.map(|sd| sd - 1).unwrap_or(now);
        CronParser::next_run(sched, from, cron.timezone.as_deref())?
    } else if let Some(every) = cron.repeat_every {
        if every <= 0 {
            return Err(XQueueError::validation(
                "repeatEvery must be a positive safe integer",
            ));
        }
        future_start.unwrap_or_else(|| now.saturating_add(every))
    } else {
        return Err(XQueueError::validation(
            "Cron requires either schedule or repeatEvery",
        ));
    };

    if candidate <= 0 {
        return Ok(0);
    }
    if let Some(ed) = cron.end_date
        && candidate > ed
    {
        return Ok(0);
    }
    Ok(candidate)
}

/// Compute next run after a tick, advancing periodic `repeatEvery` from prior `scheduled_run`
/// to avoid schedule drift (`bunqueue-ref/src/infrastructure/scheduler/cron/window.ts:32-53`).
pub fn compute_next_cron_run_after(
    cron: &CronJob,
    execution_time: i64,
    scheduled_run: i64,
) -> XResult<i64> {
    let next = if let Some(ref sched) = cron.schedule {
        let from = match cron.start_date {
            Some(sd) if execution_time < sd => sd - 1,
            _ => execution_time,
        };
        CronParser::next_run(sched, from, cron.timezone.as_deref())?
    } else if let Some(every) = cron.repeat_every {
        if every <= 0 {
            return Err(XQueueError::validation(
                "repeatEvery must be a positive safe integer",
            ));
        }
        let anchor = if scheduled_run > 0 {
            scheduled_run
        } else {
            execution_time
        };
        let mut candidate = anchor.saturating_add(every);
        if let Some(sd) = cron.start_date
            && candidate < sd
        {
            candidate = sd;
        }
        candidate
    } else {
        return Err(XQueueError::validation(
            "Cron requires either schedule or repeatEvery",
        ));
    };

    if next <= 0 {
        return Ok(0);
    }
    if let Some(ed) = cron.end_date
        && next > ed
    {
        return Ok(0);
    }
    Ok(next)
}

/// Compute next run timestamp for a `CronJob` honoring `schedule`, `repeat_every`,
/// `start_date`, `end_date`, and `timezone`. Returns `0` when past `end_date`.
pub fn compute_next_cron_run(cron: &CronJob, from_ms: i64) -> XResult<i64> {
    compute_initial_cron_run(cron, from_ms, false, false)
}
