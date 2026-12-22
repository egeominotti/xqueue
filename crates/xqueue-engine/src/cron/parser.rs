//! 5-field POSIX + 6-field seconds cron expression parser with `@shortcuts`.

use xqueue_core::error::{XQueueError, XResult};

/// Parsed 6-field cron schedule (seconds, minutes, hours, dom, month, dow).
#[derive(Debug, Clone)]
pub struct ParsedCron {
    pub has_seconds: bool,
    pub seconds: [bool; 60],
    pub minutes: [bool; 60],
    pub hours: [bool; 24],
    pub dom: [bool; 32],   // 1..=31
    pub dom_wildcard: bool,
    pub month: [bool; 13], // 1..=12
    pub dow: [bool; 7],    // 0..=6 (0 = Sunday)
    pub dow_wildcard: bool,
}

pub struct CronParser;

impl CronParser {
    pub fn parse(expr: &str) -> XResult<ParsedCron> {
        let trimmed = expr.trim();
        let expanded = match trimmed.to_ascii_lowercase().as_str() {
            "@yearly" | "@annually" => "0 0 1 1 *",
            "@monthly" => "0 0 1 * *",
            "@weekly" => "0 0 * * 0",
            "@daily" | "@midnight" => "0 0 * * *",
            "@hourly" => "0 * * * *",
            _ => trimmed,
        };

        // Reject unsupported special characters (`L`, `W`, `#`, `+`, `?`)
        if expanded
            .bytes()
            .any(|b| matches!(b, b'L' | b'l' | b'W' | b'w' | b'#' | b'+' | b'?'))
        {
            return Err(XQueueError::validation(format!(
                "Unsupported cron syntax in '{expr}'"
            )));
        }

        let parts: Vec<&str> = expanded.split_whitespace().collect();
        let (has_seconds, sec_str, min_str, hr_str, dom_str, mon_str, dow_str) = match parts.len() {
            5 => (false, "0", parts[0], parts[1], parts[2], parts[3], parts[4]),
            6 => (
                true, parts[0], parts[1], parts[2], parts[3], parts[4], parts[5],
            ),
            _ => {
                return Err(XQueueError::validation(format!(
                    "Invalid cron expression '{expr}': expected 5 or 6 fields"
                )));
            }
        };

        let mut seconds = [false; 60];
        parse_field(sec_str, 0, 59, &mut seconds)?;
        let mut minutes = [false; 60];
        parse_field(min_str, 0, 59, &mut minutes)?;
        let mut hours = [false; 24];
        parse_field(hr_str, 0, 23, &mut hours)?;
        let mut dom = [false; 32];
        parse_field(dom_str, 1, 31, &mut dom)?;
        let mut month = [false; 13];
        parse_field(mon_str, 1, 12, &mut month)?;
        let mut dow = [false; 7];
        parse_dow_field(dow_str, &mut dow)?;

        Ok(ParsedCron {
            has_seconds,
            seconds,
            minutes,
            hours,
            dom,
            dom_wildcard: dom_str == "*",
            month,
            dow,
            dow_wildcard: dow_str == "*",
        })
    }
}

fn parse_field(field: &str, min: usize, max: usize, out: &mut [bool]) -> XResult<()> {
    for part in field.split(',') {
        let (range_part, step) = if let Some((l, r)) = part.split_once('/') {
            let s: usize = r
                .parse()
                .map_err(|_| XQueueError::validation(format!("Invalid cron step '{part}'")))?;
            if s == 0 || s > 60 {
                return Err(XQueueError::validation(format!(
                    "Cron step out of range: '{part}'"
                )));
            }
            if l != "*" && !l.contains('-') {
                return Err(XQueueError::validation(format!(
                    "Cron step requires '*' or range: '{part}'"
                )));
            }
            (l, s)
        } else {
            (part, 1)
        };

        let (start, end) = if range_part == "*" {
            (min, max)
        } else if let Some((a, b)) = range_part.split_once('-') {
            let sa: usize = a
                .parse()
                .map_err(|_| XQueueError::validation(format!("Invalid cron range '{part}'")))?;
            let sb: usize = b
                .parse()
                .map_err(|_| XQueueError::validation(format!("Invalid cron range '{part}'")))?;
            if sa < min || sb > max || sa > sb {
                return Err(XQueueError::validation(format!(
                    "Cron range out of bounds '{part}'"
                )));
            }
            (sa, sb)
        } else {
            let v: usize = range_part
                .parse()
                .map_err(|_| XQueueError::validation(format!("Invalid cron value '{part}'")))?;
            if v < min || v > max {
                return Err(XQueueError::validation(format!(
                    "Cron value out of bounds '{part}'"
                )));
            }
            (v, v)
        };

        let mut cur = start;
        while cur <= end {
            out[cur] = true;
            cur += step;
        }
    }
    Ok(())
}

fn parse_dow_field(field: &str, out: &mut [bool; 7]) -> XResult<()> {
    // Allow 0..=7 where 7 aliases 0 (Sunday)
    let mut tmp = [false; 8];
    parse_field(field, 0, 7, &mut tmp)?;
    out.copy_from_slice(&tmp[..7]);
    if tmp[7] {
        out[0] = true;
    }
    Ok(())
}
