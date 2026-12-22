//! Cron expressions and the times they stand for (DECISIONS D202).
//!
//! Pure arithmetic: "now" is always a parameter, and the time zone data is
//! compiled in.

use jiff::civil::{Date, DateTime, Time};
use jiff::tz::TimeZone;
use jiff::{Timestamp, ToSpan};

use crate::error::{EngineError, EngineResult};

/// February 29 can be 8 years away (1896 to 1904, 2096 to 2104). One more
/// for the day on which the search begins.
const LONGEST_SEARCH_DAYS: u32 = 9 * 366;

const MONTHS: [&str; 12] = [
    "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec",
];
const WEEKDAYS: [&str; 7] = ["sun", "mon", "tue", "wed", "thu", "fri", "sat"];

/// A parsed expression of five fields, and the zone whose clocks it means.
#[derive(Debug, Clone)]
pub(crate) struct Calendar {
    /// Bit `n` is set if the value `n` matches.
    minutes: u64,
    hours: u64,
    days: u64,
    months: u64,
    weekdays: u64,
    /// The hour field starts with `*`: follow real time through clock changes.
    every_hour: bool,
    /// Day of month or day of week starts with `*`: then both must match.
    /// Otherwise one of them is enough.
    both_days: bool,
    zone: TimeZone,
}

impl Calendar {
    pub fn new(cron: &str, zone: &str) -> EngineResult<Self> {
        let bad = |why: String| {
            EngineError::InvalidArgument(format!("invalid cron expression {cron:?}: {why}"))
        };
        let fields: Vec<&str> = cron.split_ascii_whitespace().collect();
        let &[minute, hour, day, month, weekday] = fields.as_slice() else {
            return Err(bad(format!(
                "it needs 5 fields (minute, hour, day of month, month, day of week), not {}",
                fields.len()
            )));
        };
        let field = |text, what, from, to, names| parse(text, what, from, to, names).map_err(bad);
        let mut weekdays = field(weekday, "day of week", 0, 7, &WEEKDAYS)?;
        // Sunday is 0 and 7.
        weekdays = (weekdays | weekdays >> 7) & 0x7f;
        let calendar = Self {
            minutes: field(minute, "minute", 0, 59, &[])?,
            hours: field(hour, "hour", 0, 23, &[])?,
            days: field(day, "day of month", 1, 31, &[])?,
            months: field(month, "month", 1, 12, &MONTHS)?,
            weekdays,
            every_hour: hour.starts_with('*'),
            both_days: day.starts_with('*') || weekday.starts_with('*'),
            zone: TimeZone::get(zone).map_err(|_| {
                EngineError::InvalidArgument(format!(
                    "unknown time zone {zone:?}: use a name such as \"Europe/Berlin\" or \"UTC\""
                ))
            })?,
        };
        // For example February 30. Any date will do as the start.
        if calendar.next_after(0).is_none() {
            return Err(bad("there is no such day".into()));
        }
        Ok(calendar)
    }

    /// The first planned time later than `ms`.
    pub fn next_after(&self, ms: i64) -> Option<i64> {
        self.search(ms, true)
    }

    /// The last planned time that is not later than `ms`.
    pub fn latest_until(&self, ms: i64) -> Option<i64> {
        self.search(ms, false)
    }

    fn search(&self, ms: i64, forward: bool) -> Option<i64> {
        let start = Timestamp::from_millisecond(ms).ok()?;
        let mut date = self.zone.to_datetime(start).date();
        if forward {
            // A skipped time moves on, perhaps into the next day.
            date = date.checked_sub(1.day()).ok()?;
        }
        // The first day with a match has the right one. Every day has the same
        // times, so one that moved into the next day is planned there anyway.
        for _ in 0..LONGEST_SEARCH_DAYS {
            let times = self.times_on(date).into_iter();
            let found = if forward {
                times.filter(|at| *at > ms).min()
            } else {
                times.filter(|at| *at <= ms).max()
            };
            if found.is_some() {
                return found;
            }
            date = if forward {
                date.checked_add(1.day()).ok()?
            } else {
                date.checked_sub(1.day()).ok()?
            };
        }
        None
    }

    fn matches_date(&self, date: Date) -> bool {
        let has = |set: u64, n: i8| set >> n & 1 == 1;
        let day = has(self.days, date.day());
        let weekday = has(self.weekdays, date.weekday().to_sunday_zero_offset());
        has(self.months, date.month())
            && if self.both_days {
                day && weekday
            } else {
                day || weekday
            }
    }

    /// The planned times of one local date, as milliseconds since the epoch.
    fn times_on(&self, date: Date) -> Vec<i64> {
        let mut times = Vec::new();
        if !self.matches_date(date) {
            return times;
        }
        for hour in (0..24i8).filter(|h| self.hours >> h & 1 == 1) {
            for minute in (0..60i8).filter(|m| self.minutes >> m & 1 == 1) {
                let local = DateTime::from_parts(date, Time::constant(hour, minute, 0, 0));
                let instants = self.zone.to_ambiguous_timestamp(local);
                let gap = matches!(instants.offset(), jiff::tz::AmbiguousOffset::Gap { .. });
                let fold = matches!(instants.offset(), jiff::tz::AmbiguousOffset::Fold { .. });
                if gap && self.every_hour {
                    continue;
                }
                // The first pass of a repeated time; a skipped one moves on
                // by the length of the gap.
                times.extend(instants.compatible().ok().map(Timestamp::as_millisecond));
                if fold && self.every_hour {
                    times.extend(instants.later().ok().map(Timestamp::as_millisecond));
                }
            }
        }
        times
    }
}

/// One field: a list of `*`, `a`, `a-b`, each with an optional `/step`.
fn parse(text: &str, what: &str, from: u32, to: u32, names: &[&str]) -> Result<u64, String> {
    let number = |s: &str| -> Result<u32, String> {
        let named = names.iter().position(|n| n.eq_ignore_ascii_case(s));
        let value = match named {
            // Names count from the field's first value.
            Some(i) => u32::try_from(i).ok().map(|i| i + from),
            // `parse` alone would accept "+5".
            None if s.bytes().all(|b| b.is_ascii_digit()) => s.parse().ok(),
            None => None,
        };
        value
            .filter(|v| (from..=to).contains(v))
            .ok_or_else(|| format!("{s:?} is not a {what} ({from} to {to})"))
    };
    let mut set = 0;
    for part in text.split(',') {
        let (range, step) = match part.split_once('/') {
            Some((range, step)) => (range, Some(step)),
            None => (part, None),
        };
        let (first, last) = if range == "*" {
            (from, to)
        } else if let Some((a, b)) = range.split_once('-') {
            (number(a)?, number(b)?)
        } else if step.is_some() {
            return Err(format!("{part:?}: a step needs a range or *, like */5"));
        } else {
            let n = number(range)?;
            (n, n)
        };
        if first > last {
            return Err(format!("{part:?}: the range ends before it starts"));
        }
        let step = match step {
            None => 1,
            Some(s) => s
                .parse::<usize>()
                .ok()
                .filter(|n| *n > 0 && s.bytes().all(|b| b.is_ascii_digit()))
                .ok_or_else(|| format!("{part:?}: the step must be a number from 1"))?,
        };
        for value in (first..=last).step_by(step) {
            set |= 1u64 << value;
        }
    }
    Ok(set)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn ms(utc: &str) -> i64 {
        utc.parse::<Timestamp>().unwrap().as_millisecond()
    }

    fn utc(ms: i64) -> String {
        Timestamp::from_millisecond(ms).unwrap().to_string()
    }

    /// The next `n` planned times after `start`, in UTC without the seconds.
    fn next(cron: &str, zone: &str, start: &str, n: usize) -> Vec<String> {
        let calendar = Calendar::new(cron, zone).unwrap();
        let mut at = ms(start);
        (0..n)
            .map(|_| {
                at = calendar.next_after(at).unwrap();
                utc(at).replace(":00Z", "")
            })
            .collect()
    }

    #[test]
    fn plain_expressions() {
        let t = "2026-12-22T15:47:12Z"; // a Tuesday
        for (cron, expected) in [
            ("* * * * *", ["2026-12-22T15:48", "2026-12-22T15:49"]),
            ("*/20 * * * *", ["2026-12-22T16:00", "2026-12-22T16:20"]),
            ("0 8 * * MON", ["2026-12-28T08:00", "2027-01-04T08:00"]),
            ("0 8 * * 0", ["2026-12-27T08:00", "2027-01-03T08:00"]),
            ("0 8 * * 7", ["2026-12-27T08:00", "2027-01-03T08:00"]),
            ("0 8 * * fri-7", ["2026-12-25T08:00", "2026-12-26T08:00"]),
            (
                "5,1-3/2 9 1 jan,Mar *",
                ["2027-01-01T09:01", "2027-01-01T09:03"],
            ),
            ("0 0 31 * *", ["2026-12-31T00:00", "2027-01-31T00:00"]),
            ("0 0 29 2 *", ["2028-02-29T00:00", "2032-02-29T00:00"]),
            // Both days restricted: either is enough.
            ("0 0 24 * FRI", ["2026-12-24T00:00", "2026-12-25T00:00"]),
            // One of them starts with *: both must match.
            ("0 0 */2 * FRI", ["2026-12-25T00:00", "2027-01-01T00:00"]),
        ] {
            assert_eq!(next(cron, "UTC", t, 2), expected, "{cron}");
        }
        // Exactly at a planned time, the next one is later.
        assert_eq!(
            next("0 8 * * *", "UTC", "2026-01-01T08:00:00Z", 1),
            ["2026-01-02T08:00"]
        );
        // 2100 is no leap year.
        assert_eq!(
            next("0 0 29 2 *", "UTC", "2096-03-01T00:00:00Z", 1),
            ["2104-02-29T00:00"]
        );
    }

    #[test]
    fn refused_expressions() {
        for (cron, why) in [
            ("", "not 0"),
            ("* * * *", "not 4"),
            ("0 * * * * *", "not 6"),
            ("60 * * * *", "minute (0 to 59)"),
            ("* 24 * * *", "hour (0 to 23)"),
            ("* * 0 * *", "day of month (1 to 31)"),
            ("* * * 13 *", "month (1 to 12)"),
            ("* * * * 8", "day of week (0 to 7)"),
            ("* * * mon *", "month"),
            ("+5 * * * *", "minute"),
            ("-5 * * * *", "minute"),
            ("1,,2 * * * *", "minute"),
            ("*/0 * * * *", "step"),
            ("*/+1 * * * *", "step"),
            ("*/x * * * *", "step"),
            ("5/10 * * * *", "step needs a range"),
            ("30-10 * * * *", "ends before"),
            ("* * * * FRI-MON", "ends before"),
            ("0 0 30 2 *", "no such day"),
            ("0 0 31 4,6 *", "no such day"),
            ("@daily", "5 fields"),
        ] {
            let error = Calendar::new(cron, "UTC").unwrap_err().to_string();
            assert!(error.contains(why), "{cron:?}: {error}");
        }
        for zone in ["", "Berlin", "Europe/Nowhere", "../etc/passwd"] {
            let error = Calendar::new("* * * * *", zone).unwrap_err().to_string();
            assert!(error.contains("time zone"), "{zone:?}: {error}");
        }
    }

    #[test]
    fn wall_clock_times_through_clock_changes() {
        // Berlin: 02:00 became 03:00 on 2026-03-29, and 03:00 became 02:00 on
        // 2026-10-25, both at 01:00 UTC.
        let berlin = |cron, start| next(cron, "Europe/Berlin", start, 3);
        assert_eq!(
            berlin("0 8 * * *", "2026-03-27T12:00:00Z"),
            ["2026-03-28T07:00", "2026-03-29T06:00", "2026-03-30T06:00"]
        );
        // 02:30 doesn't exist: 03:30 that day, once.
        assert_eq!(
            berlin("30 2 * * *", "2026-03-28T00:00:00Z"),
            ["2026-03-28T01:30", "2026-03-29T01:30", "2026-03-30T00:30"]
        );
        // 02:00 moves to 03:00, which is planned anyway: one time, not two.
        assert_eq!(
            berlin("0 2,3 * * *", "2026-03-28T12:00:00Z"),
            ["2026-03-29T01:00", "2026-03-30T00:00", "2026-03-30T01:00"]
        );
        // 02:30 comes twice: only the first.
        assert_eq!(
            berlin("30 2 * * *", "2026-10-24T12:00:00Z"),
            ["2026-10-25T00:30", "2026-10-26T01:30", "2026-10-27T01:30"]
        );
        // Every half hour stays every half hour.
        for start in ["2026-03-29T00:15:00Z", "2026-10-25T00:15:00Z"] {
            let calendar = Calendar::new("*/30 * * * *", "Europe/Berlin").unwrap();
            let mut at = ms(start) - 15 * 60_000;
            for _ in 0..8 {
                assert_eq!(
                    calendar.next_after(at),
                    Some(at + 30 * 60_000),
                    "{}",
                    utc(at)
                );
                at += 30 * 60_000;
            }
        }
    }

    #[test]
    fn unusual_zones() {
        // Lord Howe Island moves its clocks by half an hour: 02:00 to 02:30.
        assert_eq!(
            next(
                "15 2 * * *",
                "Australia/Lord_Howe",
                "2026-10-03T00:00:00Z",
                2
            ),
            ["2026-10-03T15:45", "2026-10-04T15:15"]
        );
        // Beirut skips midnight: 00:00 to 01:00 on 2026-03-29.
        assert_eq!(
            next("0 0 * * *", "Asia/Beirut", "2026-03-27T23:00:00Z", 2),
            ["2026-03-28T22:00", "2026-03-29T21:00"]
        );
        // Samoa had no 2011-12-30. What was planned then runs a day later.
        let samoa = |cron, n| next(cron, "Pacific/Apia", "2011-12-29T12:00:00Z", n);
        assert_eq!(samoa("0 8 30 12 *", 1), ["2011-12-30T18:00"]);
        // Asked on the 31st, before 8:00.
        let planned = Calendar::new("0 8 30 12 *", "Pacific/Apia").unwrap();
        let morning = ms("2011-12-30T12:00:00Z");
        assert_eq!(
            planned.next_after(morning),
            Some(ms("2011-12-30T18:00:00Z"))
        );
        assert_eq!(
            samoa("0 8,20 * * *", 4),
            [
                "2011-12-29T18:00", // the 29th, 8:00
                "2011-12-30T06:00", // the 29th, 20:00
                "2011-12-30T18:00", // the 31st, 8:00
                "2011-12-31T06:00"
            ]
        );
        // The name is not case-sensitive, and old names still work.
        assert_eq!(
            next("0 0 * * *", "asia/calcutta", "2026-01-01T00:00:00Z", 1),
            ["2026-01-01T18:30"]
        );
    }

    /// Against a second way to find the times: look at the local clock in
    /// every single minute. That is exactly the rule if the hour field starts
    /// with `*`, and on days without a clock change for all others.
    #[test]
    fn agrees_with_a_look_at_the_clock_every_minute() {
        let mut state = 7u64;
        let mut below = |n: u64| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (state >> 33) % n
        };
        let (mut planned, mut changes) = (0, 0);
        for round in 0..150 {
            // Each zone with its clock changes of 2026.
            let (zone, days) = [
                ("Europe/Berlin", ["2026-03-29", "2026-10-25"]),
                ("America/New_York", ["2026-03-08", "2026-11-01"]),
                ("Australia/Lord_Howe", ["2026-04-05", "2026-10-04"]),
                ("America/Havana", ["2026-03-08", "2026-11-01"]),
                ("Asia/Kolkata", ["2026-03-08", "2026-11-01"]), // none
            ][below(5) as usize];
            let hour = [
                format!("*/{}", 1 + below(5)),
                "*".into(),
                format!("{}", below(24)),
            ][below(3) as usize]
                .clone();
            let minute = [
                format!("*/{}", 1 + below(40)),
                format!("{},{}", below(60), below(60)),
            ][below(2) as usize]
                .clone();
            let day = [
                "*".to_owned(),
                format!("{}-28", 1 + below(28)),
                "*/2".into(),
            ][below(3) as usize]
                .clone();
            let weekday = ["*".to_owned(), format!("{}", below(8)), "MON-FRI".into()]
                [below(3) as usize]
                .clone();
            let cron = format!("{minute} {hour} {day} * {weekday}");
            let calendar = Calendar::new(&cron, zone).unwrap();
            let around = days[below(2) as usize];
            let start =
                ms(&format!("{around}T00:00:00Z")) - 36 * 3_600_000 + below(3_600_000) as i64;
            let tz = TimeZone::get(zone).unwrap();
            let offset = |at: i64| tz.to_offset(Timestamp::from_millisecond(at).unwrap());
            let end = start + 3 * 86_400_000;
            let changes_here = offset(start) != offset(end);
            if !hour.starts_with('*') && changes_here {
                continue;
            }
            changes += u32::from(changes_here);
            let expected: Vec<i64> = (start / 60_000 + 1..=end / 60_000)
                .map(|m| m * 60_000)
                .filter(|at| {
                    let local = tz.to_datetime(Timestamp::from_millisecond(*at).unwrap());
                    calendar.matches_date(local.date())
                        && calendar.hours >> local.hour() & 1 == 1
                        && calendar.minutes >> local.minute() & 1 == 1
                })
                .collect();
            planned += expected.len();
            let mut found = Vec::new();
            let mut at = start;
            while let Some(next) = calendar.next_after(at).filter(|t| *t <= end) {
                found.push(next);
                at = next;
            }
            assert_eq!(
                found,
                expected,
                "round {round}: {cron} in {zone} from {}",
                utc(start)
            );
            // Backward: from any moment, the last one until then.
            for _ in 0..20 {
                let at = start + below(3 * 86_400_000) as i64;
                if let Some(last) = expected.iter().rfind(|t| **t <= at) {
                    assert_eq!(
                        calendar.latest_until(at),
                        Some(*last),
                        "{cron} in {zone} until {}",
                        utc(at)
                    );
                }
            }
        }
        assert!(planned > 2_000 && changes > 50, "{planned} {changes}");
    }
}
