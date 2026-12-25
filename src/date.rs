//! Release-date selection.
//!
//! MusicBrainz stores release dates as per-country *events* in
//! `release_country` (+ `release_unknown_country`), not on the release row.
//! A release may have several events; we pick the earliest meaningful one and
//! render it in MB's partial-date format ("YYYY", "YYYY-MM", "YYYY-MM-DD", or
//! "" when unknown).

/// The date `days` ago in UTC as `YYYY-MM-DD`, to compare with the dates of the providers.
#[must_use]
pub fn days_ago(days: i64) -> String {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    civil(now.map_or(0, |since| since.as_secs().cast_signed()) / 86_400 - days)
}

/// Howard Hinnant's `civil_from_days`, for days since 1970-01-01.
fn civil(days: i64) -> String {
    let days = days + 719_468;
    let era = days.div_euclid(146_097);
    let day_of_era = days.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * shifted + 2) / 5 + 1;
    let month = if shifted < 10 { shifted + 3 } else { shifted - 9 };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    format!("{year:04}-{month:02}-{day:02}")
}

/// A single date event: any of the components may be missing (NULL in the DB).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DateEvent {
    pub year: Option<i32>,
    pub month: Option<i32>,
    pub day: Option<i32>,
    /// True for the `release_unknown_country` table (no country code).
    pub is_xw: bool,
}

impl DateEvent {
    /// Sort key: events without a year sort last; otherwise earliest
    /// year/month/day wins, and `XW` (worldwide) breaks ties.
    fn order_key(self) -> (i32, i32, i32, u8) {
        (
            self.year.unwrap_or(i32::MAX),
            self.month.unwrap_or(i32::MAX),
            self.day.unwrap_or(i32::MAX),
            u8::from(!self.is_xw),
        )
    }

    /// Render as a MusicBrainz partial date string.
    #[must_use]
    pub fn render(self) -> String {
        match (self.year, self.month, self.day) {
            (Some(y), Some(m), Some(d)) => format!("{y:04}-{m:02}-{d:02}"),
            (Some(y), Some(m), None) => format!("{y:04}-{m:02}"),
            (Some(y), None, _) => format!("{y:04}"),
            _ => String::new(),
        }
    }
}

/// Pick the earliest date event and render it. Returns "" when none usable.
#[must_use]
pub fn select_release_date(events: &[DateEvent]) -> String {
    events
        .iter()
        .copied()
        .filter(|e| e.year.is_some())
        .min_by_key(|e| e.order_key())
        .map_or_else(String::new, DateEvent::render)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn days_become_dates() {
        for (days, date) in [
            (0, "1970-01-01"),
            (-1, "1969-12-31"),
            (11_016, "2000-02-29"),
            (11_017, "2000-03-01"),
            (20_812, "2026-12-25"),
        ] {
            assert_eq!(civil(days), date);
        }
    }

    fn ev(y: Option<i32>, m: Option<i32>, d: Option<i32>, xw: bool) -> DateEvent {
        DateEvent { year: y, month: m, day: d, is_xw: xw }
    }

    #[test]
    fn empty_is_blank() {
        assert_eq!(select_release_date(&[]), "");
    }

    #[test]
    fn picks_earliest_year() {
        let events =
            [ev(Some(1979), Some(1), Some(1), false), ev(Some(1973), Some(3), Some(1), false)];
        assert_eq!(select_release_date(&events), "1973-03-01");
    }

    #[test]
    fn year_only() {
        assert_eq!(select_release_date(&[ev(Some(1973), None, None, false)]), "1973");
    }

    #[test]
    fn year_month_only() {
        assert_eq!(select_release_date(&[ev(Some(1973), Some(3), None, false)]), "1973-03");
    }

    #[test]
    fn xw_breaks_tie() {
        let events =
            [ev(Some(1973), Some(3), Some(1), false), ev(Some(1973), Some(3), Some(1), true)];
        // Same date, XW preferred.
        let chosen = events.iter().copied().min_by_key(|e| e.order_key()).unwrap();
        assert!(chosen.is_xw);
        assert_eq!(select_release_date(&events), "1973-03-01");
    }

    #[test]
    fn events_without_year_ignored() {
        let events = [ev(None, Some(5), None, false), ev(Some(1980), None, None, false)];
        assert_eq!(select_release_date(&events), "1980");
    }

    #[test]
    fn earlier_month_within_same_year() {
        let events = [ev(Some(1973), Some(10), None, false), ev(Some(1973), Some(3), None, false)];
        assert_eq!(select_release_date(&events), "1973-03");
    }
}
