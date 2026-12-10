#[derive(Clone, Copy)]
pub(crate) enum Field {
    Year,
    Month,
    DayOfMonth,
    DayOfWeek,
    DayOfYear,
    DaysInMonth,
    Hour,
    Minute,
}

impl Field {
    pub(crate) fn named(name: &str) -> Option<Self> {
        Some(match name {
            "year" => Self::Year,
            "month" => Self::Month,
            "day_of_month" => Self::DayOfMonth,
            "day_of_week" => Self::DayOfWeek,
            "day_of_year" => Self::DayOfYear,
            "days_in_month" => Self::DaysInMonth,
            "hour" => Self::Hour,
            "minute" => Self::Minute,
            _ => return None,
        })
    }

    pub(crate) fn at(self, unix_seconds: i64) -> f64 {
        // Go's time.Time counts absolute days from March 1 on a 400-year
        // boundary. Use the same unsigned epoch even at the ends of Unix time.
        const YEARS_BEFORE_ZERO: u64 = 292_277_022_400;
        const EPOCH_DAYS: u64 = YEARS_BEFORE_ZERO / 400 * 146_097 + 719_468;
        let absolute_seconds = (unix_seconds as u64).wrapping_add(EPOCH_DAYS * 86_400);
        let days = absolute_seconds / 86_400;
        match self {
            Self::Hour => return (absolute_seconds / 3_600 % 24) as f64,
            Self::Minute => return (absolute_seconds / 60 % 60) as f64,
            Self::DayOfWeek => return ((days as i64 - EPOCH_DAYS as i64 + 4).rem_euclid(7)) as f64,
            _ => {}
        }
        // March-based Gregorian cycles put the leap day at the end of the year.
        let era_day = days % 146_097;
        let era_year = (era_day - era_day / 1_460 + era_day / 36_524 - era_day / 146_096) / 365;
        let march_day = era_day - (365 * era_year + era_year / 4 - era_year / 100);
        let march_month = (5 * march_day + 2) / 153;
        let day = march_day - (153 * march_month + 2) / 5 + 1;
        let month = (march_month + 2) % 12 + 1;
        let year = (days / 146_097 * 400 + era_year + u64::from(month <= 2)) as i64
            - YEARS_BEFORE_ZERO as i64;
        let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
        match self {
            Self::Year => year as f64,
            Self::Month => month as f64,
            Self::DayOfMonth => day as f64,
            Self::DayOfYear => {
                (if month <= 2 {
                    march_day - 305
                } else {
                    march_day + 60 + u64::from(leap)
                }) as f64
            }
            Self::DaysInMonth => match month {
                2 => {
                    if leap {
                        29.0
                    } else {
                        28.0
                    }
                }
                4 | 6 | 9 | 11 => 30.0,
                _ => 31.0,
            },
            Self::DayOfWeek | Self::Hour | Self::Minute => unreachable!(),
        }
    }
}
