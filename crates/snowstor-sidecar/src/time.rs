//! RFC 3339 UTC timestamp formatting with nanosecond precision.

use chrono::{DateTime, SecondsFormat, Utc};

use crate::error::{SidecarError, SidecarResult};

/// Format a timestamp as UTC RFC 3339 with exactly nine fractional digits.
pub(crate) fn format_utc(value: DateTime<Utc>) -> String {
    value.to_rfc3339_opts(SecondsFormat::Nanos, true)
}

/// Parse an RFC 3339 timestamp and normalize it to UTC.
pub(crate) fn parse_utc(value: &str, field: &str) -> SidecarResult<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(value)
        .map(|parsed| parsed.with_timezone(&Utc))
        .map_err(|error| {
            SidecarError::InvalidData(format!(
                "invalid RFC 3339 timestamp in {field}: {value:?}: {error}"
            ))
        })
}

/// Parse and re-format an RFC 3339 timestamp into canonical UTC nanosecond text.
pub(crate) fn normalize_utc_text(value: &str, field: &str) -> SidecarResult<String> {
    Ok(format_utc(parse_utc(value, field)?))
}
