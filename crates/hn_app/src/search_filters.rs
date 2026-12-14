//! Search filter parsing, normalization, and parameterized SQL clause construction.
//!
//! Filters are accepted from both repeated query parameters (`?domain=a&domain=b`,
//! enabled by `axum_extra::extract::Query`) and comma-separated lists
//! (`?domain=a,b`), then normalized into a canonical [`AppliedFilters`] value.
//! Canonicalization serves two purposes:
//! 1. Session snapshot validation compares applied filters regardless of whether
//!    the caller passed comma-separated or repeated parameters, or mixed casing.
//! 2. Echoing `AppliedFilters` back in `SearchResponse` lets API clients (such as
//!    the agent CLI wrapper) verify that every requested filter was honored without
//!    needing fail-closed parameter rejection on the server.

use diesel::{
    pg::Pg,
    query_builder::{BoxedSqlQuery, SqlQuery},
    sql_types::{Array, BigInt, Text},
};
use serde::Serialize;

/// Canonical, validated search filters applied to both retrieval branches and
/// echoed back in [`crate::search::SearchResponse`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct AppliedFilters {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_score: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_date: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_date: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub domain: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub exclude_domain: Vec<String>,
}

impl AppliedFilters {
    /// Validates and normalizes raw query parameters into canonical filters.
    ///
    /// Date strings are validated as real `YYYY-MM-DD` calendar dates before
    /// reaching PostgreSQL so malformed input yields a clean `400 Bad Request`
    /// instead of a database cast failure.
    pub fn from_raw(
        min_score: Option<i64>,
        min_date: Option<&str>,
        max_date: Option<&str>,
        domain: &[String],
        exclude_domain: &[String],
    ) -> Result<Self, &'static str> {
        if let Some(score) = min_score {
            if score < 0 {
                return Err("min_score must be non-negative.");
            }
        }

        let min_date = normalize_optional_date(min_date)?;
        let max_date = normalize_optional_date(max_date)?;
        if let (Some(min), Some(max)) = (&min_date, &max_date) {
            if min > max {
                return Err("min_date must not be after max_date.");
            }
        }

        Ok(Self {
            min_score,
            min_date,
            max_date,
            domain: normalize_domains(domain),
            exclude_domain: normalize_domains(exclude_domain),
        })
    }

    /// Returns `true` when no filter constraints are active.
    pub fn is_empty(&self) -> bool {
        self.min_score.is_none()
            && self.min_date.is_none()
            && self.max_date.is_none()
            && self.domain.is_empty()
            && self.exclude_domain.is_empty()
    }

    /// Builds the `WHERE` predicate over `items i`, starting with
    /// `public.story_search_eligible(i)` and appending numbered `$N` bindings
    /// starting at `first_param`.
    ///
    /// Must stay in lockstep with [`Self::bind_to`].
    pub fn where_clause(&self, first_param: usize) -> String {
        let mut clauses = vec!["public.story_search_eligible(i)".to_string()];
        let mut next = first_param;

        if self.min_score.is_some() {
            clauses.push(format!("i.score >= ${next}"));
            next += 1;
        }
        if self.min_date.is_some() {
            clauses.push(format!("i.day >= ${next}::date"));
            next += 1;
        }
        if self.max_date.is_some() {
            clauses.push(format!("i.day <= ${next}::date"));
            next += 1;
        }
        if !self.domain.is_empty() {
            clauses.push(format!(
                "regexp_replace(lower(coalesce(i.domain, '')), '^www\\.', '') = ANY(${next})"
            ));
            next += 1;
        }
        if !self.exclude_domain.is_empty() {
            clauses.push(format!(
                "NOT (regexp_replace(lower(coalesce(i.domain, '')), '^www\\.', '') = ANY(${next}))"
            ));
        }

        clauses.join(" AND ")
    }

    /// Binds active filter values onto a boxed Diesel `SqlQuery` in the exact
    /// parameter order produced by [`Self::where_clause`].
    pub fn bind_to<'a>(
        &'a self,
        mut query: BoxedSqlQuery<'a, Pg, SqlQuery>,
    ) -> BoxedSqlQuery<'a, Pg, SqlQuery> {
        if let Some(score) = self.min_score {
            query = query.bind::<BigInt, _>(score);
        }
        if let Some(min_date) = &self.min_date {
            query = query.bind::<Text, _>(min_date);
        }
        if let Some(max_date) = &self.max_date {
            query = query.bind::<Text, _>(max_date);
        }
        if !self.domain.is_empty() {
            query = query.bind::<Array<Text>, _>(&self.domain);
        }
        if !self.exclude_domain.is_empty() {
            query = query.bind::<Array<Text>, _>(&self.exclude_domain);
        }
        query
    }
}

/// Parses an optional `YYYY-MM-DD` date string, treating blank values as `None`.
fn normalize_optional_date(raw: Option<&str>) -> Result<Option<String>, &'static str> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if !is_valid_iso_date(trimmed) {
        return Err("Dates must use valid YYYY-MM-DD format.");
    }
    Ok(Some(trimmed.to_string()))
}

/// Validates a calendar date in strict `YYYY-MM-DD` format without pulling in a
/// datetime crate.
fn is_valid_iso_date(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return false;
    }
    let Ok(year) = value[0..4].parse::<u32>() else {
        return false;
    };
    let Ok(month) = value[5..7].parse::<u32>() else {
        return false;
    };
    let Ok(day) = value[8..10].parse::<u32>() else {
        return false;
    };
    if year < 1970 || !(1..=12).contains(&month) || day == 0 {
        return false;
    }
    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            let leap = (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0);
            if leap { 29 } else { 28 }
        }
        _ => return false,
    };
    day <= max_day
}

/// Normalizes a list of raw domain filter parameters.
///
/// Each element may itself contain comma-separated domains. Values are trimmed,
/// lowercased, stripped of any accidental scheme/path/port and leading `www.`,
/// then sorted and deduplicated for deterministic snapshot comparison.
fn normalize_domains(raw: &[String]) -> Vec<String> {
    let mut normalized: Vec<String> = raw
        .iter()
        .flat_map(|entry| entry.split(','))
        .filter_map(normalize_single_domain)
        .collect();
    normalized.sort();
    normalized.dedup();
    normalized
}

fn normalize_single_domain(raw: &str) -> Option<String> {
    let mut s = raw.trim().to_ascii_lowercase();
    for prefix in ["https://", "http://"] {
        if let Some(rest) = s.strip_prefix(prefix) {
            s = rest.to_string();
            break;
        }
    }
    let host = s
        .split('/')
        .next()
        .unwrap_or("")
        .split('?')
        .next()
        .unwrap_or("")
        .split(':')
        .next()
        .unwrap_or("")
        .trim_end_matches('.');
    let host = host.strip_prefix("www.").unwrap_or(host);
    if host.is_empty() {
        None
    } else {
        Some(host.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_comma_and_repeated_domains_identically() {
        let comma = AppliedFilters::from_raw(
            None,
            None,
            None,
            &["WWW.GitHub.com, https://arxiv.org/abs/123 , github.com".into()],
            &[],
        )
        .unwrap();
        let repeated = AppliedFilters::from_raw(
            None,
            None,
            None,
            &["arxiv.org".into(), "www.github.com".into()],
            &[],
        )
        .unwrap();
        assert_eq!(comma, repeated);
        assert_eq!(comma.domain, vec!["arxiv.org", "github.com"]);
    }

    #[test]
    fn validates_iso_dates_and_ranges() {
        assert!(AppliedFilters::from_raw(None, Some("2024-02-29"), Some("2024-03-01"), &[], &[]).is_ok());
        assert!(AppliedFilters::from_raw(None, Some("2023-02-29"), None, &[], &[]).is_err());
        assert!(AppliedFilters::from_raw(None, Some("2025-05-01"), Some("2024-05-01"), &[], &[]).is_err());
        assert!(AppliedFilters::from_raw(None, Some("not-a-date"), None, &[], &[]).is_err());
        // Blank date strings collapse to None.
        let blank = AppliedFilters::from_raw(None, Some("  "), Some(""), &[], &[]).unwrap();
        assert!(blank.is_empty());
    }

    #[test]
    fn rejects_negative_min_score() {
        assert!(AppliedFilters::from_raw(Some(-1), None, None, &[], &[]).is_err());
        let ok = AppliedFilters::from_raw(Some(0), None, None, &[], &[]).unwrap();
        assert!(!ok.is_empty());
    }

    #[test]
    fn builds_numbered_where_clause_starting_at_given_param() {
        let filters = AppliedFilters::from_raw(
            Some(100),
            Some("2023-01-01"),
            Some("2025-12-31"),
            &["github.com".into()],
            &["medium.com".into()],
        )
        .unwrap();
        let clause = filters.where_clause(2);
        assert!(clause.starts_with("public.story_search_eligible(i)"));
        assert!(clause.contains("i.score >= $2"));
        assert!(clause.contains("i.day >= $3::date"));
        assert!(clause.contains("i.day <= $4::date"));
        assert!(clause.contains("= ANY($5)"));
        assert!(clause.contains("NOT (regexp_replace"));
        assert!(clause.contains("= ANY($6)"));
    }
}
