//! Search presentation: normal GET navigation remains usable without JavaScript.
use crate::{
    home_page::{escape_html, render_story_row, unix_now_seconds, HOME_STYLES},
    page_shell::render_hn_shell,
    search::{SearchQuery, SearchResponse, Sort},
    search_filters::AppliedFilters,
};
use std::fmt::Write;

/// Render initial, results, empty, fallback and error states in the shared shell.
/// User-controlled text is escaped at every HTML boundary; URLs are encoded first.
pub fn render(query: &SearchQuery, result: Option<&SearchResponse>, error: Option<&str>) -> String {
    let q = escape_html(&query.q);
    let raw_domain = join_raw_domains(&query.domain);
    let raw_exclude = join_raw_domains(&query.exclude_domain);
    let min_date = query.min_date.as_deref().unwrap_or("").trim();
    let max_date = query.max_date.as_deref().unwrap_or("").trim();
    let has_any_filter = query.min_score.is_some()
        || !min_date.is_empty()
        || !max_date.is_empty()
        || !raw_domain.is_empty()
        || !raw_exclude.is_empty();
    let is_browse = result.is_some_and(|r| r.retrieval_mode == "browse");

    let mut content = String::new();
    write!(content, r#"<form action="/search" method="get" id="search-form" role="search">
<label for="query">Search stories</label><div class="search-input-row"><input type="search" id="query" name="q" value="{q}" maxlength="2048" placeholder="Search stories (or leave blank to browse with filters)" enterkeyhint="search"><button type="submit" id="search-button">Search</button></div>
<div class="search-options"><p id="search-scope">Stories with 25+ points · Titles &amp; links</p><div class="sort-control"><label for="sort">Order by</label><select id="sort" name="sort">"#).unwrap();
    for (sort, label) in [
        (Sort::Relevance, "Relevance"),
        (Sort::Score, "Points"),
        (Sort::Date, "Newest"),
    ] {
        write!(
            content,
            "<option value=\"{}\"{}>{label}</option>",
            sort.as_str(),
            if sort == query.sort { " selected" } else { "" }
        )
        .unwrap();
    }
    content.push_str("</select></div><button type=\"button\" id=\"details-toggle\" title=\"RRF and tuned scores displayed ×1000\" role=\"switch\" aria-checked=\"false\" hidden><span class=\"toggle-track\" aria-hidden=\"true\"></span>Details</button></div>");
    write!(
        content,
        "<details class=\"search-filters\"{open}><summary>{summary}</summary><fieldset aria-label=\"Search filters\">",
        open = if has_any_filter { " open" } else { "" },
        summary = if has_any_filter { "Filters (active)" } else { "Filters" }
    )
    .unwrap();
    write!(
        content,
        "<label class=\"filter-field\" for=\"min-score\">Min points<input type=\"number\" id=\"min-score\" name=\"min_score\" min=\"0\" step=\"25\" placeholder=\"25+\" value=\"{}\"></label>",
        query.min_score.map_or_else(String::new, |s| s.to_string())
    )
    .unwrap();
    write!(
        content,
        "<label class=\"filter-field\" for=\"min-date\">From<input type=\"date\" id=\"min-date\" name=\"min_date\" value=\"{}\"></label>",
        escape_html(min_date)
    )
    .unwrap();
    write!(
        content,
        "<label class=\"filter-field\" for=\"max-date\">To<input type=\"date\" id=\"max-date\" name=\"max_date\" value=\"{}\"></label>",
        escape_html(max_date)
    )
    .unwrap();
    write!(
        content,
        "<label class=\"filter-field filter-wide\" for=\"domain\">Domain<input type=\"text\" id=\"domain\" name=\"domain\" placeholder=\"github.com, arxiv.org\" value=\"{}\"></label>",
        escape_html(&raw_domain)
    )
    .unwrap();
    write!(
        content,
        "<label class=\"filter-field filter-wide\" for=\"exclude-domain\">Exclude<input type=\"text\" id=\"exclude-domain\" name=\"exclude_domain\" placeholder=\"medium.com\" value=\"{}\"></label>",
        escape_html(&raw_exclude)
    )
    .unwrap();
    if has_any_filter {
        let mut clear_href = format!("/search?q={}&amp;sort={}", encode(&query.q), query.sort.as_str());
        if query.freshness > 0 {
            write!(clear_href, "&amp;freshness={}", query.freshness).unwrap();
        }
        if query.votes > 0 {
            write!(clear_href, "&amp;votes={}", query.votes).unwrap();
        }
        write!(content, "<a class=\"clear-filters\" href=\"{clear_href}\">Clear filters</a>").unwrap();
    }
    content.push_str("</fieldset></details><p id=\"search-progress\" role=\"status\" hidden>Searching…</p></form>");
    if !is_browse {
        content.push_str("<details class=\"ranking-boosts\"><summary>Ranking boosts</summary>");
        write!(content, "<form action=\"/search\" method=\"get\" id=\"tuning-form\"><input type=\"hidden\" name=\"q\" value=\"{q}\"><input type=\"hidden\" name=\"sort\" value=\"relevance\">").unwrap();
        if let Some(result) = result.filter(|r| r.sort == Sort::Relevance) {
            write!(
                content,
                "<input type=\"hidden\" name=\"session\" value=\"{}\">",
                result.session
            )
            .unwrap();
        }
        write_hidden_filters(&mut content, query, &raw_domain, &raw_exclude, min_date, max_date);
        content.push_str("<fieldset aria-label=\"Ranking boosts\">");
        for (name, label, value) in [
            ("freshness", "Freshness", query.freshness),
            ("votes", "Votes", query.votes),
        ] {
            write!(content, "<label class=\"boost\" for=\"{name}\">{label}<input type=\"range\" id=\"{name}\" name=\"{name}\" min=\"0\" max=\"100\" step=\"5\" value=\"{value}\"><output for=\"{name}\">{value}</output></label>").unwrap();
        }
        content.push_str("<button type=\"submit\">Apply</button> <button type=\"button\" id=\"reset-boosts\" hidden>Reset</button><p>0 = original relevance. Freshness: 30-day half-life. Votes: logarithmic, capped at 1,000. Boosts reorder retrieved matches in relevance mode.</p></fieldset></form></details>");
    }
    if let Some(error) = error {
        write!(
            content,
            "<div class=\"search-notice error\" role=\"alert\">{}</div>",
            escape_html(error)
        )
        .unwrap();
    } else if let Some(result) = result {
        let mode = match result.retrieval_mode {
            "hybrid" => "Related stories",
            "browse" => "Matching stories",
            _ => "Keyword matches",
        };
        if result.retrieval_mode == "keyword-only" {
            content.push_str("<p class=\"search-notice\">Semantic search is unavailable. Showing title keyword matches for this search.</p>");
        }
        write!(content, "<section class=\"search-results\" aria-labelledby=\"results-title\"><div class=\"results-heading\"><h2 id=\"results-title\">{mode}</h2><span>Page {}</span></div>", result.page).unwrap();
        if result.sort != Sort::Relevance && result.retrieval_mode != "browse" {
            content.push_str("<p class=\"ranking-note\">Ordering applies to the best matches retrieved for this query.</p>");
        }
        if result.results.is_empty() {
            let hint = if has_any_filter {
                "Try loosening your filters or using another description. Only stories with 25+ points are included."
            } else {
                "Try another description or a distinctive name. Only stories with 25+ points are included."
            };
            write!(content, "<div class=\"search-empty\"><h3>No stories to show.</h3><p>{hint}</p></div>").unwrap();
        } else {
            content.push_str("<div class=\"story-list\">");
            for (index, story) in result.results.iter().enumerate() {
                let rank_label = result.ranks.get(&story.id).map(|rank| rank.inline_label());
                render_story_row(
                    story,
                    (result.page - 1) * 20 + index + 1,
                    unix_now_seconds(),
                    rank_label.as_deref(),
                    &mut content,
                );
            }
            content.push_str("</div>");
        }
        content.push_str("<nav class=\"pager\" aria-label=\"Search pages\">");
        if result.page > 1 {
            page_link(&mut content, result, result.page - 1, "Previous");
        }
        if result.has_more {
            page_link(&mut content, result, result.page + 1, "More");
        }
        content.push_str("</nav></section>");
    }
    let title = if query.q.trim().is_empty() {
        if has_any_filter {
            "Browse — Search HN".into()
        } else {
            "Search — Search HN".into()
        }
    } else {
        format!("{} — Search HN", escape_html(&query.q))
    };
    render_hn_shell(
        &title,
        &format!("{DETAILS_INIT}{HOME_STYLES}{STYLES}"),
        None,
        &content,
        Some(SCRIPT),
    )
}

fn join_raw_domains(values: &[String]) -> String {
    values
        .iter()
        .map(|v| v.trim())
        .filter(|v| !v.is_empty())
        .collect::<Vec<_>>()
        .join(", ")
}

fn write_hidden_filters(
    out: &mut String,
    query: &SearchQuery,
    raw_domain: &str,
    raw_exclude: &str,
    min_date: &str,
    max_date: &str,
) {
    if let Some(score) = query.min_score {
        write!(out, "<input type=\"hidden\" name=\"min_score\" value=\"{score}\">").unwrap();
    }
    if !min_date.is_empty() {
        write!(
            out,
            "<input type=\"hidden\" name=\"min_date\" value=\"{}\">",
            escape_html(min_date)
        )
        .unwrap();
    }
    if !max_date.is_empty() {
        write!(
            out,
            "<input type=\"hidden\" name=\"max_date\" value=\"{}\">",
            escape_html(max_date)
        )
        .unwrap();
    }
    if !raw_domain.is_empty() {
        write!(
            out,
            "<input type=\"hidden\" name=\"domain\" value=\"{}\">",
            escape_html(raw_domain)
        )
        .unwrap();
    }
    if !raw_exclude.is_empty() {
        write!(
            out,
            "<input type=\"hidden\" name=\"exclude_domain\" value=\"{}\">",
            escape_html(raw_exclude)
        )
        .unwrap();
    }
}

fn append_filter_query_params(out: &mut String, filters: &AppliedFilters) {
    if let Some(score) = filters.min_score {
        write!(out, "&amp;min_score={score}").unwrap();
    }
    if let Some(min_date) = &filters.min_date {
        write!(out, "&amp;min_date={}", encode(min_date)).unwrap();
    }
    if let Some(max_date) = &filters.max_date {
        write!(out, "&amp;max_date={}", encode(max_date)).unwrap();
    }
    if !filters.domain.is_empty() {
        write!(out, "&amp;domain={}", encode(&filters.domain.join(","))).unwrap();
    }
    if !filters.exclude_domain.is_empty() {
        write!(
            out,
            "&amp;exclude_domain={}",
            encode(&filters.exclude_domain.join(","))
        )
        .unwrap();
    }
}

fn page_link(out: &mut String, r: &SearchResponse, page: usize, label: &str) {
    write!(
        out,
        "<a href=\"/search?q={}&amp;sort={}&amp;session={}&amp;freshness={}&amp;votes={}&amp;page={page}",
        encode(&r.query),
        r.sort.as_str(),
        r.session,
        r.tuning.freshness,
        r.tuning.votes
    )
    .unwrap();
    append_filter_query_params(out, &r.filters);
    write!(out, "\">{label}</a>").unwrap();
}
/// Encode UTF-8 bytes as a query component, including reserved HTML/URL characters.
fn encode(value: &str) -> String {
    let mut result = String::new();
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
            result.push(byte as char);
        } else {
            write!(result, "%{byte:02X}").unwrap();
        }
    }
    result
}
// Apply the saved preference before rows paint, avoiding a flash of hidden details.
const DETAILS_INIT: &str = r#"<script>
try { document.documentElement.classList.toggle('show-search-details', localStorage.getItem('searchhn.details') === 'true'); } catch (_) {}
</script>"#;
const SCRIPT: &str = r#"<script>
const form = document.getElementById('search-form');
const tuningForm = document.getElementById('tuning-form');
if (tuningForm) {
  for (const slider of tuningForm.querySelectorAll('input[type="range"]')) {
    slider.addEventListener('input', () => { slider.nextElementSibling.value = slider.value; });
    slider.addEventListener('change', () => tuningForm.requestSubmit());
    const remembered = document.createElement('input');
    remembered.type = 'hidden'; remembered.name = slider.name; remembered.value = slider.value;
    form.appendChild(remembered);
  }
  const resetBoosts = document.getElementById('reset-boosts');
  if (resetBoosts) {
    resetBoosts.hidden = false;
    resetBoosts.addEventListener('click', () => {
      for (const slider of tuningForm.querySelectorAll('input[type="range"]')) slider.value = '0';
      tuningForm.requestSubmit();
    });
  }
}
const detailsToggle = document.getElementById('details-toggle');
function syncDetails() {
  detailsToggle.setAttribute('aria-checked', String(document.documentElement.classList.contains('show-search-details')));
}
detailsToggle.hidden = false;
syncDetails();
detailsToggle.addEventListener('click', () => {
  const enabled = document.documentElement.classList.toggle('show-search-details');
  syncDetails();
  try { localStorage.setItem('searchhn.details', String(enabled)); } catch (_) {}
});
const optionalFilterInputs = Array.from(form.querySelectorAll('.search-filters input'));
function resetSearch() {
  document.getElementById('search-progress').hidden = true;
  document.getElementById('search-button').disabled = false;
  form.removeAttribute('aria-busy');
  for (const input of optionalFilterInputs) input.disabled = false;
}
form.addEventListener('submit', () => {
  for (const input of optionalFilterInputs) {
    if (input.value.trim() === '') input.disabled = true;
  }
  document.getElementById('search-progress').hidden = false;
  document.getElementById('search-button').disabled = true;
  form.setAttribute('aria-busy', 'true');
});
window.addEventListener('pageshow', resetSearch);
</script>"#;
const STYLES: &str = r#"<style>
.search-filters { margin-top: 8px; }
.search-filters summary, .ranking-boosts summary { color: var(--muted); font-size: 11px; cursor: pointer; }
.search-filters fieldset { display: flex; flex-wrap: wrap; align-items: flex-end; gap: 8px 12px; border: 1px solid var(--muted); padding: 8px; margin-top: 6px; font-size: 11px; }
.filter-field { display: flex; flex-direction: column; gap: 2px; color: var(--muted); }
.filter-field input { height: 24px; padding: 1px 5px; border: 1px solid var(--muted); border-radius: 0; background: var(--panel); color: var(--text); font: 12px Verdana,sans-serif; }
.filter-field input[type="number"] { width: 82px; }
.filter-wide input { width: 175px; }
.clear-filters { font-size: 11px; color: var(--muted); padding-bottom: 4px; }
.ranking-boosts { max-width: 760px; margin: 0 0 16px; }
#tuning-form { margin-top: 8px; }
#tuning-form fieldset { border: 1px solid var(--muted); padding: 6px 8px; font-size: 11px; }
.boost { display: inline-flex; align-items: center; gap: 6px; margin-right: 14px; }
.boost input { width: 125px; accent-color: #ff6600; }
.boost output { display: inline-block; min-width: 3ch; font-variant-numeric: tabular-nums; }
#tuning-form p { color: var(--muted); font-size: 10px; margin: 6px 0 0; line-height: 1.4; }
.search-details { display: none; }
.show-search-details .search-details { display: inline; }
#details-toggle { border: 0; background: transparent; padding: 0; font-size: 11px; color: var(--muted); }
#details-toggle:not([hidden]) { display: inline-flex; align-items: center; gap: 5px; }
.toggle-track { display: inline-block; width: 26px; height: 14px; border: 1px solid var(--muted); border-radius: 10px; position: relative; }
.toggle-track::after { content: ''; width: 8px; height: 8px; background: var(--muted); border-radius: 50%; position: absolute; left: 2px; top: 2px; }
#details-toggle[aria-checked="true"] .toggle-track { background: var(--hn-orange); border-color: var(--hn-orange); }
#details-toggle[aria-checked="true"] .toggle-track::after { left: 14px; background: #000; }
#search-form { position: relative; margin: 0 0 20px; max-width: 760px; }
#search-form > label { display: block; font-size: 14px; font-weight: bold; margin-bottom: 8px; }
.search-input-row { display: flex; align-items: center; gap: 6px; }
#query { flex: 1; min-width: 0; height: 28px; padding: 2px 5px; border: 1px solid var(--muted); border-radius: 0; background: var(--panel); color: var(--text); font: 13px Verdana,sans-serif; }
button, select { font: 12px Verdana,sans-serif; color: var(--text); background: var(--panel); border: 1px solid var(--muted); border-radius: 0; }
button { min-height: 28px; padding: 2px 10px; cursor: pointer; }
button:disabled { color: var(--muted); cursor: wait; }
select { min-height: 25px; padding: 1px 3px; }
.search-options { display: flex; align-items: center; flex-wrap: wrap; gap: 8px 20px; margin-top: 7px; }
#search-scope { margin: 0; font-size: 10px; color: var(--muted); }
.sort-control { display: flex; align-items: center; gap: 5px; }
#search-progress { position: absolute; top: 100%; margin: 3px 0 0; }
.sort-control label, #search-progress { font-size: 11px; color: var(--muted); }
a:focus-visible, input:focus-visible, button:focus-visible, select:focus-visible { outline: 2px solid #ff6600; outline-offset: 2px; }
.results-heading { display: flex; align-items: baseline; gap: 12px; margin-bottom: 14px; }
h2 { font-size: 12px; font-weight: normal; margin: 0; }
.results-heading > span, .ranking-note { font-size: 10px; color: var(--muted); }
.search-notice { font-size: 12px; line-height: 1.5; color: var(--muted); }
.error { color: var(--error-text); }
.search-empty { font-size: 12px; line-height: 1.5; color: var(--muted); }
.search-empty h3 { font-size: 12px; font-weight: normal; }
@media(max-width:640px) {
 #query { font-size: 16px; height: 34px; }
 button { min-height: 34px; }
 select { min-height: 30px; }
}
</style>"#;

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn escapes_query_in_attribute_and_title() {
        let html = render(
            &SearchQuery {
                q: "\"><script>alert(1)</script>".into(),
                ..Default::default()
            },
            None,
            None,
        );
        assert!(!html.contains("<script>alert(1)"));
        assert!(html.contains("&quot;&gt;&lt;script&gt;"));
        assert_eq!(encode("a&日"), "a%26%E6%97%A5");
    }

    #[test]
    fn preserves_filters_in_form_boosts_and_pager() {
        let query = SearchQuery {
            q: "sqlite".into(),
            min_score: Some(100),
            min_date: Some("2024-01-01".into()),
            domain: vec!["github.com, arxiv.org".into()],
            ..Default::default()
        };
        let response = SearchResponse {
            query: "sqlite".into(),
            sort: Sort::Relevance,
            page: 1,
            session: 42,
            tuning: query.tuning(),
            filters: query.filters().unwrap(),
            retrieval_mode: "hybrid",
            has_more: true,
            results: Vec::new(),
            ranks: std::collections::HashMap::new(),
        };
        let html = render(&query, Some(&response), None);
        assert!(html.contains("<details class=\"search-filters\" open>"));
        assert!(html.contains("Clear filters"));
        assert!(html.contains("<input type=\"hidden\" name=\"min_score\" value=\"100\">"));
        assert!(html.contains("&amp;min_score=100&amp;min_date=2024-01-01&amp;domain=arxiv.org%2Cgithub.com"));
    }

    #[test]
    fn browse_mode_hides_ranking_boosts_and_renders_cleanly() {
        let query = SearchQuery {
            domain: vec!["arxiv.org".into()],
            ..Default::default()
        };
        let response = SearchResponse {
            query: String::new(),
            sort: Sort::Score,
            page: 1,
            session: 7,
            tuning: query.tuning(),
            filters: query.filters().unwrap(),
            retrieval_mode: "browse",
            has_more: false,
            results: Vec::new(),
            ranks: std::collections::HashMap::new(),
        };
        let html = render(&query, Some(&response), None);
        assert!(html.contains("Browse — Search HN"));
        assert!(html.contains("Matching stories"));
        assert!(!html.contains("id=\"tuning-form\""));
    }
}
