---
name: hn-query
description: Search Hacker News stories (hybrid semantic + title BM25) and browse story comment trees as compact pseudo-XML via a zero-dependency Python stdlib CLI (`scripts/hn.py`) backed by the Search HN HTTP API.
---

# HN Query

Use the bundled `scripts/hn.py` CLI to search Hacker News stories and read comment
threads. It uses only the Python 3 standard library and talks over HTTP to the
Search HN API—no database credentials, `.env`, or external packages required.

Run it with `python3 <skill-dir>/scripts/hn.py ...` (or `uv run <skill-dir>/scripts/hn.py ...`).

## Configuration

- `HN_API_BASE` — Search HN API base URL (default: `http://magi06-searchhn-worker:3001`).
- `HN_CACHE_DIR` — Local cache directory for downloaded comment trees (default: `/tmp/hn_query`, 10-minute TTL).

## Search Stories (`search`)

Runs hybrid semantic (title + URL embeddings) + title BM25 search over eligible
stories (score ≥ 25). Supports natural-language queries as well as specific names.

```bash
python3 scripts/hn.py search "modern replacements for classic unix tools" \
  --min-date 2023-01-01 \
  --min-score 100 \
  --limit 15
```

Filter by domain (comma-separated or repeatable `--domain` / `--exclude-domain`,
automatically normalized to strip `www.` and lowercase):

```bash
python3 scripts/hn.py search "postgres" \
  --domain github.com,arxiv.org \
  --exclude-domain medium.com \
  --sort score
```

Options:
- `--sort relevance|score|date` (default: `relevance`). Note: `score` and `date` reorder the top ≤200 fused candidates; when filtering to a small set of domains, prefer `--sort relevance` paired with `--min-score` or `--votes`.
- `--limit N` (1–200, default: `20`), `--offset K` (0–199, default: `0`).
- `--min-score N`, `--min-date YYYY-MM-DD`, `--max-date YYYY-MM-DD`.
- `--domain D`, `--exclude-domain D` (comma-separated or repeated).
- `--freshness 0..100`, `--votes 0..100` (relevance-mode soft boosts; use `--min-date` for a hard recency cutoff).

## Browse Stories Without a Query (`browse`)

List top or newest stories matching filters without semantic search:

```bash
python3 scripts/hn.py browse --domain arxiv.org --min-date 2025-01-01 --min-score 200
python3 scripts/hn.py browse --domain github.com --min-score 500 --sort date --limit 30
```

Requires at least one filter (`--min-score`, `--min-date`, `--max-date`, `--domain`, or `--exclude-domain`). Allowed `--sort` values: `score|date` (default: `score`).

## Browse Comment Trees (`comments`)

Fetches `/api/stories/{id}/tree` once, caches it locally, and renders a
token-budgeted pseudo-XML window. Every elision emits either a `hidden="N"`
attribute on a comment or a `<more next="..."/>` element carrying the exact
continuation command.

```bash
# Broad skim of a story (defaults: top 8, depth 1, 3 replies each, ~2200 token budget)
python3 scripts/hn.py comments 50872798

# Page further down top-level comments
python3 scripts/hn.py comments 50872798 --offset 8

# Search within a large thread (case-insensitive regex; uses rg if available, else Python re)
python3 scripts/hn.py comments 50872798 --grep "rust|sqlite"

# Drill into a specific comment branch (defaults: top 10, depth 3, 5 replies each)
python3 scripts/hn.py comments 50872798 --under 50874935

# Expand an entire sub-branch under a specific comment (budget still applies)
python3 scripts/hn.py comments 50872798 --under 50874935 --all

# Read one long, truncated comment in full without its replies
python3 scripts/hn.py comments 50872798 --under 50876680 --top 0
```

Options:
- `--under ID`: focus on one comment and its replies (focus body is never truncated).
- `--grep PATTERN`: filter comments in the thread (or under `--under`) by case-insensitive regex, returning matching comments with their `path="root > ... > id"` for easy `--under` follow-up. Uses `rg` if installed, falling back to Python `re`.
- `--offset K`: skip `K` items at the focus level.
- `--top N|all`, `--depth N|all`, `--replies N|all`: override window shape.
- `--all`: shorthand for `--top all --depth all --replies all` (intended for use with `--under`; `--budget` still caps output).
- `--budget N|none`: approximate token budget (default: `2200`, sized to stay under typical agent stdout caps).

## Output Format

All commands emit compact pseudo-XML to stdout and short operational summaries
(or filter-mismatch / fallback warnings) to stderr:

- `search` / `browse`: `<results ...>` containing `<story id score comments date by [domain] [url]>Title</story>` and optional `<more next="..."/>`.
- `comments`: `<thread story title by score date comments top_level [url] [under path]>`, optional `<story_text>` on page 1, nested `<comment id by [replies] [hidden] [deleted]>`, and `<more reason="limit|budget" replies comments next="..."/>`.
