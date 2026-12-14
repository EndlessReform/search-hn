#!/usr/bin/env python3
"""Self-contained Hacker News search and comment-tree CLI (Python stdlib only).

Consumes the Search HN HTTP API (`/api/search` and `/api/stories/{id}/tree`)
and emits compact pseudo-XML designed for LLM agents:
- `search` / `browse`: hybrid semantic + title BM25 search with score, date,
  and domain filters, plus filter-only browse mode.
- `comments`: fetches a story's comment tree once, caches it on disk, and
  renders a token-budgeted pseudo-XML window with exact `<more next="..."/>`
  continuation commands.

Environment variables:
- `HN_API_BASE`  (default: `http://magi06-searchhn-worker:3001`)
- `HN_CACHE_DIR` (default: `/tmp/hn_query`)
"""

from __future__ import annotations

import argparse
import html
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path

BASE_URL = os.environ.get("HN_API_BASE", "http://magi06-searchhn-worker:3001").rstrip("/")
CACHE_DIR = Path(os.environ.get("HN_CACHE_DIR", "/tmp/hn_query"))
CACHE_TTL_S = 600
CHARS_PER_TOKEN = 4  # stdlib-only estimate; o200k on HN prose measures ~4.0-4.3
BODY_CAP_CHARS = 1500
BODY_CAP_SLACK = 120  # avoid replacing a short tail with a longer elision notice
DEFAULT_BUDGET = "2200"
PAGE_SIZE = 20
MAX_RESULTS = 200
PROG = "hn.py"
ALL = 10**9


# --------------------------------------------------------------------------- http
def http_get_bytes(path: str, params: list[tuple[str, str]] | None = None) -> bytes:
    """Perform a GET against `BASE_URL` and exit cleanly on HTTP/network errors."""
    url = f"{BASE_URL}{path}"
    if params:
        url = f"{url}?{urllib.parse.urlencode(params)}"
    try:
        with urllib.request.urlopen(url, timeout=30) as response:
            return response.read()
    except urllib.error.HTTPError as error:
        raw = error.read().decode(errors="replace")
        try:
            detail = json.loads(raw).get("error", raw)
        except json.JSONDecodeError:
            detail = raw
        sys.exit(f"error: GET {url} -> HTTP {error.code}: {detail}")
    except urllib.error.URLError as error:
        sys.exit(f"error: GET {url} failed: {error.reason}")


def http_get_json(path: str, params: list[tuple[str, str]] | None = None) -> dict:
    return json.loads(http_get_bytes(path, params))


def attr(value: object) -> str:
    # Escape only characters that break double-quoted attributes; keep single
    # quotes readable in titles and copy-pasteable in `next="..."` commands.
    return html.escape(str(value), quote=False).replace('"', "&quot;")


def escape_body_tags(text: str) -> str:
    """Prevent story titles or comment bodies from colliding with our pseudo-XML tags."""
    return re.sub(r"<(/?)(comment|more|thread|story|story_text|results)\b", r"&lt;\1\2", text)


def format_date(ts: int | None) -> str:
    if not ts:
        return ""
    return time.strftime("%Y-%m-%d", time.gmtime(ts))


# ------------------------------------------------------------------------- search
def normalize_domains(raw: list[str] | None) -> list[str]:
    """Mirror server-side domain normalization for client filter-echo checks."""
    out: set[str] = set()
    for entry in raw or []:
        for part in entry.split(","):
            s = part.strip().lower()
            for prefix in ("https://", "http://"):
                if s.startswith(prefix):
                    s = s[len(prefix) :]
                    break
            host = s.split("/")[0].split("?")[0].split(":")[0].rstrip(".")
            if host.startswith("www."):
                host = host[4:]
            if host:
                out.add(host)
    return sorted(out)


def expected_filters(args: argparse.Namespace) -> dict:
    expected: dict[str, object] = {}
    if args.min_score is not None:
        expected["min_score"] = args.min_score
    if args.min_date:
        expected["min_date"] = args.min_date.strip()
    if args.max_date:
        expected["max_date"] = args.max_date.strip()
    domains = normalize_domains(args.domain)
    if domains:
        expected["domain"] = domains
    excluded = normalize_domains(args.exclude_domain)
    if excluded:
        expected["exclude_domain"] = excluded
    return expected


def check_filter_echo(expected: dict, response: dict) -> None:
    """Warn on stderr if the server ignored or altered any requested filter."""
    if not expected:
        return
    applied = response.get("filters")
    if not isinstance(applied, dict):
        print(
            "warning: server response omitted `filters` echo; requested filters "
            f"({expected}) may have been ignored by an older API server",
            file=sys.stderr,
        )
        return
    if applied != expected:
        print(
            f"warning: filter mismatch — requested {expected}, server applied {applied}",
            file=sys.stderr,
        )


def build_search_params(
    args: argparse.Namespace, *, page: int, session: int | None
) -> list[tuple[str, str]]:
    params: list[tuple[str, str]] = []
    if args.query:
        params.append(("q", args.query))
    params.append(("sort", args.sort))
    params.append(("page", str(page)))
    if session is not None:
        params.append(("session", str(session)))
    if args.freshness:
        params.append(("freshness", str(args.freshness)))
    if args.votes:
        params.append(("votes", str(args.votes)))
    if args.min_score is not None:
        params.append(("min_score", str(args.min_score)))
    if args.min_date:
        params.append(("min_date", args.min_date.strip()))
    if args.max_date:
        params.append(("max_date", args.max_date.strip()))
    domains = normalize_domains(args.domain)
    if domains:
        params.append(("domain", ",".join(domains)))
    excluded = normalize_domains(args.exclude_domain)
    if excluded:
        params.append(("exclude_domain", ",".join(excluded)))
    return params


def format_search_continuation(args: argparse.Namespace, next_offset: int) -> str:
    parts = [PROG, args.command]
    if args.query:
        parts.append(shlex.quote(args.query))
    default_sort = "score" if args.command == "browse" else "relevance"
    if args.sort != default_sort:
        parts.extend(["--sort", args.sort])
    if args.min_score is not None:
        parts.extend(["--min-score", str(args.min_score)])
    if args.min_date:
        parts.extend(["--min-date", shlex.quote(args.min_date.strip())])
    if args.max_date:
        parts.extend(["--max-date", shlex.quote(args.max_date.strip())])
    domains = normalize_domains(args.domain)
    if domains:
        parts.extend(["--domain", ",".join(domains)])
    excluded = normalize_domains(args.exclude_domain)
    if excluded:
        parts.extend(["--exclude-domain", ",".join(excluded)])
    if args.freshness:
        parts.extend(["--freshness", str(args.freshness)])
    if args.votes:
        parts.extend(["--votes", str(args.votes)])
    if args.limit != PAGE_SIZE:
        parts.extend(["--limit", str(args.limit)])
    parts.extend(["--offset", str(next_offset)])
    return " ".join(parts)


def run_search(args: argparse.Namespace) -> str:
    assert 1 <= args.limit <= MAX_RESULTS, f"--limit must be 1..{MAX_RESULTS}"
    assert 0 <= args.offset < MAX_RESULTS, f"--offset must be 0..{MAX_RESULTS - 1}"
    expected = expected_filters(args)
    if not args.query and not expected:
        sys.exit(
            "error: provide a search query or at least one filter "
            "(--min-score, --min-date, --max-date, --domain, --exclude-domain)"
        )

    # Page 1 always creates the server-side ranking snapshot; subsequent pages
    # reuse its `session` so items never shift or duplicate across pages.
    end_index = min(args.offset + args.limit, MAX_RESULTS)
    last_page_needed = (end_index - 1) // PAGE_SIZE + 1

    first_resp = http_get_json("/api/search", build_search_params(args, page=1, session=None))
    check_filter_echo(expected, first_resp)

    mode = first_resp.get("retrieval_mode", "unknown")
    session = first_resp["session"]
    collected: list[dict] = list(first_resp.get("results", []))
    api_has_more = bool(first_resp.get("has_more", False))

    for page in range(2, last_page_needed + 1):
        if not api_has_more:
            break
        resp = http_get_json("/api/search", build_search_params(args, page=page, session=session))
        collected.extend(resp.get("results", []))
        api_has_more = bool(resp.get("has_more", False))

    window = collected[args.offset : end_index]
    has_more = len(collected) > end_index or (api_has_more and end_index < MAX_RESULTS)

    head_attrs = [f'mode="{attr(mode)}"']
    if args.query:
        head_attrs.append(f'query="{attr(args.query)}"')
    head_attrs.append(f'sort="{attr(args.sort)}"')
    for key, val in expected.items():
        rendered = ",".join(val) if isinstance(val, list) else str(val)
        head_attrs.append(f'{key}="{attr(rendered)}"')
    head_attrs.append(f'shown="{len(window)}"')
    if args.offset:
        head_attrs.append(f'offset="{args.offset}"')

    lines = [f"<results {' '.join(head_attrs)}>"]
    for story in window:
        s_attrs = [
            f'id="{story["id"]}"',
            f'score="{story.get("score") or 0}"',
            f'comments="{story.get("descendants") or 0}"',
            f'date="{format_date(story.get("time"))}"',
        ]
        if story.get("by"):
            s_attrs.append(f'by="{attr(story["by"])}"')
        if story.get("domain"):
            s_attrs.append(f'domain="{attr(story["domain"])}"')
        if story.get("url"):
            s_attrs.append(f'url="{attr(story["url"])}"')
        title = escape_body_tags((story.get("title") or "").strip())
        lines.append(f"  <story {' '.join(s_attrs)}>")
        lines.append(f"    {title}")
        lines.append("  </story>")

    if has_more and window:
        next_cmd = format_search_continuation(args, args.offset + len(window))
        lines.append(f'  <more next="{attr(next_cmd)}"/>')
    lines.append("</results>")

    if mode == "keyword-only":
        print(
            "warning: semantic search unavailable on server; showing keyword-only results",
            file=sys.stderr,
        )
    story_word = "story" if len(window) == 1 else "stories"
    print(f"{len(window)} {story_word} shown ({mode})", file=sys.stderr)
    return "\n".join(lines)


# ----------------------------------------------------------------------- comments
def load_tree(story_id: int) -> dict:
    """Return the story tree, from a short-lived disk cache when possible."""
    path = CACHE_DIR / f"tree-{story_id}.json"
    if path.exists() and time.time() - path.stat().st_mtime < CACHE_TTL_S:
        return json.loads(path.read_text())
    body = http_get_bytes(f"/api/stories/{story_id}/tree")
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    tmp.write_bytes(body)
    tmp.replace(path)
    return json.loads(body)


@dataclass
class Node:
    id: int
    by: str | None
    text: str  # already converted to plain text
    gone: bool  # deleted or dead
    parent: int | None
    kids: list[Node] = field(default_factory=list)
    live_descendants: int = 0


def build_index(tree: dict) -> tuple[list[Node], dict[int, Node]]:
    """Convert API nodes, drop gone leaves, and count live descendants.

    Gone comments are kept only as structural placeholders when live replies
    hang beneath them; otherwise they would waste budget and offsets.
    """
    index: dict[int, Node] = {}

    def convert(raw: dict, parent: int | None) -> Node | None:
        item = raw["item"]
        node = Node(
            id=item["id"],
            by=item["by"],
            text=to_text(item["text"]),
            gone=bool(item["deleted"] or item["dead"] or not item["text"]),
            parent=parent,
        )
        node.kids = [k for k in (convert(c, node.id) for c in raw["children"]) if k]
        node.live_descendants = sum((not k.gone) + k.live_descendants for k in node.kids)
        if node.gone and not node.kids:
            return None
        index[node.id] = node
        return node

    roots = [r for r in (convert(raw, None) for raw in tree["roots"]) if r]
    return roots, index


def to_text(raw: str | None) -> str:
    """HN's comment HTML -> plain text that keeps links and code readable."""
    s = raw or ""
    s = re.sub(
        r"<pre><code>(.*?)</code></pre>",
        lambda m: "\n```\n" + m.group(1).rstrip() + "\n```\n",
        s,
        flags=re.S,
    )
    s = s.replace("<p>", "\n")
    s = re.sub(r'<a href="([^"]*)"[^>]*>.*?</a>', r"\1", s, flags=re.S)
    s = re.sub(r"</?i>", "*", s)
    s = re.sub(r"<[^>]+>", "", s)
    s = html.unescape(s).strip()
    return escape_body_tags(s)


@dataclass
class Renderer:
    story_id: int
    budget_chars: int | None
    depth: int
    replies: int
    carry: str = ""  # view flags the caller chose explicitly; appended to every `next`
    out: list[str] = field(default_factory=list)
    used_chars: int = 0
    shown: int = 0

    def emit(self, line: str) -> None:
        self.out.append(line)
        self.used_chars += len(line) + 1

    def over_budget(self, upcoming: int) -> bool:
        # Always show at least one comment so every call makes progress.
        return (
            self.budget_chars is not None
            and self.shown > 0
            and self.used_chars + upcoming > self.budget_chars
        )

    def more(
        self, indent: str, siblings: list[Node], under: int | None, offset: int, why: str
    ) -> None:
        hidden = sum(1 + n.live_descendants for n in siblings)
        cmd = f"{PROG} comments {self.story_id}"
        if under is not None:
            cmd += f" --under {under}"
        if offset:
            cmd += f" --offset {offset}"
        cmd += self.carry
        self.emit(
            f'{indent}<more reason="{why}" replies="{len(siblings)}" '
            f'comments="{hidden}" next="{cmd}"/>'
        )

    def comment(
        self,
        node: Node,
        indent: str,
        depth_left: int,
        *,
        cap: bool = True,
        kid_limit: int | None = None,
        kid_offset: int = 0,
        show_body: bool = True,
    ) -> None:
        """Render one comment and (budget/depth permitting) its replies.

        Collapsed replies are signalled by a `hidden="N"` attribute rather than a
        per-comment `<more>` line: expanding is always `--under <id>`, and the
        attribute costs ~4 tokens where a marker cost ~35.
        """
        body = node.text
        if cap and len(body) > BODY_CAP_CHARS + BODY_CAP_SLACK:
            body = (
                body[:BODY_CAP_CHARS].rstrip()
                + f" […{len(node.text) - BODY_CAP_CHARS} more chars:"
                f" {PROG} comments {self.story_id} --under {node.id} --top 0]"
            )
        attrs = f'id="{node.id}"'
        attrs += ' deleted="true"' if node.gone else f' by="{attr(node.by)}"'
        if node.live_descendants:
            attrs += f' replies="{node.live_descendants}"'
        collapsed = bool(node.kids) and depth_left <= 0
        if collapsed:
            attrs += f' hidden="{node.live_descendants}"'
        if not show_body:
            attrs += ' body="shown earlier"'
        self.emit(f"{indent}<comment {attrs}>")
        if show_body and not node.gone:
            for line in body.splitlines() or [""]:
                self.emit(f"{indent}  {line}" if line else "")
        self.shown += 1
        if node.kids and not collapsed:
            limit = self.replies if kid_limit is None else kid_limit
            self.children(
                node.kids, node.id, kid_offset, limit, depth_left - 1, indent + "  "
            )
        self.emit(f"{indent}</comment>")

    def children(
        self,
        nodes: list[Node],
        under: int | None,
        offset: int,
        limit: int,
        depth_left: int,
        indent: str,
    ) -> None:
        window = nodes[offset:]
        for i, node in enumerate(window):
            if i >= limit:
                self.more(indent, window[i:], under, offset + i, "limit")
                return
            if self.over_budget(min(len(node.text), BODY_CAP_CHARS) + 80):
                self.more(indent, window[i:], under, offset + i, "budget")
                return
            self.comment(node, indent, depth_left)


def path_to(node: Node, index: dict[int, Node]) -> list[int]:
    chain = []
    cursor: Node | None = node
    while cursor is not None:
        chain.append(cursor.id)
        cursor = index.get(cursor.parent) if cursor.parent else None
    return list(reversed(chain))


def flatten_live(nodes: list[Node]) -> list[Node]:
    """Collect live (non-deleted) comments in depth-first display order."""
    out: list[Node] = []

    def walk(items: list[Node]) -> None:
        for node in items:
            if not node.gone:
                out.append(node)
            walk(node.kids)

    walk(nodes)
    return out


def grep_nodes(nodes: list[Node], pattern: str) -> tuple[list[Node], str]:
    """Filter comments by case-insensitive regex using `rg` if installed, else `re`."""
    if not nodes:
        return [], "none"
    rg_bin = shutil.which("rg")
    if rg_bin:
        by_id = {n.id: n for n in nodes}
        payload = "\n".join(
            f"{n.id}\t{' '.join(n.text.splitlines())}" for n in nodes
        )
        proc = subprocess.run(
            [
                rg_bin,
                "--ignore-case",
                "--no-heading",
                "--no-line-number",
                "--color=never",
                "--regexp",
                pattern,
            ],
            input=payload,
            text=True,
            capture_output=True,
        )
        if proc.returncode == 2:
            sys.exit(f"error: invalid --grep pattern: {proc.stderr.strip()}")
        matched: list[Node] = []
        for line in proc.stdout.splitlines():
            cid_str, _, _ = line.partition("\t")
            if cid_str.isdigit():
                node = by_id.get(int(cid_str))
                if node is not None:
                    matched.append(node)
        return matched, "rg"

    try:
        rx = re.compile(pattern, re.IGNORECASE)
    except re.error as err:
        sys.exit(f"error: invalid --grep pattern: {err}")
    return [n for n in nodes if rx.search(n.text)], "re"


def run_comments(args: argparse.Namespace) -> str:
    tree = load_tree(args.story_id)
    story = tree["story"]
    assert story["type_"] == "story", f"{args.story_id} is a {story['type_']}, not a story"
    roots, index = build_index(tree)
    budget = None if args.budget == "none" else int(args.budget) * CHARS_PER_TOKEN
    r = Renderer(args.story_id, budget, args.depth, args.replies, carry=args.carry)

    total_live = sum((not n.gone) + n.live_descendants for n in roots)
    head = (
        f'<thread story="{story["id"]}" title="{attr(story["title"])}" by="{attr(story["by"])}"'
        f' score="{story["score"]}" date="{format_date(story["time"])}"'
        f' comments="{total_live}" top_level="{len(roots)}"'
    )
    if story.get("url"):
        head += f' url="{attr(story["url"])}"'
    if args.offset:
        head += f' offset="{args.offset}"'

    if args.grep is not None:
        if args.under is not None:
            focus = index.get(args.under)
            if focus is None:
                sys.exit(
                    f"error: comment {args.under} is not in story {args.story_id} "
                    "(or is deleted with no live replies)"
                )
            scope = flatten_live([focus])
            head += f' under="{focus.id}"'
        else:
            scope = flatten_live(roots)
        matches, engine = grep_nodes(scope, args.grep)
        head += f' grep="{attr(args.grep)}" matches="{len(matches)}"'
        r.emit(head + ">")
        window = matches[args.offset :]
        for i, node in enumerate(window):
            if i >= args.top:
                cmd = f"{PROG} comments {args.story_id}"
                if args.under is not None:
                    cmd += f" --under {args.under}"
                cmd += f" --offset {args.offset + i}{args.carry}"
                r.emit(f'<more reason="limit" matches="{len(window) - i}" next="{attr(cmd)}"/>')
                break
            if r.over_budget(min(len(node.text), BODY_CAP_CHARS) + 80):
                cmd = f"{PROG} comments {args.story_id}"
                if args.under is not None:
                    cmd += f" --under {args.under}"
                cmd += f" --offset {args.offset + i}{args.carry}"
                r.emit(f'<more reason="budget" matches="{len(window) - i}" next="{attr(cmd)}"/>')
                break
            trail = " > ".join(str(cid) for cid in path_to(node, index))
            body = node.text
            if len(body) > BODY_CAP_CHARS + BODY_CAP_SLACK:
                body = (
                    body[:BODY_CAP_CHARS].rstrip()
                    + f" […{len(node.text) - BODY_CAP_CHARS} more chars:"
                    f" {PROG} comments {args.story_id} --under {node.id} --top 0]"
                )
            attrs = f'id="{node.id}" by="{attr(node.by)}" path="{trail}"'
            if node.live_descendants:
                attrs += f' replies="{node.live_descendants}"'
            r.emit(f"<comment {attrs}>")
            for line in body.splitlines() or [""]:
                r.emit(f"  {line}" if line else "")
            r.emit("</comment>")
            r.shown += 1
        r.emit("</thread>")
        comment_word = "comment" if r.shown == 1 else "comments"
        print(
            f"~{r.used_chars // CHARS_PER_TOKEN} tokens, {r.shown}/{len(matches)} matching {comment_word} shown ({engine})",
            file=sys.stderr,
        )
        return "\n".join(r.out)

    if args.under is None:
        r.emit(head + ">")
        if args.offset == 0 and story.get("text"):
            r.emit("<story_text>")
            r.emit(to_text(story["text"]))
            r.emit("</story_text>")
        r.children(roots, None, args.offset, args.top, args.depth, "")
    else:
        focus = index.get(args.under)
        if focus is None:
            sys.exit(
                f"error: comment {args.under} is not in story {args.story_id} "
                "(or is deleted with no live replies)"
            )
        trail = " > ".join(str(i) for i in path_to(focus, index))
        r.emit(head + f' under="{focus.id}" path="{trail}">')
        # The focus comment plays the role the story plays in the story view:
        # its direct replies are the paged level (--top/--offset), and --depth
        # counts levels beneath those. Its own body is never truncated, so
        # `--under ID --top 0` is the "read this comment in full" command.
        r.comment(
            focus,
            "",
            args.depth + 1,
            cap=False,
            kid_limit=args.top,
            kid_offset=args.offset,
            show_body=args.offset == 0,
        )
    r.emit("</thread>")
    comment_word = "comment" if r.shown == 1 else "comments"
    print(f"~{r.used_chars // CHARS_PER_TOKEN} tokens, {r.shown} {comment_word} shown", file=sys.stderr)
    return "\n".join(r.out)


# ---------------------------------------------------------------------------- cli
def count_arg(value: str) -> int:
    return ALL if value == "all" else int(value)


def add_filter_flags(parser: argparse.ArgumentParser, *, default_sort: str) -> None:
    parser.add_argument(
        "--sort",
        choices=("relevance", "score", "date"),
        default=default_sort,
        help=f"Result ordering (default: {default_sort}).",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=PAGE_SIZE,
        help=f"Number of stories to return, 1-{MAX_RESULTS} (default: {PAGE_SIZE}).",
    )
    parser.add_argument(
        "--offset",
        type=int,
        default=0,
        help=f"Skip this many results, 0-{MAX_RESULTS - 1} (default: 0).",
    )
    parser.add_argument("--min-score", type=int, default=None, help="Minimum HN points (corpus floor is 25).")
    parser.add_argument("--min-date", default=None, help="Earliest date (YYYY-MM-DD).")
    parser.add_argument("--max-date", default=None, help="Latest date (YYYY-MM-DD).")
    parser.add_argument(
        "--domain",
        action="append",
        default=[],
        help="Include only these domains (repeatable or comma-separated).",
    )
    parser.add_argument(
        "--exclude-domain",
        action="append",
        default=[],
        help="Exclude these domains (repeatable or comma-separated).",
    )
    parser.add_argument("--freshness", type=int, default=0, help="Relevance freshness boost 0-100.")
    parser.add_argument("--votes", type=int, default=0, help="Relevance popularity boost 0-100.")


def main(argv: list[str]) -> None:
    parser = argparse.ArgumentParser(
        prog=PROG,
        description="Query Hacker News stories and comment trees as compact pseudo-XML.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    s = sub.add_parser("search", help="Hybrid semantic + title BM25 search over HN stories.")
    s.add_argument("query", nargs="?", default="", help="Natural-language or keyword query (optional if filters set).")
    add_filter_flags(s, default_sort="relevance")

    b = sub.add_parser("browse", help="Filter-only story browse ordered by score or date.")
    add_filter_flags(b, default_sort="score")

    c = sub.add_parser("comments", help="Browse a story's comment tree as pseudo-XML.")
    c.add_argument("story_id", type=int)
    c.add_argument("--under", type=int, default=None, help="Focus on one comment's replies.")
    c.add_argument("--grep", default=None, help="Filter comments by case-insensitive regex (uses rg if available).")
    c.add_argument("--offset", type=int, default=0, help="Skip this many items at the focus level (default: 0).")
    c.add_argument(
        "--top",
        type=count_arg,
        default=None,
        help="Items shown at the focus level (int|all; default: 8 story, 10 --under/--grep).",
    )
    c.add_argument(
        "--depth",
        type=count_arg,
        default=None,
        help="Reply levels below each (int|all; default: 1 story, 3 --under).",
    )
    c.add_argument(
        "--replies",
        type=count_arg,
        default=None,
        help="Replies per comment below the focus level (int|all; default: 3 story, 5 --under).",
    )
    c.add_argument(
        "--budget",
        default=DEFAULT_BUDGET,
        help=f"Approximate token budget (int|none; default: {DEFAULT_BUDGET}).",
    )
    c.add_argument(
        "--all",
        action="store_true",
        help="Shorthand for --top all --depth all --replies all (best with --under; budget still applies).",
    )

    args = parser.parse_args(argv)
    if args.command in ("search", "browse"):
        if args.command == "browse":
            args.query = ""
        else:
            args.query = args.query.strip()
        print(run_search(args))
        return

    # Continuations must keep the view the agent asked for, or `--all` would
    # silently revert to the skim defaults on the next page.
    args.carry = "".join(
        f" {flag} {'all' if value == ALL else value}"
        for flag, value in (("--top", args.top), ("--depth", args.depth), ("--replies", args.replies))
        # `--top 0` means "just read the focus"; its continuation should list replies.
        if value is not None and not args.all and not (flag == "--top" and value == 0)
    )
    if args.grep is not None:
        args.carry += f" --grep {shlex.quote(args.grep)}"
    args.carry += " --all" if args.all else ""
    args.carry += f" --budget {args.budget}" if args.budget != DEFAULT_BUDGET else ""
    if args.all:
        args.top = args.depth = args.replies = ALL
    # Story view: a broad skim. Focused view: the agent chose this branch, so go deeper.
    focused = args.under is not None or args.grep is not None
    args.top = args.top if args.top is not None else (10 if focused else 8)
    args.depth = args.depth if args.depth is not None else (3 if focused else 1)
    args.replies = args.replies if args.replies is not None else (5 if focused else 3)
    print(run_comments(args))


if __name__ == "__main__":
    main(sys.argv[1:])
