"""Shared database access layer used by both the API and agent tool wrappers.

This module intentionally centralizes SQL and row-shaping logic so we can expose
multiple interfaces (HTTP, function tool, skill-like CLI wrappers) without
duplicating query behavior.

Design notes:
- We keep a *persistent* SQLAlchemy `Engine` in process for connection pooling.
- Each query acquires its own short-lived DB connection with `engine.connect()`.
  This is the safe default because OpenAI Agents can execute multiple function
  tools concurrently in the same turn.
- We target the `items.search_tsv` generated column added in
  `crates/hn_core/migrations/2026-02-16-000005_add_items_search_tsvector/up.sql`.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import Literal

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

DEFAULT_SEARCH_LIMIT = 8
"""Default result count when wrappers do not specify an explicit limit."""

MAX_SEARCH_LIMIT = 100
"""Hard upper bound accepted by this repository for a single search call."""

DEFAULT_COMMENT_LIMIT = 5
"""Default comment count for top-level comment lookups."""


_STORY_SEARCH_SELECT = """
    SELECT
        i.id,
        i.title,
        i.url,
        i.score,
        i.by,
        i.time,
        i.day
    FROM items AS i
    WHERE i.type = 'story'
"""
"""Base SELECT used by story-search queries before optional filters."""

_STORY_SEARCH_TEXT_FILTER = (
    "      AND i.search_tsv @@ plainto_tsquery('simple', :query)"
)
"""Full-text predicate appended when a request includes a text query."""

_STORY_SEARCH_ORDER = """
    ORDER BY i.score DESC NULLS LAST, i.day DESC NULLS LAST, i.id DESC
    LIMIT :limit
"""

_TOP_STORIES_BY_DATE_SQL = text(
    """
    SELECT
        i.id,
        i.title,
        i.url,
        i.score,
        i.by,
        i.time,
        i.day
    FROM items AS i
    WHERE i.type = 'story'
      AND i.day = :target_date
    ORDER BY i.score DESC NULLS LAST, i.id DESC
    LIMIT :limit
    """
)

_ITEM_TYPE_SQL = text(
    """
    SELECT i.type
    FROM items AS i
    WHERE i.id = :item_id
    """
)

_TOP_LEVEL_COMMENT_COUNT_SQL = text(
    """
    SELECT COUNT(*) AS total
    FROM kids AS k
    JOIN items AS c ON c.id = k.kid
    WHERE k.item = :story_id
      AND c.type = 'comment'
      AND c.parent = :story_id
    """
)

_TOP_LEVEL_COMMENT_FETCH_SQL = text(
    """
    SELECT
        c.id,
        c.by AS author,
        c.text AS comment
    FROM kids AS k
    JOIN items AS c ON c.id = k.kid
    WHERE k.item = :story_id
      AND c.type = 'comment'
      AND c.parent = :story_id
    ORDER BY k.display_order ASC NULLS LAST, k.kid ASC
    LIMIT :limit
    OFFSET :skip
    """
)


@dataclass(frozen=True)
class StorySearchHit:
    """Typed result row for story search.

    Keeping this shape explicit makes the handoff boundary obvious for wrappers:
    they receive Python values, and each wrapper decides how to render them.
    """

    id: int
    title: str | None
    url: str | None
    score: int | None
    by: str | None
    time: int | None
    day: date | None


@dataclass(frozen=True)
class TopLevelCommentHit:
    """Typed row for one top-level comment under a story."""

    id: int
    author: str | None
    comment: str | None


def create_db_engine(database_url: str) -> Engine:
    """Create the shared SQLAlchemy engine for read queries.

    A single engine is designed to live for the process lifetime. It owns the
    connection pool and is thread-safe for concurrent reads.
    """

    return create_engine(
        database_url,
        future=True,
        connect_args={"client_encoding": "utf8"},
    )


class HNStorySearchRepository:
    """Read-only repository over the mirrored HN Postgres schema.

    This class intentionally carries both story-search and top-level-comment
    read paths so wrappers can share one dependency object in context.
    """

    def __init__(self, engine: Engine) -> None:
        self._engine = engine

    @classmethod
    def from_database_url(cls, database_url: str) -> HNStorySearchRepository:
        """Factory used by context builders to create a pooled repository."""

        return cls(engine=create_db_engine(database_url))

    def dispose(self) -> None:
        """Release pooled DB resources.

        Call this during process shutdown (or CLI teardown) so long-lived
        wrappers do not leak connections.
        """

        self._engine.dispose()

    def reset_session(self) -> None:
        """Clear conversation-owned retrieval state; the lexical backend has none."""

    def search_stories(
        self,
        query: str | None,
        *,
        limit: int = DEFAULT_SEARCH_LIMIT,
        min_score: int | None = None,
        min_date: date | None = None,
        max_date: date | None = None,
        include_domains: list[str] | None = None,
        exclude_domains: list[str] | None = None,
        skip: int = 0,
        sort: Literal["relevance", "score", "date"] = "relevance",
    ) -> list[StorySearchHit]:
        """Search stories by full-text query and/or ranking filters.

        Filters mirror the Search HN API query parameters to keep parity across
        interfaces.  All filters are optional and additive (AND):

        - ``min_score``: exclude stories below this score.
        - ``min_date`` / ``max_date``: inclusive calendar-date window.
        - ``include_domains``: if given, only stories whose normalized domain
          matches one of these values.
        - ``exclude_domains``: if given, exclude stories matching these domains.

        ``query`` is still the normal case, but callers may omit it when they
        want "top stories matching these domain/date constraints" rather than a
        keyword search.  We intentionally require at least one domain or date
        filter in that mode so accidental "give me the top stories overall"
        calls fail loudly instead of scanning a broad leaderboard by surprise.

        Domain values should already be lowercased with leading ``www.``
        stripped (the SQL does its own normalization as a safety net).
        """

        normalized_query = query.strip() if query is not None else None
        if normalized_query == "":
            normalized_query = None

        has_domain_filter = bool(include_domains or exclude_domains)
        has_date_filter = min_date is not None or max_date is not None
        assert normalized_query or has_domain_filter or has_date_filter, (
            "search_stories requires either a non-empty query, or at least one "
            "domain filter (include_domains/exclude_domains) or date filter "
            "(min_date/max_date)"
        )
        assert 1 <= limit <= MAX_SEARCH_LIMIT, (
            f"limit must be in [1, {MAX_SEARCH_LIMIT}], got {limit}"
        )

        clauses: list[str] = []
        assert skip >= 0
        assert sort in ("relevance", "score", "date")
        params: dict = {"limit": limit, "skip": skip}

        if normalized_query is not None:
            clauses.append(_STORY_SEARCH_TEXT_FILTER)
            params["query"] = normalized_query

        if min_score is not None:
            clauses.append("AND i.score >= :min_score")
            params["min_score"] = min_score
        if min_date is not None:
            clauses.append("AND i.day >= :min_date")
            params["min_date"] = min_date
        if max_date is not None:
            clauses.append("AND i.day <= :max_date")
            params["max_date"] = max_date
        if include_domains:
            clauses.append(
                "AND regexp_replace(lower(coalesce(i.domain, '')), '^www\\.', '') "
                "= ANY(CAST(:include_domains AS text[]))"
            )
            params["include_domains"] = include_domains
        if exclude_domains:
            clauses.append(
                "AND NOT (regexp_replace(lower(coalesce(i.domain, '')), '^www\\.', '') "
                "= ANY(CAST(:exclude_domains AS text[])))"
            )
            params["exclude_domains"] = exclude_domains

        order = {
            "score": "i.score DESC NULLS LAST, i.day DESC NULLS LAST, i.id DESC",
            "date": "i.day DESC NULLS LAST, i.score DESC NULLS LAST, i.id DESC",
            "relevance": "ts_rank_cd(i.search_tsv, plainto_tsquery('simple', :query)) DESC, i.id DESC"
            if normalized_query
            else "i.score DESC NULLS LAST, i.id DESC",
        }[sort]
        sql = (
            _STORY_SEARCH_SELECT
            + "\n".join(clauses)
            + f" ORDER BY {order} LIMIT :limit OFFSET :skip"
        )

        with self._engine.connect() as conn:
            rows = conn.execute(text(sql), params).all()

        return [
            StorySearchHit(
                id=int(row.id),
                title=row.title,
                url=row.url,
                score=row.score,
                by=row.by,
                time=row.time,
                day=row.day,
            )
            for row in rows
        ]

    def top_stories_for_date(
        self,
        target_date: date,
        *,
        limit: int = DEFAULT_SEARCH_LIMIT,
    ) -> list[StorySearchHit]:
        """Return the highest-scored stories posted on a single calendar date.

        No full-text query is needed — this simply ranks all stories for the
        given day by score descending.
        """

        assert 1 <= limit <= MAX_SEARCH_LIMIT, (
            f"limit must be in [1, {MAX_SEARCH_LIMIT}], got {limit}"
        )

        with self._engine.connect() as conn:
            rows = conn.execute(
                _TOP_STORIES_BY_DATE_SQL,
                {"target_date": target_date, "limit": limit},
            ).all()

        return [
            StorySearchHit(
                id=int(row.id),
                title=row.title,
                url=row.url,
                score=row.score,
                by=row.by,
                time=row.time,
                day=row.day,
            )
            for row in rows
        ]

    def fetch_top_level_comments(
        self,
        story_id: int,
        *,
        limit: int = DEFAULT_COMMENT_LIMIT,
        skip: int = 0,
    ) -> tuple[int, list[TopLevelCommentHit]]:
        """Fetch paged top-level comments for a known story ID.

        This mirrors the `hn_query` skill's comment behavior:
        - Validate the target row exists and is `type='story'`.
        - Count total top-level comments in `kids` whose current `items.parent`
          still names the requested story.
        - Fetch a page ordered by `kids.display_order` then `kid`.

        HN moderators can move or merge a discussion after ingestion. In that
        case, the mirror may retain a historical ``kids`` edge under the old
        story while the comment's authoritative ``items.parent`` points to the
        new story. Requiring both relationships prevents the same comment from
        being attributed—and cited—under two different stories.
        """

        assert story_id > 0, "story_id must be a positive integer"
        assert 1 <= limit <= MAX_SEARCH_LIMIT, (
            f"limit must be in [1, {MAX_SEARCH_LIMIT}], got {limit}"
        )
        assert skip >= 0, f"skip must be >= 0, got {skip}"

        with self._engine.connect() as conn:
            item_row = conn.execute(_ITEM_TYPE_SQL, {"item_id": story_id}).one_or_none()
            assert item_row is not None, f"story_id {story_id} does not exist in items"
            assert item_row.type == "story", (
                f"ID {story_id} exists but is not a story (type={item_row.type!r})"
            )

            total = int(
                conn.execute(
                    _TOP_LEVEL_COMMENT_COUNT_SQL,
                    {"story_id": story_id},
                ).scalar_one()
            )
            if total == 0 or skip >= total:
                return total, []

            rows = conn.execute(
                _TOP_LEVEL_COMMENT_FETCH_SQL,
                {"story_id": story_id, "limit": limit, "skip": skip},
            ).all()

        return total, [
            TopLevelCommentHit(
                id=int(row.id),
                author=row.author,
                comment=row.comment,
            )
            for row in rows
        ]
