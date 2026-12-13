"""
Dim loaders — config-driven Gold dim renderers
==============================================

E2 (master-data dims) helper. Two of the config-driven dims do NOT come
from a Bronze/Silver source — they are projections of the medallion config
(single source of truth, issue #425):

  * ``dim_competition``   <- ``configs/medallion/competitions.yaml``
  * ``dim_season``        <- union of ``seasons`` across in-scope
                            competitions in the same YAML (now carries
                            season_kind for single_year support, #913 Phase 2)

Both are stored as Jinja-style templates (``dags/sql/gold/dim_*.sql.j2``)
with a single ``{{ rows }}`` placeholder for the VALUES tuples. The renderer
substitutes the placeholder with one quoted SQL row per config entry, writes
the rendered SQL to a tempfile, and hands it off to the existing
``run_gold_transform`` CTAS engine — same CREATE-OR-REPLACE CTAS contract as
every other Gold task.

This module is intentionally thin: the renderers are pure functions, the
Airflow-callable shim ``run_inline_ctas`` only adds tempfile lifecycle +
delegation. No Trino client lives here.

Why a separate module (not a method on gold_tasks.py)?
  * gold_tasks.py reads from ``iceberg.silver.*`` only (universal contract).
  * dim_loaders renders config -> VALUES literals -> CTAS, a different shape.
  * Keeping rendering isolated also makes it trivially unit-testable without
    pulling in Trino / Airflow.
"""

from __future__ import annotations

import re
import tempfile
from datetime import date
from pathlib import Path
from typing import Callable, List, Optional

_ROWS_PLACEHOLDER_RE = re.compile(r'^[ \t]*\{\{ rows \}\}[ \t]*$', re.MULTILINE)


def _substitute_rows(template: str, body: str) -> str:
    """Substitute the ACTIVE ``{{ rows }}`` placeholder inside the VALUES
    block, leaving any references inside ``-- comments`` untouched.

    The .sql.j2 templates document the placeholder in their header comment
    (``-- The {{ rows }} placeholder is substituted ...``); a naive
    ``str.replace('{{ rows }}', ...)`` would inject the multi-line VALUES
    body INTO that comment line, breaking SQL because the second and later
    rows would no longer be inside ``--`` -> Trino parser error.

    The match is anchored to a line that is whitespace-only-then-placeholder
    (i.e. the standalone form used in the VALUES block), guaranteeing we only
    rewrite the real CTAS payload site.
    """
    return _ROWS_PLACEHOLDER_RE.sub(lambda _: '    ' + body, template, count=1)


# ---------------------------------------------------------------------------
# Renderers
# ---------------------------------------------------------------------------

def render_dim_competition_sql(template_path: str, out_path: str) -> str:
    """Render ``dim_competition.sql.j2`` to ``out_path`` (issue #425).

    Reads ``configs/medallion/competitions.yaml`` (the medallion source of
    truth) and emits one VALUES row per competition — stubs included, the
    dim is a dictionary — with the columns declared in the template's
    ``AS t(...)`` clause:
        league, competition_name, country, tier, competition_format, is_international

    PK ``league`` is the competition slug ('ENG-Premier League'), identical
    to the ``league`` value carried by every Bronze/Silver/Gold row, so
    fact-to-dim JOINs need no mapping table.

    competition_format / is_international added for #913 Phase 3 (INT-World Cup
    and future cups). Defaults: 'league_round_robin', false.

    The template's ``{{ rows }}`` literal is replaced with the joined tuples.
    Returns ``out_path`` for the convenience of pipeline glue code.
    """
    # Lazy import: keeps the module top import-light (no PyYAML pull for DAGs
    # that don't render config-driven dims).
    from utils.medallion_config import (
        _escape_sql_string,
        load_competitions,
        normalize_competition_format,
    )

    rows: List[str] = []
    for c in load_competitions()['competitions']:
        raw_fmt = c.get('competition_format')
        if raw_fmt is None:
            season_fmts = [
                s.get('format')
                for s in (c.get('seasons') or [])
                if isinstance(s, dict) and s.get('format')
            ]
            raw_fmt = season_fmts[0] if season_fmts else 'league_round_robin'
        fmt = normalize_competition_format(raw_fmt, for_gold=True)
        intl = 'true' if c.get('is_international') else 'false'
        rows.append(
            f"('{_escape_sql_string(c['id'])}', "
            f"'{_escape_sql_string(c['name'])}', "
            f"'{_escape_sql_string(c['country'])}', "
            f"{int(c['tier'])}, "
            f"'{_escape_sql_string(fmt)}', {intl})"
        )

    body = ',\n    '.join(rows)
    template = Path(template_path).read_text()
    rendered = _substitute_rows(template, body)
    Path(out_path).write_text(rendered)
    return out_path


def render_dim_season_sql(template_path: str, out_path: str) -> str:
    """Render ``dim_season.sql.j2`` to ``out_path`` (issue #425).

    Unions ``seasons`` across all in-scope competitions in
    ``configs/medallion/competitions.yaml``, dedupes by season slug
    (earliest start / latest end win, so two leagues sharing slug '2425'
    produce one covering row), and emits the columns declared in the
    template's ``AS t(...)`` clause:
        season, season_name, start_date, end_date, is_current, season_kind

    PK ``season`` is the 4-char slug ('2425' or '2026') — the same value
    carried by every Bronze/Silver/Gold row after #404.

    ``is_current``: the LATEST season already started (the one with max
    start_date among those with start_date <= today). Computed by date
    (not lexical slug max) so mixed split_year + single_year seasons
    behave correctly (#913 Phase 2).

    ``season_kind`` comes from competitions.yaml seasons[].season_format
    (default 'split_year').
    """
    from utils.medallion_config import load_competitions

    # slug -> {'start': date, 'end': date, 'kind': str}
    seasons: dict = {}
    for c in load_competitions()['competitions']:
        if not c.get('in_scope'):
            continue
        comp_id = c.get('id', '<unknown>')
        for s in c.get('seasons') or []:
            # YAML season id is an int (2425 or 2026) — format as 4-digit slug.
            slug = f"{int(s['id']):04d}"
            raw_start = s.get('start')
            raw_end = s.get('end')
            missing = [
                field
                for field, val in (('start', raw_start), ('end', raw_end))
                if val is None or isinstance(val, bool) or not str(val).strip()
            ]
            if missing:
                raise ValueError(
                    f"in_scope competition {comp_id!r} season {slug!r} is missing "
                    f"required {', '.join(repr(m) for m in missing)} date(s)"
                )
            try:
                start = date.fromisoformat(str(raw_start).strip())
                end = date.fromisoformat(str(raw_end).strip())
            except ValueError as exc:
                raise ValueError(
                    f"in_scope competition {comp_id!r} season {slug!r} has invalid "
                    f"ISO date ({raw_start!r}..{raw_end!r}): {exc}"
                ) from exc
            if start > end:
                raise ValueError(
                    f"in_scope competition {comp_id!r} season {slug!r} has "
                    f"start > end ({start} > {end})"
                )
            kind = s.get('season_format', 'split_year')
            if slug in seasons:
                seasons[slug]['start'] = min(seasons[slug]['start'], start)
                seasons[slug]['end'] = max(seasons[slug]['end'], end)
                # kind should be consistent for same slug; keep first seen
                if 'kind' not in seasons[slug]:
                    seasons[slug]['kind'] = kind
            else:
                seasons[slug] = {'start': start, 'end': end, 'kind': kind}

    today = date.today()
    started = [slug for slug, w in seasons.items() if w['start'] <= today]
    if started:
        current_slug = max(started, key=lambda sl: seasons[sl]['start'])
    else:
        current_slug = None

    rows: List[str] = []
    for slug in sorted(seasons):
        w = seasons[slug]
        kind = w.get('kind', 'split_year')
        if kind == 'single_year':
            name = slug
        else:
            name = f"20{slug[:2]}-{slug[2:]}"
        is_current = 'true' if slug == current_slug else 'false'
        rows.append(
            f"('{slug}', '{name}', "
            f"DATE '{w['start']}', DATE '{w['end']}', {is_current}, '{kind}')"
        )

    body = ',\n    '.join(rows)
    template = Path(template_path).read_text()
    rendered = _substitute_rows(template, body)
    Path(out_path).write_text(rendered)
    return out_path


def render_dim_venue_sql(template_path: str, out_path: str) -> str:
    """Render ``dim_venue.sql.j2`` to ``out_path`` (issue #145).

    Unlike the two renderers above (which build VALUES rows from leagues.yaml /
    a season window and use the ``{{ rows }}`` placeholder), dim_venue embeds
    the curated venue-alias dictionary. It reuses ``medallion_config`` — the
    same loader/VALUES/template machinery behind ``xref_referee.sql.j2`` — to
    fill the single ``{{ venue_aliases_values_sql }}`` placeholder.

    Returns ``out_path`` for the convenience of pipeline glue code.
    """
    # Lazy import: keeps the module top import-light (no PyYAML pull for DAGs
    # that don't render config-driven dims).
    from utils.medallion_config import (
        get_venue_alias_sql_values,
        render_sql_template,
    )

    rendered = render_sql_template(
        Path(template_path),
        # include_capacity=True: dim_venue sources capacity from FotMob first and
        # COALESCEs to this curated value as a FALLBACK (#750) — kept only for venues
        # FotMob's current-ground team-profile cannot supply (moved grounds, etc.).
        # dim_match still uses the default (no-capacity) 6-tuple form.
        venue_aliases_values_sql=get_venue_alias_sql_values(include_capacity=True),
    )
    Path(out_path).write_text(rendered)
    return out_path


def render_dim_team_sql(template_path: str, out_path: str) -> str:
    """Render ``dim_team.sql.j2`` to ``out_path`` (issue #425).

    Fills the single ``{{ team_meta_values_sql }}`` placeholder with
    ``(team_id, team_name, country, short_name, team_type)`` tuples from
    ``team_aliases.yaml`` (club + national teams, #913 Phase 3); the row
    spine still comes from ``silver.xref_team`` inside the template.
    """
    from utils.medallion_config import (
        get_team_meta_sql_values,
        render_sql_template,
    )

    rendered = render_sql_template(
        Path(template_path),
        team_meta_values_sql=get_team_meta_sql_values(),
    )
    Path(out_path).write_text(rendered)
    return out_path


def render_dim_player_sql(template_path: str, out_path: str) -> str:
    """Render ``dim_player.sql.j2`` to ``out_path`` (issues #435, #585).

    Fills two placeholders from ``country_codes.yaml``:
    - ``{{ country_map_values_sql }}`` — ``(fifa_code, country_name)`` tuples,
      the FBref FIFA-code -> full-name map used in the nationality COALESCE;
    - ``{{ nationality_alias_values_sql }}`` (#585) — ``(variant, canonical)``
      tuples that canonicalize inconsistent source spellings before that map.
    The row spine still comes from ``silver.xref_player`` inside the template.
    """
    from utils.medallion_config import (
        get_country_alias_sql_values,
        get_country_map_sql_values,
        render_sql_template,
    )

    rendered = render_sql_template(
        Path(template_path),
        country_map_values_sql=get_country_map_sql_values(),
        nationality_alias_values_sql=get_country_alias_sql_values(),
    )
    Path(out_path).write_text(rendered)
    return out_path


def render_dim_match_sql(template_path: str, out_path: str) -> str:
    """Render ``dim_match.sql.j2`` to ``out_path`` (issue #425).

    Fills ``{{ venue_aliases_values_sql }}`` with the SAME tuples as
    ``render_dim_venue_sql`` so the inline venue_id resolution in dim_match
    is byte-identical to dim_venue's PK (a JOIN on gold.dim_venue is not an
    option: the slim dim no longer carries raw alias spellings). It also fills
    ``{{ in_scope_competition_seasons_values_sql }}`` from the exact
    ``in_scope=true`` competition/season pairs. FBref Silver may contain every
    discovered men's competition, while the existing Gold star remains a
    backward-compatible configured subset.
    """
    from utils.medallion_config import (
        _escape_sql_string,
        get_venue_alias_sql_values,
        load_competitions,
        render_sql_template,
    )

    scope_rows = [
        "(" + ", ".join((
            f"'{_escape_sql_string(competition['id'])}'",
            f"'{int(season['id']):04d}'",
        )) + ")"
        for competition in load_competitions()['competitions']
        if competition.get('in_scope')
        for season in (competition.get('seasons') or [])
    ]
    if not scope_rows:
        raise ValueError("dim_match requires at least one in-scope season")

    rendered = render_sql_template(
        Path(template_path),
        venue_aliases_values_sql=get_venue_alias_sql_values(),
        in_scope_competition_seasons_values_sql=',\n        '.join(scope_rows),
    )
    Path(out_path).write_text(rendered)
    return out_path


# ---------------------------------------------------------------------------
# Airflow-callable shim
# ---------------------------------------------------------------------------

def run_inline_ctas(
    renderer: Callable[[str, str], str],
    template_sql: str,
    table_name: str,
    partition_cols: Optional[List[str]] = None,
    **_ctx,
) -> dict:
    """Render a Jinja-style template to a tempfile and CTAS it into Gold.

    Designed as a ``PythonOperator.python_callable``. Mirrors the shape of
    ``dag_transform_fbref_gold._run_transform`` so the Airflow UI shows the
    same kwargs / XCom layout for inline-rendered dims as for file-based dims.

    Args:
        renderer: One of ``render_dim_competition_sql`` /
            ``render_dim_season_sql`` (or any compatible
            ``(template_path, out_path) -> out_path`` callable).
        template_sql: Path to the ``.sql.j2`` template. Resolved relative to
            ``/opt/airflow`` if not absolute (matches container layout).
        table_name: Target table name in ``iceberg.gold.``.
        partition_cols: Optional list of partition columns. Master-data dims
            are tiny (≤20 rows) so this is normally ``None``.

    Returns:
        The dict from ``run_gold_transform`` (status, row_count, etc.).
    """
    # Lazy import: avoids loading scrapers/__init__.py at DAG-parse time.
    from utils.gold_tasks import run_gold_transform
    from utils.silver_tasks import fbref_control_run_id_from_context

    template_path = Path(template_sql)
    if not template_path.is_absolute():
        template_path = Path('/opt/airflow') / template_path

    # NamedTemporaryFile with delete=False: we hand the path to Trino via
    # the CTAS engine, then let the OS clean /tmp at its leisure. The file
    # is cheap (a few KB of VALUES literals).
    with tempfile.NamedTemporaryFile(
        mode='w', suffix=f'_{table_name}.sql', delete=False
    ) as f:
        out_path = f.name

    renderer(str(template_path), out_path)

    return run_gold_transform(
        sql_file=out_path,
        table_name=table_name,
        partition_columns=partition_cols,
        add_timestamp=True,
        fbref_control_run_id=fbref_control_run_id_from_context(_ctx),
    )
