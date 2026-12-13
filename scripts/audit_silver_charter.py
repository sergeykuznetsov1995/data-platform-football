"""Silver Charter compliance audit.

Checks every `dags/sql/silver/*.sql[.j2]` against the Silver Layer Charter
(docs/decisions/silver-charter.md) and classifies each table.

Two layers:
  Layer A (static, NO Trino) — sqlglot AST (with regex fallback) over the SQL files.
    R1  ROLLUP          ERROR  — GROUP BY + aggregate over a match/event source on a coarser table.
    R2  SILVER_ON_SILVER WARN  — reads iceberg.silver.<non-xref> (cross-table dependency).
    R3  XREF_PREDICATE  ERROR  — xref_* JOIN (direct or via CTE) missing (league AND season).
    R4  CROSS_SOURCE    WARN   — ≥2 distinct source prefixes referenced (xref excepted).
    R5  NAMING          WARN   — file name not {source}_{entity}_{grain}.
    R6  NO_DDL          ERROR  — file contains CREATE TABLE / INSERT.
    R7  CORE_SCHEMA     ERROR  — file of a core-schema source (charter §8) not declared in its schema.
    R8  EMPTY_PARITY    ERROR  — sibling {table}_empty.sql column list/order diverges from {table}.sql[.j2].
    R9  DEDUP_TIEBREAK  WARN   — ROW_NUMBER() ordered by a single timestamp without deterministic tie-breaker.
    R10 FLOAT_ID_CAST   WARN   — direct CAST(<double_col> AS VARCHAR) without intermediate BIGINT/INTEGER cast.
    S4  CORE_SQL        ERROR  — static SELECT projection of a §8 table diverges from its core_schema.yaml.
  Layer B (schema, Trino DESCRIBE; only with --schema) — runs inside the airflow container.
    S1 presence of _silver_created_at / league / season.
    S2 season is varchar (not bigint).
    S3 bare *_id naming drift (no _raw / _canonical suffix).
    S4 core-schema tables: columns/types match configs/medallion/<source>_silver/core_schema.yaml
       (charter §8 replaces S1 league/season with the schema's context columns and skips
       S3 — ids are source ids, there is no xref in this layer).

Optional Gold mode (--gold / audit_gold_xref_joins):
  Audits `dags/sql/gold/*.sql[.j2]` for unsafe `xref_*` fan-out joins (R3), DDL (R6),
  sibling `*_empty.sql` column drift (R8), and `_canonical` output column leaks (G1).

Verdicts come from findings + the SANCTIONED registry (kept in sync with charter §7):
    COMPLIANT  — no findings.
    REVIEW     — only WARN findings, not in registry.
    EXCEPTION  — rule-violating but sanctioned (feeds a live Gold block).
    VIOLATOR   — sanctioned for Gold migration (issue filed).
    INVESTIGATE— flagged for manual follow-up.

Usage:
    python scripts/audit_silver_charter.py                       # Layer A, all files
    python scripts/audit_silver_charter.py --table sofascore_team_match
    python scripts/audit_silver_charter.py --output /tmp/silver_audit.md
    python scripts/audit_silver_charter.py --schema              # + Layer B (needs Trino)
    python scripts/audit_silver_charter.py --check               # gate: exit 1 on unsanctioned ERROR
    python scripts/audit_silver_charter.py --gold --check        # also gate Gold xref & naming rules
"""
from __future__ import annotations

import argparse
import functools
import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
SILVER_SQL_DIR = REPO_ROOT / 'dags' / 'sql' / 'silver'
GOLD_SQL_DIR = REPO_ROOT / 'dags' / 'sql' / 'gold'
BRONZE_FIXTURE_PATH = REPO_ROOT / 'tests' / 'fixtures' / 'bronze_schemas.json'

# Charter §8: sources whose Silver core is declared table-by-table in a schema file.
# The §8 rules apply to exactly these sources; every other source keeps §4 as is.
CORE_SCHEMAS = {
    'fotmob': REPO_ROOT / 'configs' / 'medallion' / 'fotmob_silver' / 'core_schema.yaml',  # #2016
    'clubelo': REPO_ROOT / 'configs' / 'medallion' / 'clubelo_silver' / 'core_schema.yaml',  # #2041
    'transfermarkt_v2': REPO_ROOT / 'configs' / 'medallion' / 'transfermarkt_silver' / 'core_schema.yaml',
}

# Fallback files (`*_empty.sql`) materialize an *existing* Silver/Gold table with a
# typed 0-row spine when its upstream source is absent (e.g. SoFIFA Cloudflare
# freeze — issue #180). They are not standalone tables, so they are excluded
# from the per-table audit (else they show up as phantom "dead stub" tables —
# the false positive that prompted issue #369) and checked via R8 against their
# primary sibling instead.
FALLBACK_SUFFIX = '_empty'

XREF_TABLES = frozenset({
    'xref_player', 'xref_team', 'xref_match', 'xref_manager', 'xref_referee',
})

_TIMESTAMP_DEDUP_COLS = frozenset({
    '_ingested_at', '_bronze_ingested_at', '_observed_at', '_bronze_observed_at',
    'observed_at', 'fetched_at', 'discovered_at',
})


def _stem_of(path: Path) -> str:
    return path.name.replace('.sql.j2', '').replace('.sql', '')


def silver_sql_files() -> list[Path]:
    """Silver SELECT files to audit — fallback `*_empty.sql` excluded (#369)."""
    files = sorted(SILVER_SQL_DIR.glob('*.sql')) + sorted(SILVER_SQL_DIR.glob('*.sql.j2'))
    return [f for f in files if not _stem_of(f).endswith(FALLBACK_SUFFIX)]


def gold_sql_files(gold_dir: Path = GOLD_SQL_DIR) -> list[Path]:
    """Gold SELECT files to audit — fallback `*_empty.sql` excluded."""
    files = sorted(gold_dir.glob('*.sql')) + sorted(gold_dir.glob('*.sql.j2'))
    return [f for f in files if not _stem_of(f).endswith(FALLBACK_SUFFIX)]


# Source prefixes (order matters — longest unambiguous first is not needed, all distinct).
SOURCE_PREFIXES = (
    'fbref', 'fotmob', 'understat', 'whoscored', 'sofascore',
    'espn', 'matchhistory', 'transfermarkt', 'capology', 'sofifa', 'clubelo',
)

# Grain / entity-suffix tokens accepted by the naming standard (R5).
GRAIN_TOKENS = (
    'match', 'season', 'profile', 'events', 'history',
    # sanctioned legacy aliases (suffix drift noted in charter §3)
    'aggregate', 'odds', 'salaries', 'players', 'transfers', 'lineup',
    'enriched', 'unavailable', 'spadl', 'ratings', 'stats',
)

# Sanctioned registry — keep in sync with docs/decisions/silver-charter.md §7.
SANCTIONED: dict[str, tuple[str, str]] = {
    # #370 team-wave DONE: the 4 team-season rollups moved to gold.*_team_season
    # (built by dag_transform_fbref_gold) and their silver SQL was deleted, so
    # they no longer exist to scan. fbref_team_season_profile stays in Silver but
    # is now COMPLIANT (season-from-season conform, not a match→season rollup —
    # R1 detector refined to require a match/event source).
    'whoscored_player_season_aggregate': ('EXCEPTION', 'player season-rollup feeding Gold; migration #370 PR2'),
    # sofascore_team_match: resolved #367 — cross-entity minutes/assists rollup
    # moved out; now a clean single-source conform (PIVOT match_stats + schedule). COMPLIANT.
    # #382 DONE: the 2 cross-source E3/E4 facts (match_cards, match_substitutions)
    # were folded into gold.fct_card / gold.fct_substitution (assembly reads
    # bronze+xref directly) and their silver SQL was deleted — no longer scanned.
    # sofifa_player_profile_empty: resolved #369 — it is the empty fallback for
    # silver.sofifa_player_profile (issue #180), not a standalone table. Now
    # excluded from the scan (see FALLBACK_SUFFIX), so no registry entry needed.
}

_COMMENT_LINE = re.compile(r'--[^\n]*')
_COMMENT_BLOCK = re.compile(r'/\*.*?\*/', re.DOTALL)
_JINJA_COMMENT = re.compile(r'\{#.*?#\}', re.DOTALL)
_JINJA_IF_BLOCK = re.compile(
    r'\{%-?\s*if\b[^%]*?%\}(?P<body>(?:(?!\{%-?\s*(?:if|endif)\b).)*?)\{%-?\s*endif\s*-?%\}',
    re.DOTALL,
)
_JINJA_ELSE_TAIL = re.compile(r'\{%-?\s*(?:elif\b[^%]*?|else\s*-?)%\}.*', re.DOTALL)
_JINJA_TAG = re.compile(r'\{%.*?%\}', re.DOTALL)
_JINJA_EXPR = re.compile(r'\{\{\s*([^{}]+?)\s*\}\}')

_AGG = re.compile(r'\b(SUM|AVG|MIN|MAX|COUNT)\s*\(', re.IGNORECASE)
_GROUP_BY = re.compile(r'\bGROUP\s+BY\b', re.IGNORECASE)
_MATCH_GRAIN_NAME = re.compile(r'(?:_match|_events)(?:_|$)', re.IGNORECASE)
_MATCH_GRAIN_SRC = re.compile(
    r'iceberg\.(?:bronze|silver)\.[a-z0-9_]*(?:_match|_events)[a-z0-9_]*',
    re.IGNORECASE,
)
_DDL = re.compile(r'\b(CREATE\s+TABLE|CREATE\s+OR\s+REPLACE|INSERT\s+INTO)\b', re.IGNORECASE)
_SILVER_REF = re.compile(r'iceberg\.silver\.([a-z0-9_]+)', re.IGNORECASE)
_ANY_REF = re.compile(r'iceberg\.(?:bronze|silver)\.([a-z0-9_]+)', re.IGNORECASE)
_XREF_REF = re.compile(r'iceberg\.silver\.(xref_[a-z]+)\b', re.IGNORECASE)
_STRING_LIT = re.compile(r"'(?:''|[^'])*'")


def _try_sqlglot():
    try:
        import sqlglot
        from sqlglot import exp
        return sqlglot, exp
    except ImportError:
        return None, None


def _load_yaml(path: Path) -> dict:
    if not path.exists():
        return {}
    import yaml  # lazy: only core-schema sources need it
    return yaml.safe_load(path.read_text(encoding='utf-8')) or {}


def load_core_schemas() -> dict[str, dict]:
    """source → core schema (charter §8); a missing file loads as ``{}``."""
    return {src: _load_yaml(path) for src, path in CORE_SCHEMAS.items()}


@functools.lru_cache(maxsize=1)
def _bronze_double_columns() -> dict[str, frozenset[str]]:
    """table_short_name → frozenset of lower-case DOUBLE/FLOAT column names from bronze_schemas.json."""
    if not BRONZE_FIXTURE_PATH.exists():
        return {}
    try:
        tables = json.loads(BRONZE_FIXTURE_PATH.read_text(encoding='utf-8')).get('tables', {})
    except Exception:
        return {}
    out: dict[str, frozenset[str]] = {}
    for fq_name, spec in tables.items():
        short = fq_name.split('.', 1)[-1].lower()
        dcols = frozenset(
            col.lower()
            for col, dtype in (spec.get('columns') or {}).items()
            if str(dtype).lower() in ('double', 'real', 'float')
        )
        if dcols:
            out[short] = dcols
    return out


def source_of(name: str) -> str | None:
    for p in SOURCE_PREFIXES:
        if name.startswith(p):
            return p
    return None


def core_source_for_table(table: str) -> str | None:
    """Return the ``CORE_SCHEMAS`` key governing ``table``, or ``None`` if §4 applies.

    Transfermarkt native v2 (`transfermarkt_*_v2`) is governed by ``transfermarkt_v2``
    under Charter §8 while legacy v1 tables (`transfermarkt_{players,transfers,
    market_value_history,coaches}`) remain under standard §4 rules until cutover.
    """
    if table.startswith('transfermarkt_'):
        return 'transfermarkt_v2' if table.endswith('_v2') else None
    src = source_of(table)
    return src if src in CORE_SCHEMAS else None


def core_tables(cores: dict[str, dict], source: str | None) -> dict:
    return (cores.get(source) or {}).get('tables') or {}


def core_expected_columns(core: dict, table: str) -> dict[str, str]:
    """Column name → declared type (lower-case, as Trino DESCRIBE prints it)."""
    spec = core['tables'][table]
    cols = {c['name']: c['type'] for c in spec.get('columns', [])}
    cols.update({c['name']: c.get('type', 'VARCHAR') for c in spec.get('raw_json', [])})
    cols.update({c['name']: c['type'] for c in core.get('lineage_columns', [])})
    return {k: v.lower() for k, v in cols.items()}


def core_expected_column_order(core: dict, table: str) -> list[str]:
    """Ordered SQL SELECT column names declared for ``table``."""
    spec = core['tables'][table]
    return (
        [c['name'] for c in spec.get('columns', [])]
        + [c['name'] for c in spec.get('raw_json', [])]
        + [c['name'] for c in core.get('lineage_columns', [])]
    )


def strip_sql(text: str) -> str:
    """Remove SQL and Jinja comments so doc prose ('we PIVOT', 'GROUP BY ...') is not analysed."""
    text = _JINJA_COMMENT.sub(' ', text)
    text = _COMMENT_BLOCK.sub(' ', text)
    text = _COMMENT_LINE.sub(' ', text)
    return text


def sanitize_jinja_sql(raw: str) -> str:
    """Render Jinja `.sql.j2` placeholders and control blocks into valid Trino SQL for AST parsing."""
    s = strip_sql(raw)

    # Resolve innermost {% if ... %} ... {% elif/else ... %} ... {% endif %} blocks
    # by keeping the primary branch so conditional JOINs/predicates remain parseable.
    for _ in range(16):
        if not _JINJA_IF_BLOCK.search(s):
            break
        s = _JINJA_IF_BLOCK.sub(
            lambda m: ' ' + _JINJA_ELSE_TAIL.sub('', m.group('body')) + ' ',
            s,
        )
    s = _JINJA_TAG.sub(' ', s)

    # CTE header with explicit column list: `cte_name (c1, c2, ...) AS ( VALUES {{ ... }} )`
    s = re.sub(
        r'(\b[a-zA-Z_][a-zA-Z0-9_]*\s*)\(([^()]+)\)(\s*AS\s*\(\s*)VALUES\s*\{\{[^{}]+\}\}(\s*\))',
        lambda m: (
            f"{m.group(1)}({m.group(2)}){m.group(3)}VALUES ("
            + ', '.join('NULL' for _ in [c.strip() for c in m.group(2).split(',') if c.strip()])
            + f"){m.group(4)}"
        ),
        s,
        flags=re.IGNORECASE | re.DOTALL,
    )

    # Inline `(VALUES {{ ... }}) AS alias(c1, c2, ...)`
    s = re.sub(
        r'VALUES\s*\{\{[^{}]+\}\}(\s*\)\s*AS\s+[a-zA-Z_][a-zA-Z0-9_]*\s*)\(([^()]+)\)',
        lambda m: (
            'VALUES ('
            + ', '.join('NULL' for _ in [c.strip() for c in m.group(2).split(',') if c.strip()])
            + f'){m.group(1)}({m.group(2)})'
        ),
        s,
        flags=re.IGNORECASE | re.DOTALL,
    )

    # Gold metric macro lines `{{ m_goals }}` inside SELECT projections (each expands to `<expr> AS <col>,`)
    s = re.sub(
        r'^[ \t]*\{\{\s*m_([a-zA-Z0-9_]+)\s*\}\}[ \t]*$',
        lambda m: f'NULL AS {m.group(1)},',
        s,
        flags=re.MULTILINE,
    )

    # Identifier after dot: `iceberg.bronze.{{ table_var }}`
    s = re.sub(r'\.\s*\{\{\s*([^{}]+?)\s*\}\}', '.__jinja_ident__', s)

    # Standalone predicate after WHERE / AND / OR / ON / WHEN (not followed by comparison operator)
    s = re.sub(
        r'\b(WHERE|AND|OR|ON|WHEN)\s+\{\{\s*([^{}]+?)\s*\}\}(?!\s*(?:=|<>|!=|<=|>=|<|>|\bIN\b|\bIS\b|\bLIKE\b))',
        r'\1 TRUE',
        s,
        flags=re.IGNORECASE,
    )

    def _repl_expr(match: re.Match) -> str:
        expr_name = match.group(1).strip()
        lower = expr_name.lower()
        if lower.endswith('_scope') or lower in ('filter_sql', 'where_sql', 'predicate_sql'):
            return 'TRUE'
        if lower.endswith('_values_sql') or lower == 'rows':
            return '(NULL, NULL)'
        return "'__jinja__'"

    return _JINJA_EXPR.sub(_repl_expr, s)


def parse_trino_sql(raw: str):
    """Parse ``raw`` (SQL or `.sql.j2`) into a ``sqlglot`` AST using Trino dialect, or ``None``."""
    sqlglot, _ = _try_sqlglot()
    if sqlglot is None:
        return None
    sanitized = sanitize_jinja_sql(raw)
    try:
        return sqlglot.parse_one(sanitized, read='trino')
    except Exception:
        return None


def _resolve_select_columns_ast(node, ctes: dict[str, object], depth: int = 0) -> list[str]:
    _, exp = _try_sqlglot()
    if exp is None or node is None or depth > 12:
        return []
    if isinstance(node, exp.Subquery):
        return _resolve_select_columns_ast(node.this, ctes, depth + 1)
    if isinstance(node, exp.Union):
        return _resolve_select_columns_ast(node.left, ctes, depth + 1)
    if not isinstance(node, exp.Select):
        return []

    local_ctes = dict(ctes)
    with_clause = node.args.get('with_')
    if with_clause:
        for cte in with_clause.expressions:
            local_ctes[cte.alias_or_name.lower()] = cte.this

    # Map source alias/name -> underlying subquery or CTE expression for `SELECT *` / `alias.*`
    sources: dict[str, object] = {}
    from_clause = node.args.get('from_')
    rels = []
    if from_clause is not None and from_clause.this is not None:
        rels.append(from_clause.this)
    for j in node.args.get('joins') or []:
        if j.this is not None:
            rels.append(j.this)
    for rel in rels:
        if isinstance(rel, exp.Subquery):
            alias = (rel.alias or '').lower()
            sources[alias] = rel.this
            if len(rels) == 1:
                sources['*'] = rel.this
        elif isinstance(rel, exp.Table):
            tname = rel.name.lower()
            alias = (rel.alias or rel.name).lower()
            if tname in local_ctes:
                sources[alias] = local_ctes[tname]
                if len(rels) == 1:
                    sources['*'] = local_ctes[tname]

    cols: list[str] = []
    for sel in node.selects:
        if isinstance(sel, exp.Star):
            inner = sources.get('*')
            resolved = _resolve_select_columns_ast(inner, local_ctes, depth + 1) if inner is not None else []
            cols.extend(resolved or ['*'])
        elif isinstance(sel, exp.Column) and isinstance(sel.this, exp.Star):
            tbl = (sel.table or '*').lower()
            inner = sources.get(tbl)
            resolved = _resolve_select_columns_ast(inner, local_ctes, depth + 1) if inner is not None else []
            cols.extend(resolved or [sel.sql('trino')])
        else:
            cols.append(sel.alias_or_name)
    return cols


def _extract_select_columns_regex(raw: str) -> list[str]:
    """Fallback column-name extractor for top-level SELECT when sqlglot is unavailable."""
    sanitized = sanitize_jinja_sql(raw)
    # Find the last top-level SELECT outside parentheses.
    depth = 0
    in_str = False
    upper = sanitized.upper()
    last_select_end = -1
    i = 0
    n = len(sanitized)
    while i < n:
        ch = sanitized[i]
        if in_str:
            if ch == "'":
                if i + 1 < n and sanitized[i + 1] == "'":
                    i += 2
                    continue
                in_str = False
            i += 1
            continue
        if ch == "'":
            in_str = True
        elif ch == '(':
            depth += 1
        elif ch == ')':
            depth = max(0, depth - 1)
        elif depth == 0 and upper.startswith('SELECT', i):
            before_ok = (i == 0 or not (upper[i - 1].isalnum() or upper[i - 1] == '_'))
            after_idx = i + 6
            after_ok = (after_idx >= n or not (upper[after_idx].isalnum() or upper[after_idx] == '_'))
            if before_ok and after_ok:
                last_select_end = after_idx
        i += 1

    if last_select_end < 0:
        return []

    # Read until top-level FROM or WHERE.
    tail = sanitized[last_select_end:]
    tail_upper = tail.upper()
    depth = 0
    in_str = False
    end_pos = len(tail)
    parts: list[str] = []
    chunk_start = 0
    i = 0
    m = len(tail)
    while i < m:
        ch = tail[i]
        if in_str:
            if ch == "'":
                if i + 1 < m and tail[i + 1] == "'":
                    i += 2
                    continue
                in_str = False
            i += 1
            continue
        if ch == "'":
            in_str = True
        elif ch == '(':
            depth += 1
        elif ch == ')':
            depth = max(0, depth - 1)
        elif depth == 0:
            if ch == ',':
                parts.append(tail[chunk_start:i])
                chunk_start = i + 1
            else:
                for kw in ('FROM', 'WHERE'):
                    if tail_upper.startswith(kw, i):
                        b_ok = (i == 0 or not (tail_upper[i - 1].isalnum() or tail_upper[i - 1] == '_'))
                        a_idx = i + len(kw)
                        a_ok = (a_idx >= m or not (tail_upper[a_idx].isalnum() or tail_upper[a_idx] == '_'))
                        if b_ok and a_ok:
                            end_pos = i
                            break
                if end_pos == i:
                    break
        i += 1
    parts.append(tail[chunk_start:end_pos])

    cols: list[str] = []
    as_re = re.compile(r'\bAS\s+("([^"]+)"|[a-zA-Z_][a-zA-Z0-9_]*)\s*$', re.IGNORECASE)
    for raw_part in parts:
        token = raw_part.strip()
        if not token:
            continue
        m_as = as_re.search(token)
        if m_as:
            cols.append(m_as.group(2) or m_as.group(1))
        elif '.' in token and re.fullmatch(r'[a-zA-Z_][a-zA-Z0-9_]*\.[a-zA-Z_"0-9]+', token):
            cols.append(token.rsplit('.', 1)[-1].strip('"'))
        else:
            cols.append(token.strip('"'))
    if cols == ['*']:
        sub_m = re.search(r'\bFROM\s*\((.*)\)', tail[end_pos:], re.IGNORECASE | re.DOTALL)
        if sub_m:
            return _extract_select_columns_regex(sub_m.group(1))
    return cols


def extract_select_columns(raw: str) -> list[str]:
    """Return ordered output column names of a SQL / `.sql.j2` SELECT query."""
    tree = parse_trino_sql(raw)
    if tree is not None:
        top_ctes: dict[str, object] = {}
        with_clause = tree.args.get('with_')
        if with_clause:
            for cte in with_clause.expressions:
                top_ctes[cte.alias_or_name.lower()] = cte.this
        cols = _resolve_select_columns_ast(tree, top_ctes)
        if cols:
            return cols
    return _extract_select_columns_regex(raw)


def grain_of(stem: str) -> str:
    """Coarse grain from the table name: season > match > events > coarser."""
    if 'season' in stem:
        return 'season'
    if 'match' in stem or 'shots' in stem or 'lineup' in stem:
        return 'match'
    if 'event' in stem or 'spadl' in stem:
        return 'events'
    return 'coarser'


def _is_xref_base_table(table_node) -> str | None:
    """Return lower-case base xref table name (`xref_player`, ...) if ``table_node`` is a Silver xref table."""
    tname = table_node.name.lower()
    if tname not in XREF_TABLES:
        return None
    db = (table_node.db or '').lower()
    if db and db != 'silver':
        return None
    return tname


def _check_rollup_ast(tree) -> bool:
    """True if any SELECT aggregates (GROUP BY + SUM/AVG/MIN/MAX/COUNT) over a `*_match*`/`*_events*` relation."""
    _, exp = _try_sqlglot()
    if exp is None or tree is None:
        return False

    agg_types = tuple(
        cls for cls in (
            getattr(exp, 'Sum', None),
            getattr(exp, 'Avg', None),
            getattr(exp, 'Min', None),
            getattr(exp, 'Max', None),
            getattr(exp, 'Count', None),
        )
        if cls is not None
    )

    match_ctes: set[str] = set()
    for cte in tree.find_all(exp.CTE):
        cname = cte.alias_or_name.lower()
        for tbl in cte.this.find_all(exp.Table):
            tname = tbl.name.lower()
            db = (tbl.db or '').lower()
            if (db in ('bronze', 'silver') and _MATCH_GRAIN_NAME.search(tname)) or tname in match_ctes:
                match_ctes.add(cname)
                break

    for sel in tree.find_all(exp.Select):
        if sel.args.get('group') is None:
            continue
        has_agg = any(isinstance(node, agg_types) for node in sel.selects) or any(
            any(isinstance(sub, agg_types) for sub in proj.find_all(*agg_types))
            for proj in sel.selects
        )
        if not has_agg:
            continue
        # Check direct relations of this SELECT (not nested uncorrelated subqueries).
        direct_rels = []
        from_clause = sel.args.get('from_')
        if from_clause is not None and from_clause.this is not None:
            direct_rels.append(from_clause.this)
        for j in sel.args.get('joins') or []:
            if j.this is not None:
                direct_rels.append(j.this)
        for rel in direct_rels:
            for tbl in rel.find_all(exp.Table):
                tname = tbl.name.lower()
                db = (tbl.db or '').lower()
                if (db in ('bronze', 'silver') and _MATCH_GRAIN_NAME.search(tname)) or tname in match_ctes:
                    return True
    return False


def _collect_cte_xref_lineage(tree, *, allow_gold_dedup_collapse: bool) -> dict[str, dict]:
    """Track CTEs that wrap `iceberg.silver.xref_*` so joins onto CTEs are audited too.

    Returns ``cte_name_lower -> {'base': 'xref_team', 'league_cols': set, 'season_cols': set,
    'league_fixed': bool, 'season_fixed': bool}``.
    """
    _, exp = _try_sqlglot()
    info: dict[str, dict] = {}
    if exp is None or tree is None:
        return info

    for cte in tree.find_all(exp.CTE):
        cname = cte.alias_or_name.lower()
        cte_body = cte.this
        tables = list(cte_body.find_all(exp.Table))
        if not tables:
            continue

        base_xref: str | None = None
        parent_info: dict | None = None
        has_non_xref_fact = False
        for tbl in tables:
            xb = _is_xref_base_table(tbl)
            tlow = tbl.name.lower()
            if xb is not None:
                base_xref = base_xref or xb
            elif tlow in info:
                base_xref = base_xref or info[tlow]['base']
                parent_info = info[tlow]
            else:
                has_non_xref_fact = True

        # If this CTE already joined xref onto a Bronze/Silver fact table, that inner
        # JOIN is inspected directly when traversing Select/Join nodes.
        if base_xref is None or has_non_xref_fact:
            continue

        in_league_cols = set(parent_info['league_cols']) if parent_info else {'league'}
        in_season_cols = set(parent_info['season_cols']) if parent_info else {'season'}
        league_fixed = bool(parent_info['league_fixed']) if parent_info else False
        season_fixed = bool(parent_info['season_fixed']) if parent_info else False

        out_league_cols: set[str] = set()
        out_season_cols: set[str] = set()

        if isinstance(cte_body, exp.Select):
            # Check if CTE itself pins league/season in WHERE (e.g. `WHERE league = 'ENG'`).
            where_expr = cte_body.args.get('where')
            if where_expr is not None:
                where_cols = {c.name.lower() for c in where_expr.find_all(exp.Column)}
                if where_cols & in_league_cols:
                    league_fixed = True
                if where_cols & in_season_cols:
                    season_fixed = True

            for sel in cte_body.selects:
                if isinstance(sel, exp.Star) or (isinstance(sel, exp.Column) and isinstance(sel.this, exp.Star)):
                    out_league_cols |= in_league_cols
                    out_season_cols |= in_season_cols
                else:
                    used = {c.name.lower() for c in sel.find_all(exp.Column)}
                    out_name = sel.alias_or_name.lower()
                    if used & in_league_cols or 'league' in out_name:
                        out_league_cols.add(out_name)
                    if used & in_season_cols or 'season' in out_name:
                        out_season_cols.add(out_name)

            # Gold-only: explicit dedup CTE (`GROUP BY`, `SELECT DISTINCT`, or
            # `ROW_NUMBER() OVER (PARTITION BY ...) ... WHERE rn = 1`) collapses
            # season/league out of the CTE grain to 1 row per key so downstream joins
            # cannot fan out along the collapsed dimension. In Silver, Charter §5
            # prohibits dropping (league, season) except in §8 global_xref_consumers.
            if allow_gold_dedup_collapse:
                if cte_body.args.get('group') is not None:
                    group_cols = {
                        c.name.lower()
                        for g in cte_body.args['group'].expressions
                        for c in g.find_all(exp.Column)
                    }
                    if not (group_cols & in_league_cols) and not out_league_cols:
                        league_fixed = True
                    if not (group_cols & in_season_cols) and not out_season_cols:
                        season_fixed = True
                elif cte_body.args.get('distinct') is not None:
                    if not out_league_cols:
                        league_fixed = True
                    if not out_season_cols:
                        season_fixed = True
                else:
                    for win in cte_body.find_all(exp.Window):
                        func = win.this
                        is_rn = isinstance(func, exp.RowNumber) or (
                            isinstance(func, exp.Anonymous) and func.name.upper() == 'ROW_NUMBER'
                        )
                        if not is_rn:
                            continue
                        part_cols = {
                            c.name.lower()
                            for p in (win.args.get('partition_by') or [])
                            for c in p.find_all(exp.Column)
                        }
                        if not (part_cols & in_league_cols) and not out_league_cols:
                            league_fixed = True
                        if not (part_cols & in_season_cols) and not out_season_cols:
                            season_fixed = True
        else:
            out_league_cols = set(in_league_cols)
            out_season_cols = set(in_season_cols)

        info[cname] = {
            'base': base_xref,
            'league_cols': out_league_cols,
            'season_cols': out_season_cols,
            'league_fixed': league_fixed,
            'season_fixed': season_fixed,
        }
    return info


def _resolve_xref_relation(rel, xref_ctes: dict[str, dict]) -> dict | None:
    """If ``rel`` (FROM/JOIN target) is a base `xref_*` table, `xref` CTE, or `xref` subquery, describe it."""
    _, exp = _try_sqlglot()
    if exp is None or rel is None:
        return None
    if isinstance(rel, exp.Table):
        xb = _is_xref_base_table(rel)
        alias = (rel.alias or rel.name).lower()
        tlow = rel.name.lower()
        if xb is not None:
            return {
                'base': xb,
                'alias': alias,
                'target_label': xb,
                'league_cols': {'league'},
                'season_cols': {'season'},
                'league_fixed': False,
                'season_fixed': False,
            }
        if tlow in xref_ctes:
            cinfo = xref_ctes[tlow]
            return {
                'base': cinfo['base'],
                'alias': alias,
                'target_label': f"{cinfo['base']} (via CTE {tlow})",
                'league_cols': set(cinfo['league_cols']),
                'season_cols': set(cinfo['season_cols']),
                'league_fixed': cinfo['league_fixed'],
                'season_fixed': cinfo['season_fixed'],
            }
    elif isinstance(rel, exp.Subquery):
        alias = (rel.alias or '').lower()
        tables = list(rel.this.find_all(exp.Table))
        base_xref = None
        for t in tables:
            xb = _is_xref_base_table(t)
            if xb:
                base_xref = xb
            elif t.name.lower() in xref_ctes:
                base_xref = xref_ctes[t.name.lower()]['base']
            else:
                return None
        if base_xref:
            lcols, scols = set(), set()
            if isinstance(rel.this, exp.Select):
                for sel in rel.this.selects:
                    if isinstance(sel, exp.Star):
                        lcols.add('league')
                        scols.add('season')
                    else:
                        used = {c.name.lower() for c in sel.find_all(exp.Column)}
                        out = sel.alias_or_name.lower()
                        if 'league' in used or 'league' in out:
                            lcols.add(out)
                        if 'season' in used or 'season' in out:
                            scols.add(out)
            return {
                'base': base_xref,
                'alias': alias,
                'target_label': f'{base_xref} (subquery)',
                'league_cols': lcols,
                'season_cols': scols,
                'league_fixed': False,
                'season_fixed': False,
            }
    return None


def _check_xref_joins_ast(tree, *, layer: str = 'silver') -> list[dict]:
    """AST-based R3 check across ALL direct and CTE-wrapped `xref_*` joins in ``tree``."""
    _, exp = _try_sqlglot()
    if exp is None or tree is None:
        return []

    is_gold = (layer == 'gold')
    xref_ctes = _collect_cte_xref_lineage(tree, allow_gold_dedup_collapse=is_gold)
    findings: list[dict] = []

    for sel in tree.find_all(exp.Select):
        joins = list(sel.args.get('joins') or [])
        from_clause = sel.args.get('from_')
        if not joins:
            continue

        where_expr = sel.args.get('where')
        all_join_ons = [j.args.get('on') for j in joins if j.args.get('on') is not None]
        all_join_usings = [
            {u.name.lower() for u in (j.args.get('using') or [])}
            for j in joins
        ]

        # Inspect every JOIN target, AND also inspect FROM if an xref table/CTE sits in
        # FROM while a non-xref fact table is JOINed onto it.
        candidates: list[tuple[dict, list, set[str]]] = []
        for idx, j in enumerate(joins):
            xr = _resolve_xref_relation(j.this, xref_ctes)
            if xr is not None:
                preds = [p for p in (j.args.get('on'), where_expr) if p is not None]
                candidates.append((xr, preds, all_join_usings[idx]))

        if from_clause is not None and from_clause.this is not None:
            from_xr = _resolve_xref_relation(from_clause.this, xref_ctes)
            if from_xr is not None:
                # Only treat FROM xref as a join when joined against at least one non-xref relation.
                has_non_xref_partner = any(
                    _resolve_xref_relation(j.this, xref_ctes) is None for j in joins
                )
                if has_non_xref_partner:
                    union_usings = set().union(*all_join_usings) if all_join_usings else set()
                    preds = all_join_ons + ([where_expr] if where_expr is not None else [])
                    candidates.append((from_xr, preds, union_usings))

        for xr, preds, using_cols in candidates:
            alias = xr['alias']
            constrained_cols = set(using_cols)
            pred_sql_lower = ' '.join(p.sql('trino').lower() for p in preds)
            for pred in preds:
                for col in pred.find_all(exp.Column):
                    tbl = (col.table or '').lower()
                    if not tbl or tbl == alias:
                        constrained_cols.add(col.name.lower())

            has_league = xr['league_fixed'] or bool(constrained_cols & xr['league_cols'])
            has_season = xr['season_fixed'] or bool(constrained_cols & xr['season_cols'])

            # Documented Gold-only structural exceptions:
            # 1) ClubElo rows in xref_team have season IS NULL (`source = 'clubelo'`).
            # 2) ESPN rows in xref_match are unique on (source_id, league) (`#809/#867`).
            if is_gold and has_league and not has_season:
                if xr['base'] == 'xref_team' and "'clubelo'" in pred_sql_lower:
                    has_season = True
                elif xr['base'] == 'xref_match' and "'espn'" in pred_sql_lower:
                    has_season = True

            if not (has_league and has_season):
                missing = [
                    dim for dim, ok in (('league', has_league), ('season', has_season)) if not ok
                ]
                findings.append({
                    'rule': 'R3',
                    'sev': 'ERROR',
                    'detail': (
                        f"{xr['target_label']} join missing ({' AND '.join(missing)}) predicate"
                    ),
                })

    return findings


def _check_xref_joins_regex(raw_sql: str, *, layer: str = 'silver') -> list[dict]:
    """Regex fallback for R3 when sqlglot is unavailable (checks CTEs and all joins, no early break)."""
    sql = sanitize_jinja_sql(raw_sql)
    findings: list[dict] = []

    # Map CTEs reading iceberg.silver.xref_* -> (base_xref, has_league_projected, has_season_projected)
    cte_map: dict[str, tuple[str, bool, bool]] = {}
    cte_re = re.compile(
        r'\b([a-zA-Z_][a-zA-Z0-9_]*)\s+AS\s*\((SELECT\b.*?)\)\s*(?:,|\bSELECT\b)',
        re.IGNORECASE | re.DOTALL,
    )
    for cm in cte_re.finditer(sql):
        cname = cm.group(1).lower()
        cbody = cm.group(2)
        xm = _XREF_REF.search(cbody)
        if not xm:
            continue
        # Skip CTEs that already perform a JOIN inside the CTE body (checked separately below).
        if re.search(r'\bJOIN\b', cbody, re.IGNORECASE):
            continue
        select_head = re.split(r'\bFROM\b', cbody, maxsplit=1, flags=re.IGNORECASE)[0].lower()
        is_star = '*' in select_head
        has_l = is_star or ('league' in select_head)
        has_s = is_star or ('season' in select_head)
        if layer == 'gold' and re.search(r'\bGROUP\s+BY\b', cbody, re.IGNORECASE):
            gb_tail = re.split(r'\bGROUP\s+BY\b', cbody, maxsplit=1, flags=re.IGNORECASE)[1].lower()
            if 'league' not in gb_tail and not has_l:
                has_l = True
            if 'season' not in gb_tail and not has_s:
                has_s = True
        cte_map[cname] = (xm.group(1).lower(), has_l, has_s)

    join_re = re.compile(
        r'\bJOIN\s+(?:iceberg\.silver\.(xref_[a-z]+)|([a-zA-Z_][a-zA-Z0-9_]*))'
        r'(?:\s+(?:AS\s+)?([a-zA-Z_][a-zA-Z0-9_]*))?\s+ON\s+(.*?)'
        r'(?=\b(?:LEFT|RIGHT|INNER|FULL|CROSS)?\s*JOIN\b|\bWHERE\b|\bGROUP\s+BY\b|\bORDER\s+BY\b|\bUNION\b|\bLIMIT\b|$)',
        re.IGNORECASE | re.DOTALL,
    )
    sql_keywords = {'on', 'where', 'left', 'right', 'inner', 'full', 'cross', 'join', 'group', 'order'}
    for jm in join_re.finditer(sql):
        direct_xref = jm.group(1)
        cte_ref = (jm.group(2) or '').lower()
        alias_tok = (jm.group(3) or '').lower()
        if alias_tok in sql_keywords:
            alias_tok = ''
        on_clause = jm.group(4).lower()

        if direct_xref:
            base = direct_xref.lower()
            label = base
            proj_l, proj_s = True, True
        elif cte_ref in cte_map:
            base, proj_l, proj_s = cte_map[cte_ref]
            label = f'{base} (via CTE {cte_ref})'
        else:
            continue

        has_l = proj_l and ('league' in on_clause)
        has_s = proj_s and ('season' in on_clause)
        if layer == 'gold' and cte_ref in cte_map:
            # If Gold dedup CTE collapsed season/league, proj_s/proj_l was marked True above only when collapsed;
            # check whether the CTE actually omitted season/league from SELECT.
            pass
        if layer == 'gold' and has_l and not has_s:
            if base == 'xref_team' and "'clubelo'" in on_clause:
                has_s = True
            elif base == 'xref_match' and "'espn'" in on_clause:
                has_s = True
        if not (has_l and has_s):
            missing = [d for d, ok in (('league', has_l), ('season', has_s)) if not ok]
            findings.append({
                'rule': 'R3',
                'sev': 'ERROR',
                'detail': f"{label} join missing ({' AND '.join(missing)}) predicate",
            })
    return findings


def _check_dedup_tiebreaker(raw_sql: str, tree) -> list[dict]:
    """R9 (WARN): ROW_NUMBER() OVER (... ORDER BY <single_timestamp_col>) with no tie-breaker."""
    _, exp = _try_sqlglot()
    if exp is not None and tree is not None:
        for win in tree.find_all(exp.Window):
            func = win.this
            is_rn = isinstance(func, exp.RowNumber) or (
                isinstance(func, exp.Anonymous) and func.name.upper() == 'ROW_NUMBER'
            )
            if not is_rn:
                continue
            order = win.args.get('order')
            if not order or len(order.expressions) != 1:
                continue
            only_expr = order.expressions[0].this
            cols = [c.name.lower() for c in only_expr.find_all(exp.Column)]
            if cols and all(c in _TIMESTAMP_DEDUP_COLS for c in cols):
                return [{
                    'rule': 'R9',
                    'sev': 'WARN',
                    'detail': (
                        f'ROW_NUMBER() ordered only by {cols[0]} without deterministic tie-breaker'
                    ),
                }]
        return []

    # Regex fallback
    sanitized = sanitize_jinja_sql(raw_sql)
    rn_re = re.compile(
        r'ROW_NUMBER\s*\(\s*\)\s*OVER\s*\([^()]*?\bORDER\s+BY\s+([^()]+)\)',
        re.IGNORECASE | re.DOTALL,
    )
    for m in rn_re.finditer(sanitized):
        order_body = m.group(1).strip()
        if ',' in order_body:
            continue
        col_tok = re.split(r'\s+', order_body)[0].rsplit('.', 1)[-1].strip('"').lower()
        if col_tok in _TIMESTAMP_DEDUP_COLS:
            return [{
                'rule': 'R9',
                'sev': 'WARN',
                'detail': f'ROW_NUMBER() ordered only by {col_tok} without deterministic tie-breaker',
            }]
    return []


def _check_float_id_cast(raw_sql: str, tree) -> list[dict]:
    """R10 (WARN): direct `CAST(<double_expr_or_col> AS VARCHAR)` hazard (produces `'123.0'`)."""
    _, exp = _try_sqlglot()
    double_map = _bronze_double_columns()

    if exp is not None and tree is not None:
        known_doubles: set[str] = set()
        for tbl in tree.find_all(exp.Table):
            known_doubles |= double_map.get(tbl.name.lower(), frozenset())

        for cast_node in tree.find_all(exp.Cast, exp.TryCast):
            target_type = cast_node.to.sql('trino').upper()
            if not target_type.startswith('VARCHAR'):
                continue
            inner = cast_node.this
            while isinstance(inner, exp.Paren):
                inner = inner.this
            if isinstance(inner, (exp.Cast, exp.TryCast)):
                inner_type = inner.to.sql('trino').upper()
                if inner_type in ('DOUBLE', 'REAL', 'FLOAT'):
                    return [{
                        'rule': 'R10',
                        'sev': 'WARN',
                        'detail': f"float-to-varchar cast hazard ({cast_node.sql('trino')}); cast via BIGINT first",
                    }]
            elif isinstance(inner, exp.Literal) and not inner.is_string and '.' in str(inner.this):
                return [{
                    'rule': 'R10',
                    'sev': 'WARN',
                    'detail': f"float-to-varchar cast hazard ({cast_node.sql('trino')}); cast via BIGINT first",
                }]
            elif isinstance(inner, exp.Column):
                cname = inner.name.lower()
                if cname in known_doubles or 'double' in cname or 'float' in cname:
                    return [{
                        'rule': 'R10',
                        'sev': 'WARN',
                        'detail': (
                            f'direct CAST({inner.name} AS VARCHAR) on DOUBLE column; '
                            'use CAST(CAST(x AS BIGINT) AS VARCHAR)'
                        ),
                    }]
        return []

    # Regex fallback
    sanitized = sanitize_jinja_sql(raw_sql)
    known_doubles = set()
    for ref in _ANY_REF.findall(sanitized):
        known_doubles |= double_map.get(ref.lower(), frozenset())
    if re.search(
        r'\b(?:TRY_)?CAST\s*\(\s*(?:TRY_)?CAST\s*\([^()]+\bAS\s+(?:DOUBLE|REAL|FLOAT)\s*\)\s*AS\s+VARCHAR',
        sanitized,
        re.IGNORECASE,
    ):
        return [{
            'rule': 'R10',
            'sev': 'WARN',
            'detail': 'float-to-varchar cast hazard; cast via BIGINT first',
        }]
    for cm in re.finditer(
        r'\b(?:TRY_)?CAST\s*\(\s*(?:[a-zA-Z_][a-zA-Z0-9_]*\.)?([a-zA-Z_][a-zA-Z0-9_]*)\s+AS\s+VARCHAR',
        sanitized,
        re.IGNORECASE,
    ):
        cname = cm.group(1).lower()
        if cname in known_doubles or 'double' in cname or 'float' in cname:
            return [{
                'rule': 'R10',
                'sev': 'WARN',
                'detail': f'direct CAST({cm.group(1)} AS VARCHAR) on DOUBLE column; cast via BIGINT first',
            }]
    return []


def _check_empty_fallback_parity(table: str, path: Path, raw_sql: str) -> list[dict]:
    """R8 (ERROR): if `{table}_empty.sql` exists next to ``path``, its output columns must match."""
    if table.endswith(FALLBACK_SUFFIX):
        return []
    sibling = path.parent / f'{table}{FALLBACK_SUFFIX}.sql'
    if not sibling.exists():
        return []
    primary_cols = extract_select_columns(raw_sql)
    empty_cols = extract_select_columns(sibling.read_text(encoding='utf-8'))
    if primary_cols != empty_cols:
        return [{
            'rule': 'R8',
            'sev': 'ERROR',
            'detail': (
                f'{sibling.name} projection diverges from {path.name} '
                f'(primary={len(primary_cols)} cols, empty={len(empty_cols)} cols; '
                f'expected {primary_cols}, got {empty_cols})'
            ),
        }]
    return []


def audit_sql(table: str, path: Path, cores: dict[str, dict] | None = None) -> list[dict]:
    """Layer A static findings for one Silver SQL file."""
    raw = path.read_text(encoding='utf-8')
    sql = strip_sql(raw)
    sql_no_strings = _STRING_LIT.sub("''", sql)
    tree = parse_trino_sql(raw)
    findings: list[dict] = []
    is_xref = table.startswith('xref_')

    cores = load_core_schemas() if cores is None else cores
    core_src = core_source_for_table(table)
    core_cfg = (cores.get(core_src) or {}) if core_src else {}
    is_core = bool(core_src and table in core_tables(cores, core_src))
    global_xref_consumers = set(core_cfg.get('global_xref_consumers') or ())
    entity_resolution_bridges = set(core_cfg.get('entity_resolution_bridges') or ())

    # R6 NO_DDL — pure SELECT expected.
    _, exp = _try_sqlglot()
    has_ddl = False
    if exp is not None and tree is not None:
        ddl_types = tuple(
            cls for cls in (
                getattr(exp, 'Create', None),
                getattr(exp, 'Insert', None),
                getattr(exp, 'Drop', None),
                getattr(exp, 'Delete', None),
                getattr(exp, 'Update', None),
                getattr(exp, 'Merge', None),
            )
            if cls is not None
        )
        has_ddl = isinstance(tree, ddl_types)
    if has_ddl or _DDL.search(sql_no_strings):
        findings.append({'rule': 'R6', 'sev': 'ERROR', 'detail': 'file contains DDL (CREATE/INSERT)'})

    # R1 ROLLUP — GROUP BY + aggregate over a finer-grain (match / event) source on
    # ANY coarser-grain table (season, profile, aggregate, career, history, ...).
    if not is_xref and table not in entity_resolution_bridges and grain_of(table) not in ('match', 'events'):
        is_rollup = (
            _check_rollup_ast(tree)
            if tree is not None
            else bool(_GROUP_BY.search(sql_no_strings) and _AGG.search(sql_no_strings) and _MATCH_GRAIN_SRC.search(sql_no_strings))
        )
        if is_rollup:
            findings.append({
                'rule': 'R1',
                'sev': 'ERROR',
                'detail': (
                    'grain rollup (GROUP BY + aggregate over a match/event source) '
                    '— fact aggregation'
                ),
            })

    # R2 SILVER_ON_SILVER — reads another silver table (non-xref, non-self).
    silver_refs = sorted({m for m in _SILVER_REF.findall(sql_no_strings)
                          if not m.startswith('xref_') and m != table})
    if silver_refs:
        findings.append({'rule': 'R2', 'sev': 'WARN',
                         'detail': f'reads silver.{{{", ".join(silver_refs)}}}'})

    # R3 XREF_PREDICATE — every xref_* join (direct or via CTE) must constrain league AND season,
    # unless the table is an explicitly declared §8 global_xref_consumers bridge.
    if not is_xref and table not in global_xref_consumers:
        if tree is not None:
            findings.extend(_check_xref_joins_ast(tree, layer='silver'))
        else:
            findings.extend(_check_xref_joins_regex(raw, layer='silver'))

    # R4 CROSS_SOURCE — ≥2 distinct source prefixes among bronze/silver refs (xref excepted).
    if not is_xref:
        srcs = {s for ref in _ANY_REF.findall(sql_no_strings)
                if not ref.startswith('xref_') and (s := source_of(ref))}
        if len(srcs) >= 2:
            findings.append({'rule': 'R4', 'sev': 'WARN',
                             'detail': f'cross-source refs: {", ".join(sorted(srcs))}'})

    # R7 CORE_SCHEMA — charter §8: a table of a core-schema source exists only if the
    # schema declares it (new tables on analyst request, via the schema). Declared
    # names are sanctioned there, so R5's grain-token heuristic is skipped.
    if core_src is not None and not is_core:
        findings.append({'rule': 'R7', 'sev': 'ERROR',
                         'detail': f'not declared in {CORE_SCHEMAS[core_src].relative_to(REPO_ROOT)}'})

    # R5 NAMING — {source}_{...}_{grain-token}.
    if not is_xref and not is_core:
        src = source_of(table)
        if src is None:
            findings.append({'rule': 'R5', 'sev': 'WARN', 'detail': 'unknown source prefix'})
        elif not any(tok in table for tok in GRAIN_TOKENS):
            findings.append({'rule': 'R5', 'sev': 'WARN', 'detail': 'no recognized grain suffix'})

    # R8 EMPTY_PARITY — sibling `{table}_empty.sql` column parity check.
    findings.extend(_check_empty_fallback_parity(table, path, raw))

    # R9 DEDUP_TIEBREAK — non-deterministic single-timestamp ROW_NUMBER() WARN.
    findings.extend(_check_dedup_tiebreaker(raw, tree))

    # R10 FLOAT_ID_CAST — direct CAST(double_col AS VARCHAR) WARN.
    findings.extend(_check_float_id_cast(raw, tree))

    return findings


def audit_file(path: Path, cores: dict[str, dict] | None = None) -> list[dict]:
    """Layer A static findings for one SQL file."""
    return audit_sql(_stem_of(path), path, cores)


def audit_core_sql(path: Path, core: dict, table: str) -> list[dict]:
    """Static S1/S4 verification of a declared Charter §8 SQL file against ``core_schema.yaml``."""
    if table not in (core.get('tables') or {}):
        return []
    spec = core['tables'][table]
    raw = path.read_text(encoding='utf-8')
    actual_cols = extract_select_columns(raw)
    if not actual_cols:
        return [{'rule': 'S4', 'sev': 'ERROR', 'detail': f'cannot extract SELECT projection from {path.name}'}]

    findings: list[dict] = []
    actual_set = set(actual_cols)
    if spec.get('scope') == 'context':
        for ctx_col in core.get('context_columns', []):
            if ctx_col not in actual_set:
                findings.append({'rule': 'S1', 'sev': 'ERROR', 'detail': f'missing column {ctx_col}'})

    expected_map = core_expected_columns(core, table)
    expected_order = core_expected_column_order(core, table)
    for col in expected_order:
        if col not in actual_set:
            findings.append({'rule': 'S4', 'sev': 'ERROR', 'detail': f'missing declared column {col}'})
    for col in actual_cols:
        if col not in expected_map:
            findings.append({'rule': 'S4', 'sev': 'WARN', 'detail': f'undeclared column {col}'})
    if not findings and actual_cols != expected_order:
        findings.append({
            'rule': 'S4',
            'sev': 'ERROR',
            'detail': f'SELECT column order diverges from core_schema.yaml: {actual_cols} != {expected_order}',
        })

    # Also verify explicit top-level CAST/TRY_CAST target types when AST is available.
    _, exp = _try_sqlglot()
    tree = parse_trino_sql(raw)
    if exp is not None and tree is not None and isinstance(tree, exp.Select):
        for sel in tree.selects:
            col_name = sel.alias_or_name
            if col_name not in expected_map:
                continue
            expr = sel.this if isinstance(sel, exp.Alias) else sel
            if isinstance(expr, (exp.Cast, exp.TryCast)):
                sql_type = re.sub(r'\s*,\s*', ',', expr.to.sql('trino').lower())
                decl_type = re.sub(r'\s*,\s*', ',', expected_map[col_name])
                if sql_type != decl_type and not (sql_type == 'varchar' and decl_type.startswith('varchar')):
                    findings.append({
                        'rule': 'S4',
                        'sev': 'ERROR',
                        'detail': f'{col_name} cast as {sql_type}, declared {decl_type}',
                    })
    return findings


def audit_gold_file(path: Path) -> list[dict]:
    """Static audit for one Gold SQL file: `xref_*` fan-out (R3), DDL (R6), `*_empty` parity (R8), `_canonical` leaks (G1)."""
    stem = _stem_of(path)
    raw = path.read_text(encoding='utf-8')
    sql_no_strings = _STRING_LIT.sub("''", strip_sql(raw))
    tree = parse_trino_sql(raw)
    findings: list[dict] = []

    if _DDL.search(sql_no_strings):
        findings.append({'rule': 'R6', 'sev': 'ERROR', 'detail': 'file contains DDL (CREATE/INSERT)'})

    if tree is not None:
        findings.extend(_check_xref_joins_ast(tree, layer='gold'))
    else:
        findings.extend(_check_xref_joins_regex(raw, layer='gold'))

    cols = extract_select_columns(raw)
    canonical_leaks = [c for c in cols if c.lower().endswith('_canonical')]
    if canonical_leaks:
        findings.append({
            'rule': 'G1',
            'sev': 'ERROR',
            'detail': f"Gold output leaks _canonical suffix ({', '.join(canonical_leaks)}); use plain ids",
        })

    findings.extend(_check_empty_fallback_parity(stem, path, raw))
    return findings


def audit_gold_xref_joins(gold_dir: Path = GOLD_SQL_DIR) -> dict[str, list[dict]]:
    """Audit all Gold SQL templates under ``gold_dir``."""
    return {_stem_of(f): audit_gold_file(f) for f in gold_sql_files(gold_dir)}


def verdict_of(stem: str, findings: list[dict]) -> tuple[str, str]:
    if stem in SANCTIONED:
        return SANCTIONED[stem]
    if not findings:
        return ('COMPLIANT', '')
    if any(f['sev'] == 'ERROR' for f in findings):
        return ('VIOLATOR', 'unsanctioned ERROR finding — review')
    return ('REVIEW', 'WARN-only findings')


def has_unsanctioned_error(stem: str, findings: list[dict]) -> bool:
    """Gate condition (#372): an ERROR finding on a table not in SANCTIONED.

    This is exactly the case ``verdict_of`` labels VIOLATOR with reason
    'unsanctioned ERROR finding'. Sanctioned tables (EXCEPTION/VIOLATOR/
    INVESTIGATE registry entries) never trip the gate.
    """
    return stem not in SANCTIONED and any(f['sev'] == 'ERROR' for f in findings)


# ---- Layer B (schema, optional) --------------------------------------------

def audit_core_schema(cols: dict[str, str], core: dict, table: str) -> list[dict]:
    """Charter §8: core-schema table vs its declaration."""
    spec = core['tables'][table]
    findings: list[dict] = []
    required = ['_silver_created_at']
    if spec.get('scope') == 'context':
        required += list(core.get('context_columns', []))
    for col in required:
        if col not in cols:
            findings.append({'rule': 'S1', 'sev': 'ERROR', 'detail': f'missing column {col}'})
    expected = core_expected_columns(core, table)
    for col, dtype in expected.items():
        if col not in cols:
            findings.append({'rule': 'S4', 'sev': 'ERROR', 'detail': f'missing declared column {col}'})
        elif cols[col].lower() != dtype:
            findings.append({'rule': 'S4', 'sev': 'ERROR',
                             'detail': f'{col} is {cols[col]}, declared {dtype}'})
    runner_cols = {c['name']: c['type'].lower() for c in core.get('runner_columns', [])}
    for col, dtype in runner_cols.items():
        if col in cols and cols[col].lower() != dtype:
            findings.append({'rule': 'S4', 'sev': 'ERROR',
                             'detail': f'{col} is {cols[col]}, declared {dtype}'})
    for col in sorted(set(cols) - set(expected) - set(runner_cols) - {'_silver_created_at'}):
        findings.append({'rule': 'S4', 'sev': 'WARN', 'detail': f'undeclared column {col}'})
    return findings


def audit_schema(cur, table: str, cores: dict[str, dict] | None = None) -> list[dict]:
    cur.execute(f'DESCRIBE iceberg.silver.{table}')
    cols = {r[0]: r[1] for r in cur.fetchall()}
    cores = load_core_schemas() if cores is None else cores
    core_src = core_source_for_table(table)
    if core_src is not None and table in core_tables(cores, core_src):
        return audit_core_schema(cols, cores[core_src], table)
    findings: list[dict] = []
    for required in ('_silver_created_at', 'league', 'season'):
        if required not in cols:
            findings.append({'rule': 'S1', 'sev': 'ERROR', 'detail': f'missing column {required}'})
    if 'season' in cols and not cols['season'].startswith('varchar'):
        findings.append({'rule': 'S2', 'sev': 'ERROR',
                         'detail': f"season is {cols['season']}, expected varchar slug (#404)"})
    for col in cols:
        if col.endswith('_id') and not (col.endswith('_id_raw') or col.endswith('_id_canonical')):
            findings.append({'rule': 'S3', 'sev': 'WARN',
                             'detail': f'bare id column {col} (use _raw / _canonical)'})
    return findings


# ---- Report ----------------------------------------------------------------

def render(per_table: dict[str, list[dict]], output: Path) -> None:
    n = len(per_table)
    errs = sum(1 for fs in per_table.values() for f in fs if f['sev'] == 'ERROR')
    warns = sum(1 for fs in per_table.values() for f in fs if f['sev'] == 'WARN')
    by_verdict: dict[str, int] = {}
    rows = []
    for stem in sorted(per_table):
        fs = per_table[stem]
        v, reason = verdict_of(stem, fs)
        by_verdict[v] = by_verdict.get(v, 0) + 1
        ruleset = ', '.join(sorted({f['rule'] for f in fs})) or '—'
        rows.append((stem, v, ruleset, reason))

    L = [
        f'# Silver Charter Audit — {datetime.now(timezone.utc):%Y-%m-%d}',
        '',
        f'Tables scanned: **{n}** · ERROR findings: **{errs}** · WARN findings: **{warns}**',
        '',
        'Verdicts: ' + ' · '.join(f'{k}={v}' for k, v in sorted(by_verdict.items())),
        '',
        '> Reference: `docs/decisions/silver-charter.md`. EXCEPTION/VIOLATOR/INVESTIGATE',
        '> verdicts come from the sanctioned registry (charter §7).',
        '',
        '## Per-table verdict',
        '',
        '| Table | Verdict | Rules | Note |',
        '|---|---|---|---|',
    ]
    icon = {'COMPLIANT': '✅', 'EXCEPTION': '⚠️', 'VIOLATOR': '❌',
            'REVIEW': '🔍', 'INVESTIGATE': '🔍'}
    for stem, v, ruleset, reason in rows:
        L.append(f'| `{stem}` | {icon.get(v, "")} {v} | {ruleset} | {reason} |')

    L += ['', '## Findings by rule', '', '| Table | Rule | Severity | Detail |', '|---|---|---|---|']
    for stem in sorted(per_table):
        for f in per_table[stem]:
            L.append(f"| `{stem}` | {f['rule']} | {f['sev']} | {f['detail']} |")

    output.write_text('\n'.join(L) + '\n', encoding='utf-8')


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser()
    p.add_argument('--output', default=f'/tmp/silver_charter_audit_{datetime.now(timezone.utc):%Y-%m-%d}.md')
    p.add_argument('--table', default=None, help='audit only this table stem')
    p.add_argument('--schema', action='store_true', help='also run Layer B (needs Trino)')
    p.add_argument('--gold', action='store_true', help='also audit Gold SQL xref joins and naming rules')
    p.add_argument('--check', action='store_true',
                   help='gate mode: Layer A only, exit 1 on unsanctioned ERROR (#372)')
    args = p.parse_args(argv)

    files = silver_sql_files()
    if args.table:
        files = [f for f in files if _stem_of(f) == args.table]
        if not files:
            sys.exit(f'no silver SQL file for table {args.table!r}')

    cores = load_core_schemas()
    per_table: dict[str, list[dict]] = {}
    for f in files:
        stem = _stem_of(f)
        per_table[stem] = audit_file(f, cores)
        core_src = core_source_for_table(stem)
        if core_src is not None and stem in core_tables(cores, core_src):
            per_table[stem].extend(audit_core_sql(f, cores[core_src], stem))

    if args.gold:
        gold_results = audit_gold_xref_joins()
        for gstem, gfindings in gold_results.items():
            if args.table and gstem != args.table:
                continue
            per_table[f'gold.{gstem}'] = gfindings

    # --check: Layer A gate (no Trino, no report file). Exit 1 on unsanctioned ERROR.
    if args.check:
        offenders = {stem: fs for stem, fs in per_table.items()
                     if has_unsanctioned_error(stem, fs)}
        if offenders:
            print('Silver Charter gate FAILED — unsanctioned ERROR finding(s):',
                  file=sys.stderr)
            for stem in sorted(offenders):
                for f in offenders[stem]:
                    if f['sev'] == 'ERROR':
                        print(f'  {stem}: [{f["rule"]}] {f["detail"]}', file=sys.stderr)
            print('\nFix the SQL, or sanction the table in the registry '
                  '(charter §7) if intentional.', file=sys.stderr)
            return 1
        print(f'Silver Charter gate OK — {len(per_table)} files, no unsanctioned ERROR.',
              file=sys.stderr)
        return 0

    if args.schema:
        sys.path.insert(0, '/opt/airflow/dags')
        from utils.silver_tasks import _get_trino_connection  # lazy: needs container
        cur = _get_trino_connection().cursor()
        for stem in list(per_table):
            if stem.startswith('gold.'):
                continue
            try:
                per_table[stem] += audit_schema(cur, stem, cores)
            except Exception as e:
                per_table[stem].append({'rule': 'S?', 'sev': 'WARN',
                                        'detail': f'schema check skipped: {type(e).__name__}'})

    out = Path(args.output)
    render(per_table, out)
    # Console summary for quick CLI feedback.
    for stem in sorted(per_table):
        v, _ = verdict_of(stem, per_table[stem])
        rules = ','.join(sorted({f['rule'] for f in per_table[stem]})) or '-'
        print(f'{v:12} {stem:42} [{rules}]', file=sys.stderr)
    print(f'\nReport: {out}', file=sys.stderr)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
