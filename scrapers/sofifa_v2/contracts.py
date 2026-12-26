"""Bronze v2 table contracts, schemas, and reference maps for SoFIFA (Epic #2868)."""

from __future__ import annotations

from dataclasses import dataclass

import pyarrow as pa

from scrapers.base.pyiceberg_writer import WriteMode, WriteSpec

SOURCE_NAME = "sofifa"
BRONZE_DATABASE = "bronze"
PARSER_VERSION = "sofifa-v2.2.0"

ROSTER_TABLE = "sofifa_roster"
LEAGUE_TABLE = "sofifa_league"
PLAYER_TABLE = "sofifa_player"
PLAYER_ROLE_TABLE = "sofifa_player_role"
PLAYER_CHANGELOG_TABLE = "sofifa_player_changelog"
TEAM_TABLE = "sofifa_team"
SQUAD_TABLE = "sofifa_squad"

ALL_TABLE_NAMES: tuple[str, ...] = (
    ROSTER_TABLE,
    LEAGUE_TABLE,
    PLAYER_TABLE,
    PLAYER_ROLE_TABLE,
    PLAYER_CHANGELOG_TABLE,
    TEAM_TABLE,
    SQUAD_TABLE,
)

# All 7 typed tables partition by roster_id string (preserving leading zeros such as "070002").
PARTITION_SPEC: tuple[tuple[str, str], ...] = (("roster_id", "identity"),)

_TS = pa.timestamp("us")

LINEAGE_FIELDS: tuple[pa.Field, ...] = (
    pa.field("_source", pa.string()),
    pa.field("_ingested_at", _TS),
    pa.field("_batch_id", pa.string()),
    pa.field("_source_fetched_at", _TS),
    pa.field("raw_uri", pa.string()),
    pa.field("raw_sha256", pa.string()),
    pa.field("parser_version", pa.string()),
)

# Exact 91 showCol[] codes observed on live FC 27 SoFIFA player listing (26.12.2026).
ALL_91_SHOW_COLS: tuple[str, ...] = (
    # Basic (16)
    "pi", "ae", "by", "hi", "wi", "pf", "oa", "pt", "bo", "bp", "gu", "jt", "le", "wg", "vl", "rc",
    # Attacking (6)
    "ta", "cr", "fi", "he", "sh", "vo",
    # Skill (6)
    "ts", "dr", "cu", "fr", "lo", "bl",
    # Movement (6)
    "to", "ac", "sp", "ag", "re", "ba",
    # Power (6)
    "tp", "so", "ju", "st", "sr", "ln",
    # Mentality (7)
    "te", "ar", "in", "po", "vi", "pe", "cm",
    # Defending (4)
    "td", "ma", "sa", "sl",
    # Goalkeeping (6)
    "tg", "gd", "gh", "gc", "gp", "gr",
    # Special (34)
    "tt", "bs", "wk", "sk", "aw", "dw", "ir", "bt", "hc",
    "pac", "sho", "pas", "dri", "def", "phy",
    "t1", "t2", "ps1", "ps2", "tc", "at", "cp", "cj", "em", "gf",
    "ro1", "ro2", "ro3", "ro4", "ro5", "ro6", "ro7", "ro8", "ro9",
)

# 8 live team rating showCol[] codes rendered on FC 26/27 /teams listing.
TEAM_LIST_SHOW_COLS: tuple[str, ...] = ("oa", "at", "md", "df", "tb", "cw", "ps", "sa")

# Exact 30 squad/club position codes (0..27 field positions + 28 SUB + 29 RES).
POSITION_CODE_BY_LABEL: dict[str, int] = {
    "GK": 0,
    "SW": 1,
    "RWB": 2,
    "RB": 3,
    "RCB": 4,
    "CB": 5,
    "LCB": 6,
    "LB": 7,
    "LWB": 8,
    "RDM": 9,
    "CDM": 10,
    "LDM": 11,
    "RM": 12,
    "RCM": 13,
    "CM": 14,
    "LCM": 15,
    "LM": 16,
    "RAM": 17,
    "CAM": 18,
    "LAM": 19,
    "RF": 20,
    "CF": 21,
    "LF": 22,
    "RW": 23,
    "RS": 24,
    "ST": 25,
    "LS": 26,
    "LW": 27,
    "SUB": 28,
    "RES": 29,
}

POSITION_LABEL_BY_CODE: dict[int, str] = {v: k for k, v in POSITION_CODE_BY_LABEL.items()}

# Mapping from player-list showCol[] data-col code to sofifa_player column name (excluding ro1..ro9).
SHOW_COL_TO_PLAYER_FIELD: dict[str, str] = {
    "pi": "player_id",
    "ae": "age",
    "by": "birth_year",
    "hi": "height_cm",
    "wi": "weight_kg",
    "pf": "preferred_foot",
    "oa": "overall_rating",
    "pt": "potential",
    "bo": "best_overall",
    "bp": "best_position",
    "gu": "growth",
    "jt": "joined_date_raw",
    "le": "loan_date_end_raw",
    "wg": "wage_eur",
    "vl": "value_eur",
    "rc": "release_clause_eur",
    "ta": "total_attacking",
    "cr": "crossing",
    "fi": "finishing",
    "he": "heading_accuracy",
    "sh": "short_passing",
    "vo": "volleys",
    "ts": "total_skill",
    "dr": "dribbling",
    "cu": "curve",
    "fr": "fk_accuracy",
    "lo": "long_passing",
    "bl": "ball_control",
    "to": "total_movement",
    "ac": "acceleration",
    "sp": "sprint_speed",
    "ag": "agility",
    "re": "reactions",
    "ba": "balance",
    "tp": "total_power",
    "so": "shot_power",
    "ju": "jumping",
    "st": "stamina",
    "sr": "strength",
    "ln": "long_shots",
    "te": "total_mentality",
    "ar": "aggression",
    "in": "interceptions",
    "po": "attack_position",
    "vi": "vision",
    "pe": "penalties",
    "cm": "composure",
    "td": "total_defending",
    "ma": "defensive_awareness",
    "sa": "standing_tackle",
    "sl": "sliding_tackle",
    "tg": "total_goalkeeping",
    "gd": "gk_diving",
    "gh": "gk_handling",
    "gc": "gk_kicking",
    "gp": "gk_positioning",
    "gr": "gk_reflexes",
    "tt": "total_stats",
    "bs": "base_stats",
    "wk": "weak_foot",
    "sk": "skill_moves",
    "aw": "attacking_work_rate",
    "dw": "defensive_work_rate",
    "ir": "international_reputation",
    "bt": "body_type",
    "hc": "real_face",
    "pac": "pace",
    "sho": "shooting",
    "pas": "passing",
    "dri": "dribbling_agg",
    "def": "defending_agg",
    "phy": "physical_agg",
    "t1": "traits_1",
    "t2": "traits_2",
    "ps1": "playstyles",
    "ps2": "playstyles_plus",
    "tc": "playstyles_count",
    "at": "accelerate_type",
    "cp": "club_position",
    "cj": "club_kit_number",
    "em": "emotion",
    "gf": "growth_profile",
}

ROLE_SHOW_COLS: tuple[str, ...] = tuple(f"ro{i}" for i in range(1, 10))


def _schema(*fields: pa.Field) -> pa.Schema:
    return pa.schema([*fields, *LINEAGE_FIELDS])


ROSTER_SCHEMA = _schema(
    pa.field("roster_id", pa.string()),
    pa.field("edition_code", pa.string()),
    pa.field("edition_label", pa.string()),
    pa.field("version_number", pa.int32()),
    pa.field("roster_date", pa.date32()),
    pa.field("roster_label", pa.string()),
    pa.field("is_edition_final", pa.bool_()),
    pa.field("is_selected", pa.bool_()),
)

LEAGUE_SCHEMA = _schema(
    pa.field("roster_id", pa.string()),
    pa.field("league_id", pa.int64()),
    pa.field("league_name", pa.string()),
    pa.field("country_name", pa.string()),
    pa.field("country_id", pa.int64()),
    pa.field("competition_type", pa.string()),
    pa.field("gender", pa.string()),
)

PLAYER_SCHEMA = _schema(
    pa.field("roster_id", pa.string()),
    pa.field("player_id", pa.int64()),
    pa.field("player_slug", pa.string()),
    pa.field("source_tier", pa.string()),
    pa.field("short_name", pa.string()),
    pa.field("full_name", pa.string()),
    pa.field("nationality_id", pa.int64()),
    pa.field("nationality_name", pa.string()),
    pa.field("secondary_nationality_id", pa.int64()),
    pa.field("secondary_nationality_name", pa.string()),
    pa.field("positions", pa.string()),
    pa.field("primary_position", pa.string()),
    pa.field("age", pa.int32()),
    pa.field("birth_year", pa.int32()),
    pa.field("dob", pa.date32()),
    pa.field("height_cm", pa.int32()),
    pa.field("weight_kg", pa.int32()),
    pa.field("preferred_foot", pa.string()),
    pa.field("body_type", pa.string()),
    pa.field("real_face", pa.string()),
    pa.field("accelerate_type", pa.string()),
    pa.field("emotion", pa.string()),
    pa.field("growth_profile", pa.string()),
    pa.field("overall_rating", pa.int32()),
    pa.field("overall_delta", pa.int32()),
    pa.field("potential", pa.int32()),
    pa.field("potential_delta", pa.int32()),
    pa.field("best_overall", pa.int32()),
    pa.field("best_position", pa.string()),
    pa.field("growth", pa.int32()),
    pa.field("weak_foot", pa.int32()),
    pa.field("skill_moves", pa.int32()),
    pa.field("attacking_work_rate", pa.string()),
    pa.field("defensive_work_rate", pa.string()),
    pa.field("international_reputation", pa.int32()),
    pa.field("club_team_id", pa.int64()),
    pa.field("club_team_name", pa.string()),
    pa.field("club_position", pa.string()),
    pa.field("club_kit_number", pa.int32()),
    pa.field("contract_start_year", pa.int32()),
    pa.field("contract_valid_until", pa.int32()),
    pa.field("is_free_agent", pa.bool_()),
    pa.field("joined_date_raw", pa.string()),
    pa.field("loan_date_end_raw", pa.string()),
    pa.field("loaned_from_team_id", pa.int64()),
    pa.field("loaned_from_team_name", pa.string()),
    pa.field("national_team_id", pa.int64()),
    pa.field("national_team_name", pa.string()),
    pa.field("national_position", pa.string()),
    pa.field("national_kit_number", pa.int32()),
    pa.field("wage_eur", pa.int64()),
    pa.field("value_eur", pa.int64()),
    pa.field("release_clause_eur", pa.int64()),
    # 6 card aggregates
    pa.field("pace", pa.int32()),
    pa.field("shooting", pa.int32()),
    pa.field("passing", pa.int32()),
    pa.field("dribbling_agg", pa.int32()),
    pa.field("defending_agg", pa.int32()),
    pa.field("physical_agg", pa.int32()),
    # 9 category totals
    pa.field("total_attacking", pa.int32()),
    pa.field("total_skill", pa.int32()),
    pa.field("total_movement", pa.int32()),
    pa.field("total_power", pa.int32()),
    pa.field("total_mentality", pa.int32()),
    pa.field("total_defending", pa.int32()),
    pa.field("total_goalkeeping", pa.int32()),
    pa.field("total_stats", pa.int32()),
    pa.field("base_stats", pa.int32()),
    # 34 detailed skills (29 outfield + 5 GK)
    pa.field("crossing", pa.int32()),
    pa.field("finishing", pa.int32()),
    pa.field("heading_accuracy", pa.int32()),
    pa.field("short_passing", pa.int32()),
    pa.field("volleys", pa.int32()),
    pa.field("dribbling", pa.int32()),
    pa.field("curve", pa.int32()),
    pa.field("fk_accuracy", pa.int32()),
    pa.field("long_passing", pa.int32()),
    pa.field("ball_control", pa.int32()),
    pa.field("acceleration", pa.int32()),
    pa.field("sprint_speed", pa.int32()),
    pa.field("agility", pa.int32()),
    pa.field("reactions", pa.int32()),
    pa.field("balance", pa.int32()),
    pa.field("shot_power", pa.int32()),
    pa.field("jumping", pa.int32()),
    pa.field("stamina", pa.int32()),
    pa.field("strength", pa.int32()),
    pa.field("long_shots", pa.int32()),
    pa.field("aggression", pa.int32()),
    pa.field("interceptions", pa.int32()),
    pa.field("attack_position", pa.int32()),
    pa.field("vision", pa.int32()),
    pa.field("penalties", pa.int32()),
    pa.field("composure", pa.int32()),
    pa.field("defensive_awareness", pa.int32()),
    pa.field("standing_tackle", pa.int32()),
    pa.field("sliding_tackle", pa.int32()),
    pa.field("gk_diving", pa.int32()),
    pa.field("gk_handling", pa.int32()),
    pa.field("gk_kicking", pa.int32()),
    pa.field("gk_positioning", pa.int32()),
    pa.field("gk_reflexes", pa.int32()),
    # traits, playstyles, specialities
    pa.field("traits_1", pa.string()),
    pa.field("traits_2", pa.string()),
    pa.field("playstyles", pa.string()),
    pa.field("playstyles_plus", pa.string()),
    pa.field("playstyles_count", pa.int32()),
    pa.field("specialities", pa.string()),
)

PLAYER_ROLE_SCHEMA = _schema(
    pa.field("roster_id", pa.string()),
    pa.field("player_id", pa.int64()),
    pa.field("slot", pa.int32()),
    pa.field("position_code", pa.string()),
    pa.field("role_name", pa.string()),
    pa.field("role_level", pa.string()),
    pa.field("role_raw", pa.string()),
    pa.field("focus", pa.string()),
    pa.field("source_tier", pa.string()),
)

PLAYER_CHANGELOG_SCHEMA = _schema(
    pa.field("roster_id", pa.string()),
    pa.field("player_id", pa.int64()),
    pa.field("field_name", pa.string()),
    pa.field("edition_label", pa.string()),
    pa.field("change_date", pa.date32()),
    pa.field("change_date_raw", pa.string()),
    pa.field("old_value", pa.string()),
    pa.field("new_value", pa.string()),
    pa.field("delta", pa.int32()),
)

TEAM_SCHEMA = _schema(
    pa.field("roster_id", pa.string()),
    pa.field("team_id", pa.int64()),
    pa.field("team_slug", pa.string()),
    pa.field("team_name", pa.string()),
    pa.field("league_id", pa.int64()),
    pa.field("league_name", pa.string()),
    pa.field("country_name", pa.string()),
    pa.field("competition_type", pa.string()),
    pa.field("overall_rating", pa.int32()),
    pa.field("attack_rating", pa.int32()),
    pa.field("midfield_rating", pa.int32()),
    pa.field("defence_rating", pa.int32()),
    pa.field("transfer_budget_eur", pa.int64()),
    pa.field("club_worth_eur", pa.int64()),
    pa.field("domestic_prestige", pa.int32()),
    pa.field("international_prestige", pa.int32()),
    pa.field("players_count", pa.int32()),
    pa.field("starting_xi_avg_age", pa.float64()),
    pa.field("whole_team_avg_age", pa.float64()),
    pa.field("formation", pa.string()),
    pa.field("defensive_style", pa.string()),
    pa.field("defensive_depth", pa.int32()),
    pa.field("defensive_width", pa.int32()),
    pa.field("offensive_style", pa.string()),
    pa.field("build_up_play", pa.string()),
    pa.field("chance_creation", pa.string()),
    pa.field("tactics_json", pa.string()),
    pa.field("rival_team_id", pa.int64()),
    pa.field("home_stadium", pa.string()),
    pa.field("source_tier", pa.string()),
)

SQUAD_SCHEMA = _schema(
    pa.field("roster_id", pa.string()),
    pa.field("team_id", pa.int64()),
    pa.field("player_id", pa.int64()),
    pa.field("player_name", pa.string()),
    pa.field("squad_slot", pa.int32()),
    pa.field("squad_role", pa.string()),
    pa.field("position_code", pa.int32()),
    pa.field("position_label", pa.string()),
    pa.field("kit_number", pa.int32()),
    pa.field("overall_rating", pa.int32()),
    pa.field("potential", pa.int32()),
    pa.field("age", pa.int32()),
    pa.field("joined_date_raw", pa.string()),
    pa.field("contract_valid_until", pa.int32()),
    pa.field("is_on_loan", pa.bool_()),
    pa.field("loaned_from_team_id", pa.int64()),
    pa.field("loaned_from_team_name", pa.string()),
    pa.field("loan_date_end_raw", pa.string()),
)


@dataclass(frozen=True)
class TableContract:
    """Immutable Bronze table specification for one SoFIFA v2 table."""

    table: str
    natural_key: tuple[str, ...]
    write_mode: WriteMode
    schema: pa.Schema
    partition_spec: tuple[tuple[str, str], ...] = PARTITION_SPEC

    @property
    def fqn(self) -> str:
        return f"iceberg.{BRONZE_DATABASE}.{self.table}"


TABLE_CONTRACTS: dict[str, TableContract] = {
    ROSTER_TABLE: TableContract(
        table=ROSTER_TABLE,
        natural_key=("roster_id",),
        write_mode="upsert_scope",
        schema=ROSTER_SCHEMA,
    ),
    LEAGUE_TABLE: TableContract(
        table=LEAGUE_TABLE,
        natural_key=("roster_id", "league_id"),
        write_mode="replace_scope",
        schema=LEAGUE_SCHEMA,
    ),
    PLAYER_TABLE: TableContract(
        table=PLAYER_TABLE,
        natural_key=("player_id", "roster_id"),
        write_mode="upsert_scope",
        schema=PLAYER_SCHEMA,
    ),
    PLAYER_ROLE_TABLE: TableContract(
        table=PLAYER_ROLE_TABLE,
        natural_key=("player_id", "roster_id", "slot"),
        write_mode="upsert_scope",
        schema=PLAYER_ROLE_SCHEMA,
    ),
    PLAYER_CHANGELOG_TABLE: TableContract(
        table=PLAYER_CHANGELOG_TABLE,
        natural_key=("player_id", "roster_id", "field_name"),
        write_mode="upsert_scope",
        schema=PLAYER_CHANGELOG_SCHEMA,
    ),
    TEAM_TABLE: TableContract(
        table=TEAM_TABLE,
        natural_key=("team_id", "roster_id"),
        write_mode="upsert_scope",
        schema=TEAM_SCHEMA,
    ),
    SQUAD_TABLE: TableContract(
        table=SQUAD_TABLE,
        natural_key=("team_id", "roster_id", "player_id"),
        write_mode="upsert_scope",
        schema=SQUAD_SCHEMA,
    ),
}


def arrow_schema_to_trino_columns(schema: pa.Schema) -> dict[str, str]:
    """Convert a SoFIFA v2 PyArrow schema to sorted Trino column types."""
    type_map: dict[pa.DataType, str] = {
        pa.string(): "varchar",
        pa.int32(): "integer",
        pa.int64(): "bigint",
        pa.float64(): "double",
        pa.bool_(): "boolean",
        pa.date32(): "date",
        pa.timestamp("us"): "timestamp(6)",
    }
    cols: dict[str, str] = {}
    for field in schema:
        trino_type = type_map.get(field.type)
        if trino_type is None:
            raise TypeError(f"Unsupported Arrow type for Trino schema mapping: {field.name}={field.type!r}")
        cols[field.name] = trino_type
    return {name: cols[name] for name in sorted(cols)}


def build_write_spec(
    table_name: str,
    *,
    roster_id: str,
    batch_id: str | None = None,
    mode: WriteMode | None = None,
    min_replace_ratio: float = 0.9,
) -> WriteSpec:
    """Build a validated WriteSpec scoped to one roster_id string partition."""
    if table_name not in TABLE_CONTRACTS:
        raise ValueError(f"Unknown SoFIFA v2 table: {table_name!r}")
    roster_str = str(roster_id).strip()
    if not roster_str:
        raise ValueError("roster_id must not be empty")
    contract = TABLE_CONTRACTS[table_name]
    return WriteSpec(
        database=BRONZE_DATABASE,
        table=contract.table,
        mode=mode or contract.write_mode,
        natural_key=contract.natural_key,
        scope_filter={"roster_id": roster_str},
        source=SOURCE_NAME,
        batch_id=batch_id,
        min_replace_ratio=min_replace_ratio,
        allow_empty_replace=False,
    )
