"""Transfermarkt Bronze scraper package.

Public entry point: ``TransfermarktScraper``. Imports here are intentionally
minimal so ``import scrapers.transfermarkt`` stays cheap for Airflow DAG
parsing; optional parsing/runtime dependencies stay lazy.
"""

from scrapers.transfermarkt.models import (
    FetchOutcome,
    FetchStatus,
    ProxyRequiredError,
    TrafficBudgetExceeded,
)
from scrapers.transfermarkt.registry import (
    CompetitionRecord,
    CrawlScope,
    EditionRecord,
    RegistrySnapshot,
    SeasonFormat,
)

_LEGACY_SCRAPER_EXPORTS = frozenset(
    {
        "TransfermarktScraper",
        "materialize_legacy_coaches",
        "materialize_legacy_market_value_history",
        "materialize_legacy_players",
        "materialize_legacy_transfers",
    }
)


def __getattr__(name: str):
    if name in _LEGACY_SCRAPER_EXPORTS:
        from scrapers.transfermarkt import scraper as _scraper

        value = getattr(_scraper, name)
        globals()[name] = value
        return value
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")

__all__ = [
    'FetchOutcome',
    'FetchStatus',
    'ProxyRequiredError',
    'TrafficBudgetExceeded',
    'CompetitionRecord',
    'CrawlScope',
    'EditionRecord',
    'RegistrySnapshot',
    'SeasonFormat',
    'TransfermarktScraper',
    'materialize_legacy_coaches',
    'materialize_legacy_market_value_history',
    'materialize_legacy_players',
    'materialize_legacy_transfers',
]
