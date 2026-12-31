"""Transfermarkt Bronze scraper package.

Imports here are intentionally minimal so ``import scrapers.transfermarkt``
stays cheap for Airflow DAG parsing; optional parsing/runtime dependencies
stay lazy.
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
]
