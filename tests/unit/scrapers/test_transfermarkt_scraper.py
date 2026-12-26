"""Unit tests for scrapers.transfermarkt.

Covers pure parsers, native contracts, and transport adapters.  The bounded
live path is exercised by ``scripts/research/bench_transfermarkt_fetch.py``.
"""

from datetime import date
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd
import pytest

import scrapers.transfermarkt.scraper as tm_scraper

from scrapers.transfermarkt import (
    FetchStatus,
    TransfermarktScraper,
    materialize_legacy_market_value_history,
    materialize_legacy_transfers,
)
from scrapers.transfermarkt.scraper import (
    ConsecutiveFailureError,
    PartialScrapeError,
    R0_2B_FALLBACK_MARKER,
    TransfermarktError,
    _coerce_int,
    _extract_club_id_from_href,
    _parse_club_listing,
    _parse_coach_history,
    _parse_coach_profile,
    _parse_height_cm,
    _parse_mv_history,
    _parse_squad_page,
    _parse_tm_date,
    _parse_tm_money_eur,
    _parse_transfers,
    _career_collection_error,
    _coach_history_page_is_empty,
    _season_window,
    _source_row_semantic_error,
    _stint_overlaps_season,
)
from scrapers.transfermarkt.models import FetchRecord
from scrapers.transfermarkt.registry import (
    SeasonFormat,
    canonical_season,
    resolve_competition,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

class TestSeasonSemantics:
    @pytest.mark.parametrize("year,expected", [
        (2024, '2425'),
        (2025, '2526'),
        (2099, '9900'),  # wrap
    ])
    def test_four_digit_year(self, year, expected):
        assert canonical_season(year, SeasonFormat.SPLIT_YEAR) == expected

    def test_single_year_is_not_changed(self):
        assert canonical_season('2026', SeasonFormat.SINGLE_YEAR) == '2026'


class TestParseMoneyEur:
    @pytest.mark.parametrize("raw,expected", [
        ('€ 45.00 m', 45_000_000),
        ('€45.00m', 45_000_000),
        ('€500k', 500_000),
        ('€ 1.20bn', 1_200_000_000),
        ('€1.20b', 1_200_000_000),
        ('€80,00m', 80_000_000),
        ('€1.234,50m', 1_234_500_000),
        ('?', None),
        ('-', None),
        ('', None),
        (None, None),
    ])
    def test_money_parse(self, raw, expected):
        assert _parse_tm_money_eur(raw) == expected


class TestParseHeightCm:
    @pytest.mark.parametrize("raw,expected", [
        ('1,89 m', 189),
        ('1.89m', 189),
        ('1,96 m', 196),
        ("1'87m", 187),
        ('1:78m', 178),
        ('1.80 m', 180),
        ('1,8m', 180),
        ('1\u201a83m', 183),
        ('', None),
        (None, None),
        ('N/A', None),
    ])
    def test_height_parse(self, raw, expected):
        assert _parse_height_cm(raw) == expected


class TestParseTmDate:
    @pytest.mark.parametrize("raw,expected", [
        ('Feb 25, 1999', date(1999, 2, 25)),
        ('Feb 25, 1999 (26)', date(1999, 2, 25)),  # trailing age
        ('December 9, 2025', date(2025, 12, 9)),
        ('2030-06-30', date(2030, 6, 30)),
        ('not a date', None),
        ('', None),
        (None, None),
    ])
    def test_date_parse(self, raw, expected):
        assert _parse_tm_date(raw) == expected


class TestCoerceInt:
    @pytest.mark.parametrize("raw,expected", [
        (16, 16),
        ('16', 16),
        ('age: 26', 26),
        (None, None),
        ('', None),
        ('not a number', None),
        (3.7, 3),
    ])
    def test_coerce(self, raw, expected):
        assert _coerce_int(raw) == expected


class TestExtractClubIdFromHref:
    @pytest.mark.parametrize("raw,expected", [
        ('/psgtm/transfers/verein/583/saison_id/2025', '583'),
        ('/manchester-city/startseite/verein/281/saison_id/2025', '281'),
        ('', None),
        (None, None),
        ('/players/no-club-id', None),
    ])
    def test_extract(self, raw, expected):
        assert _extract_club_id_from_href(raw) == expected


# ---------------------------------------------------------------------------
# HTML parsers
# ---------------------------------------------------------------------------

class TestParseClubListing:
    @staticmethod
    def _html(rows: str) -> str:
        return f'<table class="items"><tbody>{rows}</tbody></table>'

    def test_happy_path(self):
        rows = (
            '<tr>'
            '<td class="hauptlink no-border-links">'
            '<a href="/manchester-city/startseite/verein/281/saison_id/2025">Manchester City</a>'
            '</td></tr>'
            '<tr>'
            '<td class="hauptlink no-border-links">'
            '<a href="/fc-arsenal/startseite/verein/11/saison_id/2025">Arsenal FC</a>'
            '</td></tr>'
        )
        clubs = _parse_club_listing(self._html(rows))
        assert len(clubs) == 2
        assert clubs[0] == {
            'club_id': '281',
            'club_slug': 'manchester-city',
            'club_name': 'Manchester City',
            'href': '/manchester-city/startseite/verein/281/saison_id/2025',
        }

    def test_dedups_by_club_id(self):
        rows = (
            '<tr><td class="hauptlink no-border-links">'
            '<a href="/manchester-city/startseite/verein/281/saison_id/2025">Manchester City</a>'
            '</td></tr>'
            '<tr><td class="hauptlink no-border-links">'
            '<a href="/manchester-city/startseite/verein/281/saison_id/2025">Manchester City</a>'
            '</td></tr>'
        )
        assert len(_parse_club_listing(self._html(rows))) == 1

    def test_missing_table_returns_empty(self):
        assert _parse_club_listing('<html><body>no table</body></html>') == []

    def test_garbage_input(self):
        assert _parse_club_listing('') == []
        assert _parse_club_listing('<not-html>') == []


class TestParseSquadPage:
    @staticmethod
    def _html(rows: str) -> str:
        return f'<table class="items"><tbody>{rows}</tbody></table>'

    def test_happy_path_with_market_value(self):
        rows = (
            '<tr>'
            '<td class="zentriert">#25</td>'
            '<td class="hauptlink">'
            '<a href="/gianluigi-donnarumma/profil/spieler/315858">Gianluigi Donnarumma</a>'
            '</td>'
            '<td class="rechts hauptlink">€45.00m</td>'
            '</tr>'
        )
        players = _parse_squad_page(self._html(rows), club_id='281')
        assert len(players) == 1
        assert players[0]['player_id'] == '315858'
        assert players[0]['player_slug'] == 'gianluigi-donnarumma'
        assert players[0]['name'] == 'Gianluigi Donnarumma'
        assert players[0]['club_id'] == '281'
        assert players[0]['market_value_eur'] == 45_000_000

    def test_falls_back_to_td_rechts_when_hauptlink_missing(self):
        rows = (
            '<tr>'
            '<td class="hauptlink">'
            '<a href="/some-player/profil/spieler/999">Some Player</a>'
            '</td>'
            '<td class="rechts">€500k</td>'
            '</tr>'
        )
        players = _parse_squad_page(self._html(rows), club_id='281')
        assert len(players) == 1
        assert players[0]['market_value_eur'] == 500_000

    def test_missing_market_value_is_none(self):
        rows = (
            '<tr>'
            '<td class="hauptlink">'
            '<a href="/youth-player/profil/spieler/12345">Youth Player</a>'
            '</td></tr>'
        )
        players = _parse_squad_page(self._html(rows), club_id='281')
        assert len(players) == 1
        assert players[0]['market_value_eur'] is None

    def test_dedups_by_player_id(self):
        rows = (
            '<tr><td class="hauptlink">'
            '<a href="/p/profil/spieler/1">A</a></td></tr>'
            '<tr><td class="hauptlink">'
            '<a href="/p/profil/spieler/1">A</a></td></tr>'
        )
        assert len(_parse_squad_page(self._html(rows), club_id='281')) == 1

    def test_garbage(self):
        assert _parse_squad_page('', '281') == []
        assert _parse_squad_page('<no-table>', '281') == []


class TestParseSquadPageBio:
    """Header-driven bio extraction from the detailed (`/plus/1`) squad table.

    The column set differs by view (verified live 2026-07-01): the season TM
    considers current renders `Contract`; past seasons swap in `Current club`.
    The parser must map columns by <thead> text and tolerate either set.
    """

    @staticmethod
    def _html(headers: list, cells: str) -> str:
        thead = ''.join(f'<th>{h}</th>' for h in headers)
        return (
            f'<table class="items"><thead><tr>{thead}</tr></thead>'
            f'<tbody><tr>{cells}</tr></tbody></table>'
        )

    _PLAYER_TD = (
        '<td class="posrela"><table class="inline-table">'
        '<tr><td class="hauptlink">'
        '<a href="/david-raya/profil/spieler/262749">David Raya</a>'
        '</td></tr>'
        '<tr><td>Goalkeeper</td></tr>'
        '</table></td>'
    )

    def test_current_season_variant_with_contract(self):
        headers = [
            '#', 'Player', 'Date of birth/Age', 'Nat.', 'Height', 'Foot',
            'Joined', 'Signed from', 'Contract', 'Market value',
        ]
        cells = (
            '<td class="zentriert">1</td>'
            + self._PLAYER_TD +
            '<td class="zentriert">Sep 15, 1995 (30)</td>'
            '<td class="zentriert"><img title="Spain"/></td>'
            '<td class="zentriert">1,86m</td>'
            '<td class="zentriert">right</td>'
            '<td class="zentriert">Jul 4, 2024</td>'
            '<td class="zentriert"><img title="Brentford FC"/></td>'
            '<td class="zentriert">Jun 30, 2028</td>'
            '<td class="rechts hauptlink">€30.00m</td>'
        )
        players = _parse_squad_page(self._html(headers, cells), club_id='11')
        assert len(players) == 1
        p = players[0]
        assert p['player_id'] == '262749'
        assert p['name'] == 'David Raya'
        assert p['position'] == 'Goalkeeper'
        assert p['dob'] == date(1995, 9, 15)
        assert p['age'] == 30
        assert p['nationality'] == 'Spain'
        assert p['height_cm'] == 186
        assert p['foot'] == 'right'
        assert p['contract_until'] == date(2028, 6, 30)
        assert p['market_value_eur'] == 30_000_000

    def test_past_season_variant_without_contract(self):
        headers = [
            '#', 'Player', 'Date of birth/Age', 'Nat.', 'Current club',
            'Height', 'Foot', 'Joined', 'Signed from', 'Market value',
        ]
        cells = (
            '<td class="zentriert">1</td>'
            + self._PLAYER_TD +
            '<td class="zentriert">Sep 15, 1995 (30)</td>'
            '<td class="zentriert"><img title="Spain"/></td>'
            '<td class="zentriert"><img title="Arsenal FC"/></td>'
            '<td class="zentriert">1,86m</td>'
            '<td class="zentriert">right</td>'
            '<td class="zentriert">Jul 4, 2024</td>'
            '<td class="zentriert"><img title="Brentford FC"/></td>'
            '<td class="rechts hauptlink">€30.00m</td>'
        )
        players = _parse_squad_page(self._html(headers, cells), club_id='11')
        assert len(players) == 1
        p = players[0]
        assert p['dob'] == date(1995, 9, 15)
        assert p['height_cm'] == 186
        assert p['foot'] == 'right'
        assert p['contract_until'] is None  # column absent in this view

    def test_dash_and_empty_cells_are_none(self):
        headers = [
            '#', 'Player', 'Date of birth/Age', 'Nat.', 'Height', 'Foot',
            'Joined', 'Signed from', 'Contract', 'Market value',
        ]
        cells = (
            '<td class="zentriert">1</td>'
            + self._PLAYER_TD +
            '<td class="zentriert">-</td>'
            '<td class="zentriert"></td>'
            '<td class="zentriert"></td>'
            '<td class="zentriert">-</td>'
            '<td class="zentriert"></td>'
            '<td class="zentriert"></td>'
            '<td class="zentriert">-</td>'
            '<td class="rechts hauptlink">-</td>'
        )
        players = _parse_squad_page(self._html(headers, cells), club_id='11')
        p = players[0]
        assert p['dob'] is None
        assert p['age'] is None
        assert p['nationality'] is None
        assert p['height_cm'] is None
        assert p['foot'] is None
        assert p['contract_until'] is None
        assert p['market_value_eur'] is None

    def test_cell_count_mismatch_skips_bio_not_row(self):
        # A row whose top-level td count differs from the header count
        # (e.g. colspan separator quirks) must keep the stable core fields
        # and drop only the header-mapped bio.
        headers = [
            '#', 'Player', 'Date of birth/Age', 'Nat.', 'Height', 'Foot',
            'Joined', 'Signed from', 'Contract', 'Market value',
        ]
        cells = (
            '<td class="zentriert">1</td>'
            + self._PLAYER_TD +
            '<td class="zentriert">Sep 15, 1995 (30)</td>'
        )
        players = _parse_squad_page(self._html(headers, cells), club_id='11')
        assert len(players) == 1
        assert players[0]['player_id'] == '262749'
        assert players[0]['dob'] is None


class TestParseSquadPageContext:
    """Squad-context fields from the same `/plus/1` row (#1406).

    Markup as served on transfermarkt.com (raw captures 2026-10): the number
    sits in ``div.rn_nummer``; loan / captain / injury are badges in the name
    cell; `Signed from` states club and fee in the link title.
    """

    _CLUB_HEADERS = [
        '#', 'Player', 'Date of birth/Age', 'Nat.', 'Height', 'Foot',
        'Joined', 'Signed from', 'Contract', 'Market value',
    ]
    _NATIONAL_HEADERS = [
        '#', 'Player', 'Date of birth/Age', 'Club', 'Height', 'Foot',
        'International matches', 'Goals', 'Debut', 'Market value',
    ]

    @staticmethod
    def _player_td(badges: str = '') -> str:
        return (
            f'<td class="posrela">{badges}<table class="inline-table">'
            '<tr><td class="hauptlink">'
            '<a href="/agustin-rossi/profil/spieler/352324">Agustín Rossi</a>'
            '</td></tr><tr><td>Goalkeeper</td></tr></table></td>'
        )

    @staticmethod
    def _signed_from(title: str) -> str:
        return (
            '<td class="zentriert"><a href="/club-atletico-boca-juniors/'
            f'startseite/verein/189/saison_id/2023" title="{title}">'
            '<img alt="CA Boca Juniors" title="CA Boca Juniors"/></a></td>'
        )

    def _club_row(self, number='1', badges='', nat='<img title="Argentina"/>',
                  signed='CA Boca Juniors: Ablöse free transfer'):
        return (
            f'<td class="zentriert rueckennummer"><div class="rn_nummer">{number}</div></td>'
            + self._player_td(badges)
            + '<td class="zentriert">21/08/1995 (31)</td>'
            f'<td class="zentriert">{nat}</td>'
            '<td class="zentriert">1,93m</td><td class="zentriert">right</td>'
            '<td class="zentriert">01/07/2023</td>'
            + self._signed_from(signed)
            + '<td class="zentriert">31/12/2027</td>'
            '<td class="rechts hauptlink"><a>€10.00m</a></td>'
        )

    def _parse(self, headers, cells):
        return _parse_squad_page(
            TestParseSquadPageBio._html(headers, cells), club_id='614',
        )[0]

    def test_club_row_reads_every_context_field(self):
        badges = (
            '<span class="wechsel-kader-wappen hide-for-small"><a title="On loan'
            ' from Al-Ettifaq FC until 30/06/2027" href="/al-ettifaq-fc/'
            'kadernaechstesaison/verein/7732/saison_id/2026"><img title='
            '"Al-Ettifaq FC"/></a></span>'
            '<span class="kapitaenicon-table icons_sprite" title="Team captain"></span>'
            '<span class="verletzt-table icons_sprite" title="Cruciate ligament'
            ' tear - Return expected on 31/12/2026"></span>'
        )
        p = self._parse(self._CLUB_HEADERS, self._club_row(
            badges=badges,
            nat='<img title="Argentina"/><br/><img title="Italy"/>',
            signed='CA Boca Juniors: Ablöse €7.00m',
        ))
        assert p['shirt_number'] == 1
        assert p['nationality'] == 'Argentina'
        assert p['nationality_secondary'] == 'Italy'
        assert p['joined_at'] == date(2023, 7, 1)
        assert p['signed_from_club_id'] == '189'
        assert p['signed_from_club_name'] == 'CA Boca Juniors'
        assert p['signed_from_fee_text'] == '€7.00m'
        assert p['signed_from_fee_eur'] == 7_000_000
        assert p['is_on_loan'] is True
        assert p['loan_from_club_id'] == '7732'
        assert p['loan_from_club_name'] == 'Al-Ettifaq FC'
        assert p['loan_until'] == date(2027, 6, 30)
        assert p['is_captain'] is True
        assert p['injury_text'] == 'Cruciate ligament tear'
        assert p['injury_return_date'] == date(2026, 12, 31)
        assert p['contract_until'] == date(2027, 12, 31)

    def test_club_row_without_badges_states_false(self):
        p = self._parse(self._CLUB_HEADERS, self._club_row())
        assert p['is_on_loan'] is False
        assert p['is_captain'] is False
        assert p['loan_from_club_id'] is None and p['loan_until'] is None
        assert p['injury_text'] is None and p['injury_return_date'] is None
        assert p['nationality_secondary'] is None
        assert p['signed_from_fee_text'] == 'free transfer'
        assert p['signed_from_fee_eur'] == 0

    def test_returned_after_loan_is_not_a_loan(self):
        badges = (
            '<span class="wechsel-kader-wappen hide-for-small"><a href="/vipers-sc/'
            'startseite/verein/29757/saison_id/2025" title="Returned after loan'
            ' spell with Vipers SC; date: 30/06/2026; fee: End of loan">'
            '<img title="Vipers SC"/></a></span>'
        )
        p = self._parse(self._CLUB_HEADERS, self._club_row(badges=badges))
        assert p['is_on_loan'] is False
        assert p['loan_from_club_name'] is None

    @pytest.mark.parametrize('fee,text,eur', [
        ('?', '?', None),
        ('-', '-', None),
        ('€130k', '€130k', 130_000),
        ('$2.00m', '$2.00m', None),
    ])
    def test_unknown_and_foreign_fees_keep_text_only(self, fee, text, eur):
        p = self._parse(self._CLUB_HEADERS, self._club_row(
            signed=f'CA Boca Juniors : Ablöse {fee}'))
        assert p['signed_from_club_name'] == 'CA Boca Juniors'
        assert p['signed_from_fee_text'] == text
        assert p['signed_from_fee_eur'] == eur

    def test_unknown_number_and_placeholder_flag_are_null(self):
        p = self._parse(self._CLUB_HEADERS, self._club_row(
            number='-', nat='<img title="N/A"/>'))
        assert p['shirt_number'] is None
        assert p['nationality'] is None
        assert p['nationality_secondary'] is None

    def test_injury_with_unknown_return(self):
        badges = ('<span class="verletzt-table icons_sprite" title="Hamstring'
                  ' injury - Return unknown"></span>')
        p = self._parse(self._CLUB_HEADERS, self._club_row(badges=badges))
        assert p['injury_text'] == 'Hamstring injury'
        assert p['injury_return_date'] is None

    def test_national_team_page_leaves_club_fields_unknown(self):
        cells = (
            '<td class="zentriert rueckennummer"><div class="rn_nummer">12</div></td>'
            + self._player_td(
                '<span class="kapitaenicon-table icons_sprite" title="Team captain"></span>')
            + '<td class="zentriert">21/08/1995 (31)</td>'
            '<td class="zentriert"><img title="Flamengo"/></td>'
            '<td class="zentriert">1,93m</td><td class="zentriert">right</td>'
            '<td class="zentriert">5</td><td class="zentriert">0</td>'
            '<td class="zentriert">01/06/2021</td>'
            '<td class="rechts hauptlink"><a>€10.00m</a></td>'
        )
        p = self._parse(self._NATIONAL_HEADERS, cells)
        assert p['shirt_number'] == 12
        assert p['is_captain'] is True
        assert p['is_on_loan'] is None
        assert p['joined_at'] is None
        assert p['signed_from_club_id'] is None


# ---------------------------------------------------------------------------
# JSON parsers (ceapi endpoints)
# ---------------------------------------------------------------------------

class TestParseMvHistory:
    def test_happy_path(self):
        payload = {
            'list': [
                {
                    'x': 1425250800000, 'y': 300000, 'mw': '€300k',
                    'datum_mw': 'Mar 2, 2015', 'verein': 'Milan Primavera',
                    'age': '16',
                },
                {
                    'x': 1765234800000, 'y': 45000000, 'mw': '€45.00m',
                    'datum_mw': 'Dec 9, 2025', 'verein': 'Manchester City',
                    'age': '26',
                },
            ],
        }
        rows = _parse_mv_history(payload, '315858')
        assert len(rows) == 2
        assert rows[0]['mv_date'] == date(2015, 3, 2)
        assert rows[0]['value_eur'] == 300_000
        assert rows[0]['club_name'] == 'Milan Primavera'
        assert rows[0]['age'] == 16
        assert rows[1]['value_eur'] == 45_000_000

    def test_the_epoch_is_midnight_in_the_sources_own_timezone(self):
        # The epoch is midnight CET, which read as UTC lands on the day before.
        payload = {'list': [{
            'x': 1425250800000, 'y': 300000, 'mw': '€300k',
            'verein': 'Club', 'age': '16',
        }]}
        rows = _parse_mv_history(payload, '1')
        assert len(rows) == 1
        assert rows[0]['mv_date'] == date(2015, 3, 2)

    def test_the_machine_date_wins_over_the_hosts_rendering_of_it(self):
        # '03/05/2015' parses just as happily day-first as month-first; only the
        # epoch says which one the source meant.
        payload = {'list': [{
            'x': 1425250800000, 'datum_mw': '03/05/2015', 'y': 300000,
            'mw': '€300k', 'verein': 'Club', 'age': '16',
        }]}

        rows = _parse_mv_history(payload, '1')

        assert rows[0]['mv_date'] == date(2015, 3, 2)

    def test_empty_list(self):
        assert _parse_mv_history({'list': []}, '1') == []
        assert _parse_mv_history({}, '1') == []
        assert _parse_mv_history(None, '1') == []  # type: ignore[arg-type]

    def test_recorded_same_day_duplicate_keeps_latest_point(self):
        from scrapers.transfermarkt.parsing import reconcile_mv_history_rows

        # Recorded response from player 644580 where two points share the same
        # midnight epoch x and datum_mw on 21/09/2026 ('-' followed by '€75.0K').
        payload = {
            'last_change': '21/09/2026',
            'list': [
                {
                    'x': 1789941600000,
                    'y': 0,
                    'mw': '-',
                    'datum_mw': '21/09/2026',
                    'verein': 'US Créteil Football',
                    'age': '30',
                    'wappen': 'https://img.a.transfermarkt.technology/wappen/profil/2067.png?lm=1789459281',
                },
                {
                    'x': 1789941600000,
                    'y': 75000,
                    'mw': '€75.0K',
                    'datum_mw': '21/09/2026',
                    'verein': 'US Créteil Football',
                    'age': '30',
                    'wappen': 'https://img.a.transfermarkt.technology/wappen/profil/2067.png?lm=1789459281',
                },
            ],
        }

        raw_rows = _parse_mv_history(payload, '644580')
        assert len(raw_rows) == 2

        rows = reconcile_mv_history_rows(payload['list'], raw_rows)

        assert rows == [{
            'player_id': '644580',
            'mv_date': date(2026, 9, 21),
            'value_eur': 75_000,
            'is_value_removed': False,
            'club_id': '2067',
            'mv_last_change': date(2026, 9, 21),
            'club_name': 'US Créteil Football',
            'age': 30,
            'mv_raw': '€75.0K',
        }]
        assert _career_collection_error(
            'market_value_points', '644580', payload['list'], rows,
        ) is None

    def test_recorded_same_day_duplicate_passes_core_extract(self):
        import hashlib
        import json
        from scrapers.transfermarkt import core

        payload = {
            'last_change': '21/09/2026',
            'list': [
                {
                    'x': 1789941600000,
                    'y': 0,
                    'mw': '-',
                    'datum_mw': '21/09/2026',
                    'verein': 'US Créteil Football',
                    'age': '30',
                    'wappen': 'https://img.a.transfermarkt.technology/wappen/profil/2067.png?lm=1789459281',
                },
                {
                    'x': 1789941600000,
                    'y': 75000,
                    'mw': '€75.0K',
                    'datum_mw': '21/09/2026',
                    'verein': 'US Créteil Football',
                    'age': '30',
                    'wappen': 'https://img.a.transfermarkt.technology/wappen/profil/2067.png?lm=1789459281',
                },
            ],
        }
        body = json.dumps(payload).encode()
        digest = hashlib.sha256(body).hexdigest()
        capture = core.SourceCapture(
            url='https://www.transfermarkt.com/ceapi/marketValueDevelopment/graph/644580',
            endpoint='market_value_points',
            body=body,
            capture_id=digest,
            body_hash=digest,
            captured_at='2026-12-26T07:40:03.000000+00:00',
        )
        scope = core.ScopeContext(
            league='FRC',
            season='2627',
            scope_id='daily-refresh-FRC-644580',
            cycle_id='tm-cycle-test',
            club_id='2067',
            club_name='US Créteil Football',
            player_id='644580',
            edition_id='2026',
        )

        outcome = core.extract_career_observations(
            capture,
            scope,
            extracted_at='2026-12-26T07:40:03.100000+00:00',
            universe_version='core-test-universe-v1',
        )

        assert outcome.status == 'observed_present'
        assert len(outcome.rows) == 1
        assert outcome.rows[0]['mv_date'] == '2026-09-21'
        assert outcome.rows[0]['value_eur'] == 75_000
        assert outcome.rows[0]['is_value_removed'] is False

    def test_same_day_reverse_order_keeps_later_list_entry(self):
        from scrapers.transfermarkt.parsing import reconcile_mv_history_rows

        payload = {
            'last_change': '21/09/2026',
            'list': [
                {
                    'x': 1789941600000, 'y': 75000, 'mw': '€75.0K',
                    'datum_mw': '21/09/2026', 'verein': 'US Créteil Football',
                    'age': '30',
                },
                {
                    'x': 1789941600000, 'y': 0, 'mw': '-',
                    'datum_mw': '21/09/2026', 'verein': 'US Créteil Football',
                    'age': '30',
                },
            ],
        }

        rows = reconcile_mv_history_rows(
            payload['list'], _parse_mv_history(payload, '644580'),
        )

        assert len(rows) == 1
        assert rows[0]['value_eur'] is None
        assert rows[0]['is_value_removed'] is True
        assert rows[0]['mv_raw'] == '-'

    def test_same_day_higher_epoch_wins_regardless_of_list_order(self):
        from scrapers.transfermarkt.parsing import reconcile_mv_history_rows

        payload = {
            'list': [
                {
                    'x': 1789984800000, 'y': 100000, 'mw': '€100k',
                    'datum_mw': '21/09/2026', 'verein': 'Club', 'age': '25',
                },
                {
                    'x': 1789941600000, 'y': 75000, 'mw': '€75.0K',
                    'datum_mw': '21/09/2026', 'verein': 'Club', 'age': '25',
                },
            ],
        }

        rows = reconcile_mv_history_rows(
            payload['list'], _parse_mv_history(payload, '1'),
        )

        assert len(rows) == 1
        assert rows[0]['mv_date'] == date(2026, 9, 21)
        assert rows[0]['value_eur'] == 100_000

    def test_career_collection_error_still_flags_dropped_or_duplicate_dates(self):
        source = [
            {'x': 1789941600000, 'y': 0, 'mw': '-', 'verein': 'A', 'age': '30'},
            {'x': 1789941600000, 'y': 75000, 'mw': '€75.0K', 'verein': 'A', 'age': '30'},
            {'x': 1790028000000, 'y': 90000, 'mw': '€90.0K', 'verein': 'A', 'age': '30'},
        ]

        missing_day_error = _career_collection_error(
            'market_value_points',
            '644580',
            source,
            [{'player_id': '644580', 'mv_date': date(2026, 9, 21), 'value_eur': 75000}],
        )
        assert missing_day_error == '2 distinct source dates (3 source rows) produced 1 parsed rows'

        duplicate_parsed_error = _career_collection_error(
            'market_value_points',
            '644580',
            source,
            [
                {'player_id': '644580', 'mv_date': date(2026, 9, 21), 'value_eur': 0},
                {'player_id': '644580', 'mv_date': date(2026, 9, 21), 'value_eur': 75000},
            ],
        )
        assert duplicate_parsed_error is not None
        assert 'duplicate parsed natural key' in duplicate_parsed_error


class TestParseDates:
    def test_the_day_first_rendering_of_the_com_host_is_understood(self):
        from scrapers.transfermarkt.scraper import _parse_tm_date

        # A day past the 12th proves which number the host puts first.
        assert _parse_tm_date('17/08/1993 (31)') == date(1993, 8, 17)
        assert _parse_tm_date('Aug 17, 1993') == date(1993, 8, 17)


class TestParseTransfers:
    def test_the_machine_date_wins_over_the_hosts_rendering_of_it(self):
        # .com renders 27 July 2020 as "27/07/2020" and .us as "Jul 27, 2020";
        # only dateUnformatted says which number is the day on every host.
        payload = {'transfers': [{
            'date': '27/07/2020',
            'dateUnformatted': '2020-07-27',
            'season': '20/21',
            'upcoming': False,
            'from': {
                'clubName': 'PSG',
                'href': '/psgtm/transfers/verein/583/saison_id/2020',
            },
            'to': {
                'clubName': 'Man City',
                'href': '/manchester-city/transfers/verein/281/saison_id/2020',
            },
            'fee': '€30.00m',
            'marketValue': '€40.00m',
        }]}

        rows = _parse_transfers(payload, '315858')

        assert rows[0]['transfer_date'] == date(2020, 7, 27)

    def test_happy_path(self):
        payload = {'transfers': [{
            'date': 'Sep 1, 2025',
            'season': '25/26',
            'upcoming': False,
            'from': {
                'clubName': 'PSG',
                'href': '/psgtm/transfers/verein/583/saison_id/2025',
            },
            'to': {
                'clubName': 'Man City',
                'href': '/manchester-city/transfers/verein/281/saison_id/2025',
            },
            'fee': '€30.00m',
            'marketValue': '€40.00m',
        }]}
        rows = _parse_transfers(payload, '315858')
        assert len(rows) == 1
        row = rows[0]
        assert row['player_id'] == '315858'
        assert row['transfer_date'] == date(2025, 9, 1)
        assert row['season'] == '25/26'
        assert row['event_season'] == '2526'
        assert len(row['transfer_id']) == 64
        assert row['from_club_id'] == '583'
        assert row['from_club_name'] == 'PSG'
        assert row['to_club_id'] == '281'
        assert row['to_club_name'] == 'Man City'
        assert row['fee_eur'] == 30_000_000
        assert row['market_value_eur'] == 40_000_000
        assert row['is_upcoming'] is False

    def test_upcoming_loan_with_no_fee(self):
        payload = {'transfers': [{
            'date': None,
            'season': '25/26',
            'upcoming': True,
            'from': {'clubName': 'A', 'href': '/verein/1/'},
            'to': {'clubName': 'B', 'href': '/verein/2/'},
            'fee': 'loan transfer',
            'marketValue': '?',
        }]}
        rows = _parse_transfers(payload, '1')
        assert len(rows) == 1
        assert rows[0]['fee_eur'] is None
        assert rows[0]['market_value_eur'] is None
        assert rows[0]['is_upcoming'] is True

    def test_empty(self):
        assert _parse_transfers({'transfers': []}, '1') == []
        assert _parse_transfers({}, '1') == []


# ---------------------------------------------------------------------------
# TM states "this move happened, the day is unknown" with a 0000-00-00
# sentinel — routine for youth and reserve moves.  The season and both clubs
# are still there, so the row is data and must survive with a null date.
# ---------------------------------------------------------------------------

def _unknown_date_transfer(**overrides):
    # Shape taken verbatim from /ceapi/transferHistory/list/1440885, the
    # payload row that aborted scope A2SW/2025 (issue #1046).
    entry = {
        'date': '',
        'dateUnformatted': '0000-00-00',
        'season': '23/24',
        'upcoming': False,
        'from': {
            'clubName': 'Sport-Club Yth.',
            'href': '/sport-club/transfers/verein/1111/saison_id/2023',
        },
        'to': {
            'clubName': 'Post Wien Jgd',
            'href': '/post-wien/transfers/verein/2222/saison_id/2023',
        },
        'fee': '-',
        'marketValue': '-',
    }
    entry.update(overrides)
    return entry


class TestUnknownTransferDate:
    def test_sentinel_date_passes_semantic_validation(self):
        assert _source_row_semantic_error(
            'transfer_events', _unknown_date_transfer(),
        ) is None

    def test_sentinel_row_materialises_with_a_null_date(self):
        rows = _parse_transfers(
            {'transfers': [_unknown_date_transfer()]}, '1440885',
        )

        assert len(rows) == 1
        assert rows[0]['transfer_date'] is None
        assert rows[0]['event_season'] == '2324'
        assert rows[0]['from_club_id'] == '1111'
        assert rows[0]['to_club_id'] == '2222'
        assert rows[0]['is_upcoming'] is False

    def test_sentinel_row_passes_collection_validation(self):
        payload = {'transfers': [_unknown_date_transfer()]}

        assert _career_collection_error(
            'transfer_events',
            '1440885',
            payload['transfers'],
            _parse_transfers(payload, '1440885'),
        ) is None

    def test_an_unreadable_date_still_fails_and_is_named(self):
        # A genuinely new format must keep aborting the scope, and the message
        # has to carry the value so the drift is diagnosable from the report.
        problem = _source_row_semantic_error(
            'transfer_events',
            _unknown_date_transfer(dateUnformatted='2024-13-45', date=''),
        )

        assert problem is not None
        assert '2024-13-45' in problem

    def test_a_blank_date_is_still_the_source_saying_unknown(self):
        assert _source_row_semantic_error(
            'transfer_events',
            _unknown_date_transfer(dateUnformatted='', date=''),
        ) is None

    def test_a_vanished_date_field_is_drift_and_still_fails(self):
        # If TM renames the machine date field, every row loses its date. That
        # must abort the scope, not pass as "the day is unknown" and null out
        # the column behind a green report.
        entry = _unknown_date_transfer()
        del entry['dateUnformatted']
        del entry['date']
        entry['transferDate'] = '2024-01-15'

        assert _source_row_semantic_error('transfer_events', entry) is not None

    def test_a_row_without_season_or_date_still_fails(self):
        assert _source_row_semantic_error(
            'transfer_events',
            _unknown_date_transfer(season=None),
        ) == 'transfer has no valid event season/date'


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

class TestConstants:
    def test_tm_league_map_apl(self):
        competition = resolve_competition('ENG-Premier League')
        assert (competition.slug, competition.competition_id) == (
            'premier-league', 'GB1',
        )

    def test_fallback_marker(self):
        assert R0_2B_FALLBACK_MARKER == 'TM_FALLBACK'


# ---------------------------------------------------------------------------
# Init smoke (no I/O — just verifies the class instantiates cleanly)
# ---------------------------------------------------------------------------

class TestTransfermarktInit:
    def test_init_default_rate_limit(self):
        scr = TransfermarktScraper(
            leagues=['ENG-Premier League'], seasons=[2025],
        )
        assert scr.SOURCE_NAME == 'transfermarkt'
        assert scr.DEFAULT_RATE_LIMIT == 12
        assert scr.leagues == ['ENG-Premier League']
        assert scr.seasons == [2025]
        assert scr._last_endpoint_error is None
        assert scr._rate_limiter.config.burst_size == 1
        assert scr._rate_limiter.config.max_requests == 12


# ---------------------------------------------------------------------------
# Consecutive-failure cap → raise, not partial frame (#457)
#
# A partial frame would be saved with replace_partitions=['league','season']
# by the runner, wiping the full bronze partition. Hitting the cap must
# therefore propagate instead of returning collected rows.
# ---------------------------------------------------------------------------

class TestConsecutiveFailureRaise:
    @pytest.fixture
    def scraper(self):
        return TransfermarktScraper(
            leagues=['ENG-Premier League'], seasons=[2025],
        )

    def test_read_mv_history_raises_on_consecutive_failures(
        self, scraper, monkeypatch,
    ):
        import scrapers.transfermarkt.scraper as tm
        monkeypatch.setattr(tm, '_MAX_CONSECUTIVE_FAILURES', 3)
        monkeypatch.setattr(tm, '_MIN_SUCCESS_RATIO', 0)
        monkeypatch.setattr(
            scraper, '_fetch_json',
            lambda url, label='json', context=None: None,
        )
        with pytest.raises(
            ConsecutiveFailureError,
            match='consecutive market_value_points failures',
        ):
            scraper.read_market_value_history(
                league='ENG-Premier League', season=2025,
                player_ids=['1', '2', '3', '4'],
            )

    def test_read_transfers_raises_on_consecutive_failures(
        self, scraper, monkeypatch,
    ):
        import scrapers.transfermarkt.scraper as tm
        monkeypatch.setattr(tm, '_MAX_CONSECUTIVE_FAILURES', 3)
        monkeypatch.setattr(tm, '_MIN_SUCCESS_RATIO', 0)
        monkeypatch.setattr(
            scraper, '_fetch_json',
            lambda url, label='json', context=None: None,
        )
        with pytest.raises(
            ConsecutiveFailureError, match='consecutive transfer_events failures',
        ):
            scraper.read_transfers(
                league='ENG-Premier League', season=2025,
                player_ids=['1', '2', '3', '4'],
            )

    def test_abort_message_names_the_open_parser_circuit(
        self, scraper, monkeypatch,
    ):
        # With the circuit open every call is refused without a request, so a
        # bare "50 consecutive failures" reads as a transport outage and sent
        # two shifts after the network instead of after the parser (#1046).
        import scrapers.transfermarkt.scraper as tm
        monkeypatch.setattr(tm, '_MAX_CONSECUTIVE_FAILURES', 3)
        monkeypatch.setattr(tm, '_MIN_SUCCESS_RATIO', 0)
        monkeypatch.setattr(
            scraper, '_fetch_json',
            lambda url, label='json', context=None: None,
        )
        scraper._materialization_circuit_open = True
        scraper._fetch_records['transfer_events']['9'] = FetchRecord(
            status=FetchStatus.SCHEMA_ERROR,
            row_count=0,
            payload_hash=None,
            error='schema: transfers[2]: unreadable date',
            status_code=200,
            attempts=1,
        )

        with pytest.raises(ConsecutiveFailureError) as excinfo:
            scraper.read_transfers(
                league='ENG-Premier League', season=2025,
                player_ids=['1', '2', '3', '4'],
            )

        message = str(excinfo.value)
        assert 'parser circuit is open' in message
        assert '1 schema failure(s)' in message
        assert 'schema: transfers[2]: unreadable date' in message

    def test_abort_message_stays_bare_when_the_circuit_is_closed(
        self, scraper, monkeypatch,
    ):
        import scrapers.transfermarkt.scraper as tm
        monkeypatch.setattr(tm, '_MAX_CONSECUTIVE_FAILURES', 3)
        monkeypatch.setattr(tm, '_MIN_SUCCESS_RATIO', 0)
        monkeypatch.setattr(
            scraper, '_fetch_json',
            lambda url, label='json', context=None: None,
        )

        with pytest.raises(ConsecutiveFailureError) as excinfo:
            scraper.read_transfers(
                league='ENG-Premier League', season=2025,
                player_ids=['1', '2', '3', '4'],
            )

        assert 'parser circuit' not in str(excinfo.value)

    def test_counter_reset_prevents_raise(self, scraper, monkeypatch):
        # 2 failures then a success, repeated — the counter never reaches
        # the cap of 3, so no raise and the frame materialises.
        # _MIN_SUCCESS_RATIO is disabled: this scenario (ratio 1/3) now
        # trips PartialScrapeError (#484), tested separately — here we
        # isolate the counter-reset behaviour of the consecutive cap.
        import scrapers.transfermarkt.scraper as tm
        monkeypatch.setattr(tm, '_MAX_CONSECUTIVE_FAILURES', 3)
        monkeypatch.setattr(tm, '_MIN_SUCCESS_RATIO', 0)
        responses = iter([None, None, {'list': [{'x': 1, 'y': 100}]}] * 3)
        monkeypatch.setattr(
            scraper, '_fetch_json',
            lambda url, label='json', context=None: next(responses),
        )
        monkeypatch.setattr(tm, '_parse_mv_history', lambda payload, player_id: [
            {
                'player_id': player_id,
                'mv_date': date(2025, 1, 1),
                'value_eur': 100,
            },
        ])
        df = scraper.read_market_value_history(
            league='ENG-Premier League', season=2025,
            player_ids=[str(i) for i in range(9)],
        )
        assert not df.empty
        assert df['player_id'].nunique() == 3  # every 3rd fetch succeeded


# ---------------------------------------------------------------------------
# In-run success-ratio → raise on partial scrape (#484)
#
# Intermittent failures (e.g. every 2nd player fails) reset the consecutive
# counter and never trip the #457 cap, yet still return a half-empty frame
# that the runner would save with replace_partitions. A run whose
# success/attempted ratio falls below _MIN_SUCCESS_RATIO must raise instead.
# ---------------------------------------------------------------------------

class TestPartialScrapeRatio:
    @pytest.fixture
    def scraper(self):
        return TransfermarktScraper(
            leagues=['ENG-Premier League'], seasons=[2025],
        )

    def _patch_players_pipeline(self, monkeypatch, scraper, squad_responses):
        # One club per response; a None response = failed squad-page fetch.
        # Each fetched squad yields one player keyed by the club id.
        import scrapers.transfermarkt.scraper as tm
        monkeypatch.setattr(tm, '_parse_club_listing', lambda html: [
            {'club_id': str(i), 'club_slug': f'club-{i}', 'club_name': f'C{i}'}
            for i in range(len(squad_responses))
        ])
        monkeypatch.setattr(tm, '_parse_squad_page', lambda html, club_id: [
            {'player_id': f'p{club_id}', 'player_slug': f'player-{club_id}',
             'name': f'P{club_id}', 'club_id': club_id,
             'market_value_eur': None},
        ])
        responses = iter(squad_responses)
        monkeypatch.setattr(
            scraper, '_fetch_html',
            lambda url, label='html', context=None:
                next(responses) if label == 'squad' else '<html/>',
        )

    def test_read_players_raises_on_low_squad_success_ratio(
        self, scraper, monkeypatch,
    ):
        # alternating squad failures: ratio 0.5 < 0.9
        self._patch_players_pipeline(
            monkeypatch, scraper, [None, '<html/>'] * 5,
        )
        with pytest.raises(PartialScrapeError, match='squad pages'):
            scraper.read_players(league='ENG-Premier League', season=2025)

    def test_read_players_passes_on_high_squad_success_ratio(
        self, scraper, monkeypatch,
    ):
        # 1 failure of 10 → ratio 0.9, exactly at threshold → no raise
        self._patch_players_pipeline(
            monkeypatch, scraper, [None] + ['<html/>'] * 9,
        )
        df = scraper.read_players(league='ENG-Premier League', season=2025)
        assert df['player_id'].nunique() == 9

    _EMPTY_ROSTER_HTML = (
        '<html><h1 class="data-header__headline-wrapper">FC Lienden</h1>'
        '<div>No data available</div></html>'
    )

    @staticmethod
    def _populated_squad_html(club_id: str) -> str:
        return (
            '<html><h1 class="data-header__headline-wrapper">C</h1>'
            '<table class="items"><tbody><tr><td>1</td>'
            f'<td class="hauptlink"><a href="/p-{club_id}/profil/spieler/'
            f'{club_id}">P{club_id}</a></td></tr></tbody></table></html>'
        )

    def _patch_real_parser_pipeline(
        self, monkeypatch, scraper, squad_pages, bronze_club_ids=(),
    ):
        # Listing and transport are faked; the squad parser, the empty-roster
        # detector and the fetch validator run for real (#1397).
        import scrapers.transfermarkt.scraper as tm
        monkeypatch.setattr(tm, '_parse_club_listing', lambda html: [
            {'club_id': str(i), 'club_slug': f'club-{i}', 'club_name': f'C{i}'}
            for i in range(len(squad_pages))
        ])
        pages = iter(squad_pages)
        monkeypatch.setattr(
            scraper, '_fetch_html',
            lambda url, label='html', context=None:
                next(pages) if label == 'squad' else '<html/>',
        )
        monkeypatch.setattr(
            scraper, '_bronze_club_has_roster',
            lambda league, season, club_id: str(club_id) in bronze_club_ids,
        )

    def test_empty_roster_clubs_count_as_success(self, scraper, monkeypatch):
        # Dissolved amateur clubs (FC Lienden 2011/12): a valid club page with
        # no squad table is data truth, not a failed fetch — 2 of 10 empty
        # must not trip the 0.9 ratio (#936 daily-red on TM-511).
        self._patch_real_parser_pipeline(
            monkeypatch, scraper,
            [self._EMPTY_ROSTER_HTML] * 2
            + [self._populated_squad_html(str(i)) for i in range(2, 10)],
        )
        df = scraper.read_players(league='ENG-Premier League', season=2025)
        assert df['player_id'].nunique() == 8
        capture = scraper.get_scope_capture() or {}
        # the closed manifest field set must stay intact; empty clubs are 'ok'
        assert 'empty_squad_club_ids' not in capture
        statuses = capture.get('endpoint_status_by_team') or {}
        assert statuses.get('0') == 'ok' and statuses.get('1') == 'ok'
        assert {'0', '1'} <= set(capture.get('observed_team_ids') or [])
        # the empty roster is recorded as an authoritative empty fetch, not OK/0 rows
        assert scraper._fetch_records['squad']['0'].status == (
            FetchStatus.AUTHORITATIVE_EMPTY
        )
        # the fetch validator must accept the same page instead of burning
        # six attempts on 'missing table.items'
        validator = scraper._endpoint_validator('squad', False)
        assert validator(self._EMPTY_ROSTER_HTML) is None

    def test_empty_roster_page_is_parsed_empty_and_detected(self):
        from bs4 import BeautifulSoup

        from scrapers.transfermarkt.scraper import (
            _parse_squad_page,
            _squad_page_is_empty_roster,
        )

        assert _parse_squad_page(self._EMPTY_ROSTER_HTML, club_id='511') == []
        assert _squad_page_is_empty_roster(
            BeautifulSoup(self._EMPTY_ROSTER_HTML, 'html.parser'),
        )
        # a table.items whose body holds only the one-cell "no entries" row
        empty_table = (
            '<html><h1 class="data-header__headline-wrapper">X</h1>'
            '<table class="items"><tbody><tr><td colspan="9">No entries'
            '</td></tr></tbody></table></html>'
        )
        assert _parse_squad_page(empty_table, club_id='511') == []
        assert _squad_page_is_empty_roster(
            BeautifulSoup(empty_table, 'html.parser'),
        )

    def test_empty_roster_detector_requires_club_header(self):
        from bs4 import BeautifulSoup

        from scrapers.transfermarkt.scraper import _squad_page_is_empty_roster

        # an interstitial/error page without the club header is not "empty"
        assert not _squad_page_is_empty_roster(
            BeautifulSoup('<html>blocked</html>', 'html.parser'),
        )

    def test_squad_rows_without_parsable_links_stay_schema_error(
        self, scraper, monkeypatch,
    ):
        # Link-format drift: the table still has data rows, the parser
        # returns [] — that must not be mistaken for an empty roster.
        from bs4 import BeautifulSoup

        from scrapers.transfermarkt.scraper import _squad_page_is_empty_roster

        drifted = (
            '<html><h1 class="data-header__headline-wrapper">X</h1>'
            '<table class="items"><tbody><tr><td>1</td>'
            '<td class="hauptlink"><a href="/x/profile/player/1">A</a></td>'
            '</tr></tbody></table></html>'
        )
        assert not _squad_page_is_empty_roster(
            BeautifulSoup(drifted, 'html.parser'),
        )
        assert scraper._endpoint_validator('squad', False)(drifted) == (
            'squad has no player links'
        )
        self._patch_real_parser_pipeline(
            monkeypatch, scraper,
            [drifted] + [self._populated_squad_html(str(i)) for i in range(1, 10)],
        )
        scraper.read_players(league='ENG-Premier League', season=2025)
        capture = scraper.get_scope_capture() or {}
        assert capture['endpoint_status_by_team']['0'] == 'schema_error'
        assert scraper._fetch_records['squad']['0'].status == (
            FetchStatus.SCHEMA_ERROR
        )

    def test_sidebar_player_links_do_not_block_empty_roster(self, scraper):
        # Sidebar widgets on an empty club page may link players; the verdict
        # is bound to the squad container, not to the whole page.
        from bs4 import BeautifulSoup

        from scrapers.transfermarkt.scraper import _squad_page_is_empty_roster

        page = (
            '<html><h1 class="data-header__headline-wrapper">FC Lienden</h1>'
            '<div class="box"><a href="/a/profil/spieler/1">A</a></div></html>'
        )
        assert _squad_page_is_empty_roster(BeautifulSoup(page, 'html.parser'))
        assert scraper._endpoint_validator('squad', False)(page) is None

    def test_club_with_bronze_roster_cannot_turn_empty(
        self, scraper, monkeypatch,
    ):
        # A club that already has squad rows in Bronze must not silently
        # become empty: replace_partitions would drop its committed rows.
        self._patch_real_parser_pipeline(
            monkeypatch, scraper,
            [self._EMPTY_ROSTER_HTML]
            + [self._populated_squad_html(str(i)) for i in range(1, 10)],
            bronze_club_ids={'0'},
        )
        scraper.read_players(league='ENG-Premier League', season=2025)
        capture = scraper.get_scope_capture() or {}
        assert capture['endpoint_status_by_team']['0'] == 'schema_error'
        assert '0' not in capture['observed_team_ids']
        assert scraper._fetch_records['squad']['0'].status == (
            FetchStatus.SCHEMA_ERROR
        )

    def test_read_mv_history_raises_on_low_success_ratio(
        self, scraper, monkeypatch,
    ):
        import scrapers.transfermarkt.scraper as tm
        responses = iter([None, {'list': [{'x': 1, 'y': 100}]}] * 5)
        monkeypatch.setattr(
            scraper, '_fetch_json',
            lambda url, label='json', context=None: next(responses),
        )
        monkeypatch.setattr(tm, '_parse_mv_history', lambda payload, player_id: [
            {
                'player_id': player_id,
                'mv_date': date(2025, 1, 1),
                'value_eur': 100,
            },
        ])
        with pytest.raises(PartialScrapeError, match='market_value_points'):
            scraper.read_market_value_history(
                league='ENG-Premier League', season=2025,
                player_ids=[str(i) for i in range(10)],
            )

    def test_read_transfers_raises_on_low_success_ratio(
        self, scraper, monkeypatch,
    ):
        import scrapers.transfermarkt.scraper as tm
        responses = iter([None, {'transfers': [{
            'id': 'x',
            'date': 'Jul 1, 2025',
            'season': '25/26',
            'from': {'clubName': 'A'},
            'to': {'clubName': 'B'},
        }]}] * 5)
        monkeypatch.setattr(
            scraper, '_fetch_json',
            lambda url, label='json', context=None: next(responses),
        )
        monkeypatch.setattr(tm, '_parse_transfers', lambda payload, player_id: [
            {
                'transfer_id': f't-{player_id}',
                'player_id': player_id,
                'fee_eur': 100,
            },
        ])
        with pytest.raises(PartialScrapeError, match='transfer_events'):
            scraper.read_transfers(
                league='ENG-Premier League', season=2025,
                player_ids=[str(i) for i in range(10)],
            )

    def test_total_failure_still_returns_empty_frame(
        self, scraper, monkeypatch,
    ):
        # 0 successes → empty frame → graceful TM_FALLBACK path (exit 2 in
        # the runner), NOT PartialScrapeError: nothing gets saved anyway.
        monkeypatch.setattr(
            scraper, '_fetch_json',
            lambda url, label='json', context=None: None,
        )
        df = scraper.read_market_value_history(
            league='ENG-Premier League', season=2025,
            player_ids=['1', '2', '3'],
        )
        assert df.empty


# ---------------------------------------------------------------------------
# current_club_name must agree with current_club_id (#800)
#
# current_club_id is always the season squad club. The name must come from the
# same squad — NOT the player's scrape-time profile club. A player who later
# transferred away (Ederson: 281 Man City in 2018 → Fenerbahçe by 2025) would
# otherwise get id=281 but name='Fenerbahçe' — id and name about different clubs.
# ---------------------------------------------------------------------------

class TestReadPlayersCurrentClub:
    @pytest.fixture
    def scraper(self):
        return TransfermarktScraper(
            leagues=['ENG-Premier League'], seasons=[2018],
        )

    def test_current_club_name_comes_from_season_squad(
        self, scraper, monkeypatch,
    ):
        import scrapers.transfermarkt.scraper as tm
        monkeypatch.setattr(tm, '_parse_club_listing', lambda html: [
            {'club_id': '281', 'club_slug': 'manchester-city',
             'club_name': 'Man City'},
        ])
        monkeypatch.setattr(tm, '_parse_squad_page', lambda html, club_id: [
            {'player_id': '238223', 'player_slug': 'ederson',
             'name': 'Ederson', 'club_id': club_id, 'market_value_eur': None},
        ])
        monkeypatch.setattr(
            scraper, '_fetch_html',
            lambda url, label='html', context=None: '<html/>',
        )

        df = scraper.read_players(league='ENG-Premier League', season=2018)

        assert len(df) == 1
        row = df.iloc[0]
        assert row['current_club_id'] == '281'
        # Name must agree with the id → season squad club (#800).
        assert row['current_club_name'] == 'Man City'


# ---------------------------------------------------------------------------
# Contract observations are source-faithful
#
# Carry-forward belongs in a deterministic Silver model, not in the scraper:
# a missing current observation must not be silently rewritten from old Bronze.
# ---------------------------------------------------------------------------

class TestReadPlayersContractObservations:
    @pytest.fixture
    def scraper(self):
        return TransfermarktScraper(
            leagues=['ENG-Premier League'], seasons=[2025],
        )

    def _patch_pipeline(self, monkeypatch, scraper, squad_rows):
        import scrapers.transfermarkt.scraper as tm
        monkeypatch.setattr(tm, '_parse_club_listing', lambda html: [
            {'club_id': '11', 'club_slug': 'fc-arsenal', 'club_name': 'Arsenal'},
        ])
        monkeypatch.setattr(
            tm, '_parse_squad_page', lambda html, club_id: squad_rows,
        )
        monkeypatch.setattr(
            scraper, '_fetch_html',
            lambda url, label='html', context=None: '<html/>',
        )

    def test_missing_contract_stays_missing(self, scraper, monkeypatch):
        self._patch_pipeline(monkeypatch, scraper, [
            {'player_id': '1', 'player_slug': 'a', 'name': 'A',
             'club_id': '11', 'market_value_eur': None,
             'contract_until': None},
            {'player_id': '2', 'player_slug': 'b', 'name': 'B',
             'club_id': '11', 'market_value_eur': None,
             'contract_until': None},
        ])
        df = scraper.read_players(league='ENG-Premier League', season=2025)
        by_id = df.set_index('player_id')
        assert by_id.loc['1', 'contract_until'] is None
        assert by_id.loc['2', 'contract_until'] is None

    def test_scraped_contract_is_preserved(self, scraper, monkeypatch):
        self._patch_pipeline(monkeypatch, scraper, [
            {'player_id': '1', 'player_slug': 'a', 'name': 'A',
             'club_id': '11', 'market_value_eur': None,
             'contract_until': date(2030, 6, 30)},
        ])
        df = scraper.read_players(league='ENG-Premier League', season=2025)
        assert df.iloc[0]['contract_until'] == date(2030, 6, 30)

    def test_scraper_has_no_contract_cache_resolver(self, scraper):
        assert not hasattr(scraper, '_resolve_contracts_from_bronze')


# ---------------------------------------------------------------------------
# Coach-bio reuse from bronze (proxy-traffic fix)
#
# Coach bios (dob/nationality) are immutable — a profile materialised by any
# earlier run must be reused instead of re-fetched, so a weekly run downloads
# profiles only for genuinely new appointments.
# ---------------------------------------------------------------------------

class TestReadCoachesBronzeReuse:
    @pytest.fixture
    def scraper(self):
        return TransfermarktScraper(
            leagues=['ENG-Premier League'], seasons=[2025],
        )

    def test_known_coach_skips_profile_fetch(self, scraper, monkeypatch):
        import scrapers.transfermarkt.scraper as tm
        monkeypatch.setattr(tm, '_parse_club_listing', lambda html: [
            {'club_id': '11', 'club_slug': 'fc-arsenal', 'club_name': 'Arsenal'},
        ])
        monkeypatch.setattr(tm, '_parse_coach_history', lambda html, club_id: [
            {'coach_id': '100', 'coach_slug': 'known-coach', 'name': 'Known',
             'role': 'Manager', 'club_id': club_id},
            {'coach_id': '200', 'coach_slug': 'new-coach', 'name': 'New',
             'role': 'Manager', 'club_id': club_id},
        ])
        monkeypatch.setattr(
            tm, '_stint_overlaps_season', lambda stint, s, e: True,
        )
        monkeypatch.setattr(
            scraper, '_resolve_coach_bios_from_bronze',
            lambda: {'100': {'name': 'Known Coach',
                             'dob': date(1971, 1, 18),
                             'nationality': 'Spain'}},
        )
        monkeypatch.setattr(
            tm, '_parse_coach_profile',
            lambda payload, coach_id: {'name': 'New Coach',
                                       'dob': date(1980, 2, 2),
                                       'nationality': 'Italy'},
        )
        fetched = []

        def _fake_fetch(url, label='html', context=None):
            fetched.append(label)
            return '<html/>'

        monkeypatch.setattr(scraper, '_fetch_html', _fake_fetch)

        df = scraper.read_coaches(league='ENG-Premier League', season=2025)

        # Only the unknown coach costs a profile request.
        assert fetched.count('coach_profile') == 1
        by_id = df.set_index('coach_id')
        assert by_id.loc['100', 'name'] == 'Known Coach'
        assert by_id.loc['100', 'nationality'] == 'Spain'
        assert by_id.loc['200', 'name'] == 'New Coach'
        assert by_id.loc['200', 'dob'] == date(1980, 2, 2)


# ---------------------------------------------------------------------------
# Shared Trino DB-API stubs for bronze-lookup tests
# ---------------------------------------------------------------------------

class _StubCursor:
    def __init__(self, rows):
        self._rows = rows
        self.executed = []

    def execute(self, sql, params=None):
        self.executed.append((sql, params))

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return self._rows


def _stub_trino_modules(cursor):
    """sys.modules stubs for the lazy ``import trino`` inside the scraper."""
    conn = MagicMock()
    conn.cursor.return_value = cursor
    stub_trino = MagicMock()
    stub_trino.dbapi.connect.return_value = conn
    return {'trino': stub_trino, 'trino.auth': stub_trino.auth}


# ---------------------------------------------------------------------------
# Deterministic LIMIT subset in the bronze roster resolver
# ---------------------------------------------------------------------------

class TestResolverDeterministicLimit:
    @pytest.fixture
    def scraper(self):
        return TransfermarktScraper(
            leagues=['ENG-Premier League'], seasons=[2025],
        )

    def test_limit_window_orders_numeric_in_python(self, scraper):
        # player_id is varchar; lexicographic order would pick the same ~100
        # ids on '1'/'2' forever (#620). Sort numerically in Python and slice
        # the window — the SQL itself carries no ORDER BY / LIMIT.
        from unittest.mock import patch
        import sys

        cursor = _StubCursor([('10',), ('2',), ('100',), ('3',)])
        with patch.dict(sys.modules, _stub_trino_modules(cursor)):
            ids = scraper._resolve_player_ids_from_bronze(
                'ENG-Premier League', '2526', limit=2,
            )
        assert ids == ['2', '3']  # numeric order [2,3,10,100], window [0:2]
        sql, _ = cursor.executed[0]
        assert 'transfermarkt_squad_memberships' in sql
        assert 'ORDER BY' not in sql
        assert 'LIMIT' not in sql

    def test_no_limit_returns_full_numeric_sorted(self, scraper):
        from unittest.mock import patch
        import sys

        cursor = _StubCursor([('10',), ('2',), ('1',)])
        with patch.dict(sys.modules, _stub_trino_modules(cursor)):
            ids = scraper._resolve_player_ids_from_bronze(
                'ENG-Premier League', '2526',
            )
        assert ids == ['1', '2', '10']
        sql, _ = cursor.executed[0]
        assert 'ORDER BY' not in sql
        assert 'LIMIT' not in sql

    def test_window_offset_rotates(self, scraper):
        # 250-player roster, limit=100 → 3 windows tile the roster, the last
        # wrapping around. Stub rows are reversed to prove Python sorts them.
        from unittest.mock import patch
        import sys

        rows = [(str(i),) for i in range(250, 0, -1)]
        sorted_ids = [str(i) for i in range(1, 251)]

        def _resolve(offset):
            cursor = _StubCursor(list(rows))
            with patch.dict(sys.modules, _stub_trino_modules(cursor)):
                return scraper._resolve_player_ids_from_bronze(
                    'ENG-Premier League', '2526', limit=100, window_offset=offset,
                )

        assert _resolve(0) == sorted_ids[0:100]
        assert _resolve(1) == sorted_ids[100:200]
        # offset 2 → start=(2*100)%250=200 → tail [200:250] + wrap head [0:50]
        assert _resolve(2) == sorted_ids[200:250] + sorted_ids[0:50]

    def test_window_smaller_than_limit_returns_all(self, scraper):
        from unittest.mock import patch
        import sys

        rows = [(str(i),) for i in range(50, 0, -1)]
        cursor = _StubCursor(rows)
        with patch.dict(sys.modules, _stub_trino_modules(cursor)):
            ids = scraper._resolve_player_ids_from_bronze(
                'ENG-Premier League', '2526', limit=100, window_offset=3,
            )
        assert ids == [str(i) for i in range(1, 51)]

    def test_native_missing_table_falls_back_to_legacy(self, scraper, monkeypatch):
        class Cursor(_StubCursor):
            def execute(self, sql, params=None):
                self.executed.append((sql, params))
                if 'squad_memberships' in sql:
                    raise RuntimeError('TABLE_NOT_FOUND')

        cursor = Cursor([('2',), ('1',)])
        connection = MagicMock()
        connection.cursor.return_value = cursor
        monkeypatch.setattr(scraper, '_bronze_connection', lambda: connection)

        ids = scraper._resolve_player_ids_from_bronze(
            'ENG-Premier League', '2526',
        )

        assert ids == ['1', '2']
        assert 'squad_memberships' in cursor.executed[0][0]
        assert 'transfermarkt_players' in cursor.executed[1][0]

    def test_non_missing_native_error_raises_instead_of_false_empty(
        self, scraper, monkeypatch,
    ):
        connection = MagicMock()
        connection.cursor.return_value.execute.side_effect = RuntimeError(
            'Trino unavailable',
        )
        monkeypatch.setattr(scraper, '_bronze_connection', lambda: connection)

        with pytest.raises(TransfermarktError, match='roster lookup failed'):
            scraper._resolve_player_ids_from_bronze(
                'ENG-Premier League', '2526',
            )


# ---------------------------------------------------------------------------
# Coach parsers (issue #434)
# ---------------------------------------------------------------------------

def _coach_profile_html(name: str, dob: str, nat: str) -> str:
    return (
        '<html><body>'
        f'<h1 class="data-header__headline-wrapper">{name}</h1>'
        f'<span itemprop="birthDate">{dob}</span>'
        f'<span itemprop="nationality">{nat}</span>'
        '</body></html>'
    )


class TestParseCoachProfile:
    def test_extracts_dob_nationality(self):
        import datetime

        html = _coach_profile_html('Pep Guardiola', 'Jan 18, 1971 (55)', 'Spain')
        bio = _parse_coach_profile(html, coach_id='5672')
        assert bio['coach_id'] == '5672'
        assert bio['name'] == 'Pep Guardiola'
        assert bio['dob'] == datetime.date(1971, 1, 18)
        assert bio['nationality'] == 'Spain'

    def test_missing_h1_returns_none(self):
        assert _parse_coach_profile('<html><body>x</body></html>', coach_id='1') is None

    def test_missing_bio_fields_degrade_to_none(self):
        html = (
            '<html><body><h1 class="data-header__headline-wrapper">Joe Coach</h1>'
            '</body></html>'
        )
        bio = _parse_coach_profile(html, coach_id='9')
        assert bio['name'] == 'Joe Coach'
        assert bio['dob'] is None
        assert bio['nationality'] is None


# ---------------------------------------------------------------------------
# Trainer-history parser + season window (issue #619)
# ---------------------------------------------------------------------------

def _history_row(slug, cid, name, appointed, left, dob='Jan 1, 1970'):
    """Mirror one live mitarbeiterhistorie "Detailed view" row (issue #793).

    Column 0 is an ``inline-table`` carrying a portrait link (SAME trainer href,
    NO text) THEN the name link, with the date of birth below. Then: Nat. (flag,
    no text) · Appointed · End · Time-in-post · Matches. The portrait-link-first
    + DOB-in-name-cell shape is exactly what silently emptied the table before
    #793, so the fixture must reproduce it (the old fixture assumed a flat
    name-link-first row and never failed against the real layout).
    """
    return (
        '<tr>'
        '<td>'
        '<table class="inline-table"><tr>'
        f'<td rowspan="2"><a href="/{slug}/profil/trainer/{cid}">'
        '<img src="portrait.png"/></a></td>'
        f'<td><a href="/{slug}/profil/trainer/{cid}">{name}</a></td>'
        '</tr>'
        f'<tr><td>{dob}</td></tr></table>'
        '</td>'
        '<td class="zentriert"><img title="England"/></td>'
        f'<td class="zentriert">{appointed}</td>'
        f'<td class="zentriert">{left}</td>'
        '<td class="zentriert">02 years 1 month</td>'
        '<td class="zentriert">80</td>'
        '</tr>'
    )


def _history_html(rows: str) -> str:
    return (
        '<html><body>'
        '<table class="items">'
        '<thead><tr>'
        '<th>Name/Date of birth</th><th>Nat.</th><th>Appointed</th>'
        '<th>End of time in post</th><th>Time in post</th><th>Matches</th>'
        '</tr></thead>'
        f'<tbody>{rows}</tbody>'
        '</table>'
        '</body></html>'
    )


# A club with nobody on record serves its normal staff page: club headline,
# some chrome table, no stint table and no trainer anchor anywhere (#1051,
# live shape taken from Stade Mouscronnois / 2de Nationale FFA).
_EMPTY_STAFF_PAGE = (
    '<html><body>'
    '<h1 class="data-header__headline-wrapper">Stade Mouscronnois</h1>'
    '<table class="auflistung"><tr><td>Squad size</td><td>21</td></tr></table>'
    '</body></html>'
)


class TestEmptyCoachHistoryPage:
    def test_club_with_nobody_on_record_is_data_not_drift(self):
        assert _coach_history_page_is_empty(_EMPTY_STAFF_PAGE) is True

    def test_a_trainer_anchor_without_the_table_is_still_drift(self):
        # A drifted layout leaves the parser something to trip on; that must
        # keep failing loudly.
        drifted = _EMPTY_STAFF_PAGE.replace(
            '</body>',
            '<a href="/some-coach/profil/trainer/42">Coach</a></body>',
        )

        assert _coach_history_page_is_empty(drifted) is False

    def test_a_page_without_the_club_headline_is_still_drift(self):
        broken = _EMPTY_STAFF_PAGE.replace(
            '<h1 class="data-header__headline-wrapper">Stade Mouscronnois</h1>',
            '',
        )

        assert _coach_history_page_is_empty(broken) is False

    def test_fetch_validator_accepts_the_empty_staff_page(self):
        validate = TransfermarktScraper._endpoint_validator(
            'coach_history', as_json=False,
        )

        assert validate(_EMPTY_STAFF_PAGE) is None
        assert validate('<html><body><p>nope</p></body></html>') == (
            'missing table.items'
        )

    def test_empty_staff_page_counts_as_covered(self, monkeypatch):
        # Before #1051 this club was a schema error, so one amateur side out of
        # two dragged the scope to 1/2 and raised PartialScrapeError.
        import scrapers.transfermarkt.scraper as tm

        scraper = TransfermarktScraper()
        memberships = pd.DataFrame([
            {'club_id': '1', 'club_slug': 'a', 'club_name': 'A'},
            {'club_id': '2', 'club_slug': 'b', 'club_name': 'B'},
        ])
        staffed = _history_html(_history_row(
            'coach-one', '10', 'Coach One', 'Jul 1, 2025', '-',
        ))
        monkeypatch.setattr(tm, '_parse_coach_profile', lambda html, cid: {
            'coach_id': cid, 'name': 'Coach Full',
            'dob': date(1970, 1, 1), 'nationality': 'Belgium',
        })
        monkeypatch.setattr(
            scraper, '_resolve_coach_bios_from_bronze',
            MagicMock(side_effect=AssertionError('must not query Trino')),
        )
        monkeypatch.setattr(
            scraper, '_fetch_html',
            lambda url, label='html', context=None: (
                _EMPTY_STAFF_PAGE
                if label == 'coach_history' and '/verein/2/' in url
                else staffed
            ),
        )

        bundle = scraper.read_coach_data(
            'ENG-Premier League', 2025,
            memberships=memberships,
            coach_profile_cache={},
        )

        # No PartialScrapeError: the empty club counts towards coverage.
        outcomes = scraper.get_fetch_outcomes()['coach_history']
        assert outcomes['2']['status'] == 'authoritative_empty'
        # The staffed club still produced its stint; the empty one produced none.
        assert len(bundle['stints']) == 1


class TestParseCoachHistory:
    def test_extracts_every_manager_with_dates(self):
        import datetime

        rows = (
            # incumbent (open-ended '-' end) + a mid-season caretaker spell
            _history_row('regis-le-bris', '39286', 'Le Bris, Régis',
                         'Jul 1, 2025', '-', dob='Mar 8, 1976')
            + _history_row('mike-dodds', '88888', 'Mike Dodds',
                           'Jan 10, 2025', 'Jun 30, 2025', dob='Sep 1, 1990')
        )
        out = _parse_coach_history(_history_html(rows), club_id='289')
        assert len(out) == 2, out
        by_id = {r['coach_id']: r for r in out}

        bris = by_id['39286']
        assert bris['coach_slug'] == 'regis-le-bris'
        # The name link, NOT the empty portrait link, supplies the name.
        assert bris['name'] == 'Le Bris, Régis'
        assert bris['appointed_date'] == datetime.date(2025, 7, 1)
        assert bris['left_date'] is None  # '-' → incumbent, open-ended
        assert bris['club_id'] == '289'

        # The caretaker spell is still CAPTURED as its own stint (the coverage
        # gap #619 closed); the detailed view has no role column, so it is not
        # role-labelled — every entry defaults to 'Manager'.
        dodds = by_id['88888']
        assert dodds['role'] == 'Manager'
        assert dodds['appointed_date'] == datetime.date(2025, 1, 10)
        assert dodds['left_date'] == datetime.date(2025, 6, 30)

    def test_portrait_link_first_still_extracts_coach(self):
        # Regression for #793: each row's FIRST trainer link is the empty
        # portrait <img> link; picking it gave a blank name and dropped every
        # coach. The name link (2nd, with text) must be used instead.
        row = _history_row('pep', '5672', 'Pep Guardiola', 'Jul 1, 2016', '-')
        out = _parse_coach_history(_history_html(row), club_id='281')
        assert len(out) == 1, out
        assert out[0]['name'] == 'Pep Guardiola'
        assert out[0]['coach_id'] == '5672'

    def test_dob_in_name_cell_not_read_as_appointed(self):
        # Regression for #793: the Name column also carries the DOB. Reading
        # dates from every descendant <td> mistook the DOB for the appointed
        # date — appointed must come from the Appointed column.
        import datetime
        row = _history_row('x', '7', 'X Coach', 'Aug 1, 2024', '-',
                           dob='Jan 18, 1971')
        out = _parse_coach_history(_history_html(row), club_id='9')
        assert out[0]['appointed_date'] == datetime.date(2024, 8, 1)
        assert out[0]['left_date'] is None

    def test_skips_rows_without_trainer_link(self):
        # A player link (spieler, not trainer) and a plain row must be ignored.
        noise = (
            '<tr><td class="hauptlink">'
            '<a href="/some-player/profil/spieler/12345">Some Player</a></td>'
            '<td>Jan 1, 2025</td></tr>'
            '<tr><td>section header</td></tr>'
        )
        out = _parse_coach_history(_history_html(noise), club_id='1')
        assert out == []

    def test_dedups_identical_stint(self):
        rows = (
            _history_row('pep', '5672', 'Pep Guardiola', 'Jul 1, 2016', '-')
            + _history_row('pep', '5672', 'Pep Guardiola', 'Jul 1, 2016', '-')
        )
        out = _parse_coach_history(_history_html(rows), club_id='281')
        assert len(out) == 1, out

    def test_role_defaults_to_manager(self):
        # The detailed view has no role/function column → always 'Manager'.
        row = _history_row('x', '7', 'X Coach', 'Aug 1, 2024', '-')
        out = _parse_coach_history(_history_html(row), club_id='9')
        assert out[0]['role'] == 'Manager'

    def test_garbage_input(self):
        assert _parse_coach_history('', club_id='1') == []
        assert _parse_coach_history('<not-html>', club_id='1') == []


class TestSeasonWindow:
    def test_apl_season_bounds(self):
        import datetime

        start, end = _season_window(2025, SeasonFormat.SPLIT_YEAR)
        assert start == datetime.date(2025, 7, 1)
        assert end == datetime.date(2026, 6, 30)


class TestStintOverlapsSeason:
    def _win(self):
        return _season_window(
            2025, SeasonFormat.SPLIT_YEAR,
        )  # (2025-07-01, 2026-06-30)

    def test_incumbent_appointed_before_window_kept(self):
        import datetime
        s, e = self._win()
        stint = {'appointed_date': datetime.date(2024, 7, 1), 'left_date': None}
        assert _stint_overlaps_season(stint, s, e) is True

    def test_mid_season_caretaker_kept(self):
        import datetime
        s, e = self._win()
        stint = {
            'appointed_date': datetime.date(2025, 11, 1),
            'left_date': datetime.date(2025, 11, 20),
        }
        assert _stint_overlaps_season(stint, s, e) is True

    def test_old_stint_dropped(self):
        import datetime
        s, e = self._win()
        stint = {
            'appointed_date': datetime.date(2017, 1, 1),
            'left_date': datetime.date(2019, 5, 1),
        }
        assert _stint_overlaps_season(stint, s, e) is False

    def test_future_stint_dropped(self):
        import datetime
        s, e = self._win()
        stint = {'appointed_date': datetime.date(2027, 1, 1), 'left_date': None}
        assert _stint_overlaps_season(stint, s, e) is False

    def test_fully_undated_stint_fails_closed(self):
        s, e = self._win()
        assert _stint_overlaps_season(
            {'appointed_date': None, 'left_date': None}, s, e
        ) is False


# ---------------------------------------------------------------------------
# Native Bronze contracts and pure dual-write projections
# ---------------------------------------------------------------------------

class TestNativeSquadContracts:
    def test_multi_club_player_keeps_both_memberships_and_legacy_rows(
        self, monkeypatch,
    ):
        import scrapers.transfermarkt.scraper as tm

        scraper = TransfermarktScraper()
        clubs = [
            {'club_id': '11', 'club_slug': 'arsenal', 'club_name': 'Arsenal'},
            {'club_id': '281', 'club_slug': 'man-city', 'club_name': 'Man City'},
        ]
        monkeypatch.setattr(tm, '_parse_club_listing', lambda html: clubs)
        monkeypatch.setattr(tm, '_parse_squad_page', lambda html, club_id: [{
            'player_id': '7', 'player_slug': 'same-player', 'name': 'Same Player',
            'club_id': club_id, 'position': 'Midfield', 'market_value_eur': 10,
        }])
        monkeypatch.setattr(
            scraper, '_fetch_html',
            lambda url, label='html', context=None: '<html/>',
        )

        bundle = scraper.read_squad_data('ENG-Premier League', 2025)

        assert set(bundle) == {
            'memberships', 'attribute_observations',
            'contract_observations', 'legacy_players',
        }
        memberships = bundle['memberships']
        assert len(memberships) == 2
        assert set(memberships['club_id']) == {'11', '281'}
        assert set(memberships['club_slug']) == {'arsenal', 'man-city'}
        assert not memberships.duplicated(
            ['league', 'season', 'club_id', 'player_id']
        ).any()
        assert len(bundle['attribute_observations']) == 2
        assert len(bundle['legacy_players']) == 2

    def test_limit_stops_squad_traversal_immediately(self, monkeypatch):
        import scrapers.transfermarkt.scraper as tm

        scraper = TransfermarktScraper()
        monkeypatch.setattr(tm, '_parse_club_listing', lambda html: [
            {'club_id': str(idx), 'club_slug': f'club-{idx}', 'club_name': f'C{idx}'}
            for idx in range(5)
        ])
        monkeypatch.setattr(tm, '_parse_squad_page', lambda html, club_id: [{
            'player_id': club_id, 'player_slug': f'p-{club_id}',
            'name': f'P{club_id}', 'club_id': club_id,
        }])
        labels = []

        def _fetch(url, label='html', context=None):
            labels.append(label)
            return '<html/>'

        monkeypatch.setattr(scraper, '_fetch_html', _fetch)

        bundle = scraper.read_squad_data('ENG-Premier League', 2025, limit=1)

        assert labels == ['listing', 'squad']
        assert len(bundle['memberships']) == 1

    def test_zero_parsed_listing_is_typed_schema_error(self, monkeypatch):
        import scrapers.transfermarkt.scraper as tm

        scraper = TransfermarktScraper()
        monkeypatch.setattr(scraper, '_fetch_html', lambda *args, **kwargs: '<html/>')
        monkeypatch.setattr(tm, '_parse_club_listing', lambda html: [])

        bundle = scraper.read_squad_data('ENG-Premier League', 2025)

        assert bundle['memberships'].empty
        record = scraper.get_fetch_outcomes()['listing']['ENG-Premier League:2025']
        assert record['status'] == 'schema_error'


class TestNativeCareerFacts:
    def test_market_value_points_are_global_and_legacy_is_partitioned(
        self, monkeypatch,
    ):
        scraper = TransfermarktScraper()
        monkeypatch.setattr(scraper, '_fetch_json', lambda *args, **kwargs: {
            'list': [{
                'datum_mw': 'Jan 1, 2025', 'y': 1_000_000,
                'verein': 'Club', 'age': '20', 'mw': '€1m',
            }],
        })

        points = scraper.read_market_value_points(
            'ENG-Premier League', 2025, player_ids=['9'],
        )
        legacy = materialize_legacy_market_value_history(
            points, 'ENG-Premier League', 2025, SeasonFormat.SPLIT_YEAR,
        )

        assert len(points) == 1
        assert 'league' not in points.columns
        assert 'season' not in points.columns
        assert legacy.iloc[0]['league'] == 'ENG-Premier League'
        assert legacy.iloc[0]['season'] == '2526'

    def test_transfer_event_season_survives_requested_season_projection(
        self, monkeypatch,
    ):
        scraper = TransfermarktScraper()
        monkeypatch.setattr(scraper, '_fetch_json', lambda *args, **kwargs: {
            'transfers': [{
                'id': 'source-1', 'date': 'Jul 1, 2020', 'season': '20/21',
                'from': {'clubName': 'A', 'href': '/verein/1/'},
                'to': {'clubName': 'B', 'href': '/verein/2/'},
                'fee': '€1.00m', 'marketValue': '€2.00m',
                'upcoming': False,
            }],
        })

        events = scraper.read_transfer_events(
            'ENG-Premier League', 2025, player_ids=['9'],
        )
        legacy = materialize_legacy_transfers(
            events, 'ENG-Premier League', 2025, SeasonFormat.SPLIT_YEAR,
        )

        assert events.iloc[0]['event_season'] == '2021'
        assert 'season' not in events.columns
        assert 'league' not in events.columns
        assert legacy.iloc[0]['season'] == '2526'

    def test_transfer_ids_are_global_across_players(self):
        payload = {'transfers': [{
            'id': 'same-upstream-id', 'date': 'Jul 1, 2020', 'season': '20/21',
            'from': {'clubName': 'A', 'href': '/verein/1/'},
            'to': {'clubName': 'B', 'href': '/verein/2/'},
        }]}

        first = _parse_transfers(payload, '1')[0]['transfer_id']
        second = _parse_transfers(payload, '2')[0]['transfer_id']

        assert first != second
        assert first == _parse_transfers(payload, '1')[0]['transfer_id']

    def test_duplicate_player_ids_are_fetched_once(self, monkeypatch):
        scraper = TransfermarktScraper()
        calls = []

        def _fetch(url, label='json', context=None):
            calls.append(context['player_id'])
            return {'list': []}

        monkeypatch.setattr(scraper, '_fetch_json', _fetch)

        scraper.read_market_value_points(
            'ENG-Premier League', 2025, player_ids=['2', '1', '2', '1'],
        )

        assert calls == ['2', '1']

    def test_nonempty_source_that_parses_zero_is_schema_error(self, monkeypatch):
        import scrapers.transfermarkt.scraper as tm

        scraper = TransfermarktScraper()
        monkeypatch.setattr(scraper, '_fetch_json', lambda *args, **kwargs: {
            'list': [{'datum_mw': 'not-a-date'}],
        })
        # Keep the threshold from masking the typed record in this one-key run.
        monkeypatch.setattr(tm, '_MIN_SUCCESS_RATIO', 0)

        frame = scraper.read_market_value_points(
            'ENG-Premier League', 2025, player_ids=['3'],
        )

        assert frame.empty
        record = scraper.get_fetch_outcomes()['market_value_points']['3']
        assert record['status'] == 'schema_error'

    @pytest.mark.parametrize('entry,expected_error', [
        (
            {'datum_mw': 'not-a-date', 'x': 'not-an-epoch', 'y': 100},
            'no valid date',
        ),
        (
            {'datum_mw': 'Jan 1, 2025', 'y': 'unknown'},
            'y is not numeric',
        ),
    ])
    def test_mv_semantic_required_fields_fail_closed(
        self, monkeypatch, entry, expected_error,
    ):
        scraper = TransfermarktScraper()
        monkeypatch.setattr(
            scraper, '_fetch_json',
            lambda *args, **kwargs: {'list': [entry]},
        )

        frame = scraper.read_market_value_points(
            'ENG-Premier League', 2025, player_ids=['semantic-mv'],
        )

        assert frame.empty
        outcome = scraper.get_fetch_outcomes()[
            'market_value_points'
        ]['semantic-mv']
        assert outcome['status'] == 'schema_error'
        assert expected_error in outcome['error']

    def test_empty_transfer_object_is_schema_error(self, monkeypatch):
        scraper = TransfermarktScraper()
        monkeypatch.setattr(
            scraper, '_fetch_json',
            lambda *args, **kwargs: {'transfers': [{}]},
        )

        frame = scraper.read_transfer_events(
            'ENG-Premier League', 2025, player_ids=['semantic-transfer'],
        )

        assert frame.empty
        outcome = scraper.get_fetch_outcomes()[
            'transfer_events'
        ]['semantic-transfer']
        assert outcome['status'] == 'schema_error'
        assert 'event season/date' in outcome['error']

    def test_mv_partial_parser_20_source_to_1_is_schema_error(
        self, monkeypatch,
    ):
        import scrapers.transfermarkt.scraper as tm

        scraper = TransfermarktScraper()
        source = [
            {'datum_mw': f'Jan {day}, 2025', 'y': day}
            for day in range(1, 21)
        ]
        monkeypatch.setattr(
            scraper, '_fetch_json', lambda *args, **kwargs: {'list': source},
        )
        monkeypatch.setattr(tm, '_parse_mv_history', lambda payload, player_id: [{
            'player_id': player_id,
            'mv_date': date(2025, 1, 1),
            'value_eur': 1,
        }])

        frame = scraper.read_market_value_points(
            'ENG-Premier League', 2025, player_ids=['8'],
        )

        assert frame.empty
        outcome = scraper.get_fetch_outcomes()['market_value_points']['8']
        assert outcome['status'] == 'schema_error'
        assert '20 source rows produced 1 parsed rows' in outcome['error']

    def test_transfer_partial_parser_20_source_to_1_is_schema_error(
        self, monkeypatch,
    ):
        import scrapers.transfermarkt.scraper as tm

        scraper = TransfermarktScraper()
        source = [
            {
                'id': str(index),
                'date': 'Jul 1, 2025',
                'season': '25/26',
                'from': {'clubName': 'A'},
                'to': {'clubName': 'B'},
            }
            for index in range(20)
        ]
        monkeypatch.setattr(
            scraper, '_fetch_json',
            lambda *args, **kwargs: {'transfers': source},
        )
        monkeypatch.setattr(tm, '_parse_transfers', lambda payload, player_id: [{
            'transfer_id': 'one',
            'player_id': player_id,
            'event_season': '2526',
        }])

        frame = scraper.read_transfer_events(
            'ENG-Premier League', 2025, player_ids=['8'],
        )

        assert frame.empty
        outcome = scraper.get_fetch_outcomes()['transfer_events']['8']
        assert outcome['status'] == 'schema_error'
        assert '20 source rows produced 1 parsed rows' in outcome['error']


class TestNativeCoachContracts:
    def test_memberships_skip_listing_and_profile_is_fetched_once_per_coach(
        self, monkeypatch,
    ):
        import scrapers.transfermarkt.scraper as tm

        scraper = TransfermarktScraper()
        memberships = pd.DataFrame([
            {'club_id': '1', 'club_slug': 'a', 'club_name': 'A'},
            {'club_id': '2', 'club_slug': 'b', 'club_name': 'B'},
        ])
        monkeypatch.setattr(tm, '_parse_coach_history', lambda html, club_id: [{
            'coach_id': '10', 'coach_slug': 'same-coach', 'name': 'Coach',
            'role': 'Manager', 'club_id': club_id,
            'appointed_date': date(2025, 7, 1), 'left_date': None,
        }])
        monkeypatch.setattr(tm, '_parse_coach_profile', lambda html, coach_id: {
            'coach_id': coach_id, 'name': 'Coach Full',
            'dob': date(1970, 1, 1), 'nationality': 'Spain',
        })
        resolver = MagicMock(side_effect=AssertionError('must not query Trino'))
        monkeypatch.setattr(scraper, '_resolve_coach_bios_from_bronze', resolver)
        labels = []

        def _fetch(url, label='html', context=None):
            labels.append(label)
            return '<html/>'

        monkeypatch.setattr(scraper, '_fetch_html', _fetch)

        bundle = scraper.read_coach_data(
            'ENG-Premier League', 2025,
            memberships=memberships,
            coach_profile_cache={},
        )

        assert labels.count('listing') == 0
        assert labels.count('coach_history') == 2
        assert labels.count('coach_profile') == 1
        assert len(bundle['profiles']) == 1
        assert len(bundle['stints']) == 2
        assert len(bundle['legacy_coaches']) == 2
        resolver.assert_not_called()


class TestLegacyPlayerAgeParity:
    def test_the_printed_age_survives_into_the_legacy_projection(self):
        # The dual-write parity gate compares both projections' age. Recomputing
        # it "as of now" over pages that may be a day old (the scope cache lives
        # 24h) drifts by a year for anyone whose birthday fell in between.
        from scrapers.transfermarkt.scraper import materialize_legacy_players

        observations = pd.DataFrame([{
            'player_id': '1', 'player_slug': 'x', 'name': 'X', 'position': 'CB',
            'dob': date(1993, 8, 17), 'age': 31, 'height_cm': 180,
            'foot': 'right', 'nationality': 'RU',
            'contract_until': date(2026, 6, 30), 'market_value_eur': 100000,
            'league': 'TM-2DVB', 'season': '2024', 'club_id': '12043',
            'club_name': 'Dinamo',
        }])
        memberships = pd.DataFrame([{
            'league': 'TM-2DVB', 'season': '2024', 'club_id': '12043',
            'player_id': '1',
        }])

        legacy = materialize_legacy_players(memberships, observations)

        assert legacy.iloc[0]['age'] == 31

    def test_an_age_the_source_omits_is_derived_from_the_birth_date(self):
        from scrapers.transfermarkt.scraper import materialize_legacy_players

        observations = pd.DataFrame([{
            'player_id': '1', 'player_slug': 'x', 'name': 'X', 'position': 'CB',
            'dob': date(1993, 8, 17), 'age': None, 'height_cm': 180,
            'foot': 'right', 'nationality': 'RU',
            'contract_until': date(2026, 6, 30), 'market_value_eur': 100000,
            'league': 'TM-2DVB', 'season': '2024', 'club_id': '12043',
            'club_name': 'Dinamo',
        }])
        memberships = pd.DataFrame([{
            'league': 'TM-2DVB', 'season': '2024', 'club_id': '12043',
            'player_id': '1',
        }])

        legacy = materialize_legacy_players(memberships, observations)

        assert legacy.iloc[0]['age'] > 30


class TestMoneyLocale:
    def test_a_suffix_we_do_not_know_is_an_error_not_a_thousandfold_mistake(self):
        from scrapers.transfermarkt.scraper import (
            MoneyLocaleError, _parse_tm_money_eur,
        )

        assert _parse_tm_money_eur('€1,20 Mrd.') == 1_200_000_000
        assert _parse_tm_money_eur('€900Th.') == 900_000
        with pytest.raises(MoneyLocaleError, match='unknown magnitude'):
            _parse_tm_money_eur('€500 gazillion')

    def test_a_figure_in_another_currency_cannot_become_a_eur_column(self):
        from scrapers.transfermarkt.scraper import (
            MoneyLocaleError, _parse_tm_money_eur,
        )

        with pytest.raises(MoneyLocaleError, match='not EUR'):
            _parse_tm_money_eur('$30.00m')

    def test_the_absent_figures_stay_absent(self):
        from scrapers.transfermarkt.scraper import _parse_tm_money_eur

        assert _parse_tm_money_eur('-') is None
        assert _parse_tm_money_eur('?') is None
        assert _parse_tm_money_eur('€0') == 0


class TestCalendarLeagueSeason:
    """The source offsets a calendar league's saison_id from the season it
    prints (saison_id 2023 is the 2024 season).  Every dated projection —
    the coach-stint window and the legacy season key — must be dated by the
    season the registry states, or three of the four legacy tables land under
    a season the league never played.
    """

    @staticmethod
    def _calendar_record():
        from scrapers.transfermarkt.registry import (
            CompetitionType, TeamType, _bootstrap_record,
        )

        return _bootstrap_record(
            competition_id='2DVB',
            slug='2-division-b',
            name='Second League Division B',
            country='Russia',
            confederation='UEFA',
            competition_type=CompetitionType.DOMESTIC_LEAGUE,
            team_type=TeamType.CLUB,
            season_format=SeasonFormat.SINGLE_YEAR,
            source_url=(
                'https://www.transfermarkt.com/2-division-b/startseite/'
                'wettbewerb/2DVB'
            ),
            canonical_competition_id='TM-2DVB',
        )

    def test_the_registered_season_dates_the_window_a_saison_id_would_misdate(
        self,
    ):
        from scrapers.transfermarkt.registry import season_window_year

        assert season_window_year('2023', SeasonFormat.SINGLE_YEAR, '2024') == 2024
        # A split-year season opens in the year its saison_id names.
        assert season_window_year('2025', SeasonFormat.SPLIT_YEAR, '2526') == 2025

    def test_the_year_2021_is_not_the_key_of_the_2020_21_season(self):
        # '2021' is both the year and the key of the season before it — the two
        # are the same four characters.  Reading a season out of its digits
        # therefore filed every 2021/22 split-year row under 2020/21.
        from scrapers.transfermarkt.scraper import _normalise_requested_season

        assert _normalise_requested_season(2021, SeasonFormat.SPLIT_YEAR) == '2122'
        assert _normalise_requested_season(2020, SeasonFormat.SPLIT_YEAR) == '2021'
        assert _normalise_requested_season(2024, SeasonFormat.SINGLE_YEAR) == '2024'

    def test_a_stint_in_the_registered_season_survives_and_keys_that_season(
        self, monkeypatch,
    ):
        import scrapers.transfermarkt.scraper as tm

        scraper = TransfermarktScraper(
            competition_records=(self._calendar_record(),),
            canonical_season='2024',
        )
        memberships = pd.DataFrame([
            {'club_id': '1', 'club_slug': 'a', 'club_name': 'A'},
        ])
        # Autumn 2024: inside the 2024 calendar season, outside both the
        # 2023 calendar year and the 2023/24 split year the saison_id names.
        monkeypatch.setattr(tm, '_parse_coach_history', lambda html, club_id: [{
            'coach_id': '10', 'coach_slug': 'coach', 'name': 'Coach',
            'role': 'Manager', 'club_id': club_id,
            'appointed_date': date(2024, 8, 1), 'left_date': date(2024, 12, 1),
        }])
        monkeypatch.setattr(tm, '_parse_coach_profile', lambda html, coach_id: {
            'coach_id': coach_id, 'name': 'Coach Full',
            'dob': date(1970, 1, 1), 'nationality': 'Russia',
        })
        monkeypatch.setattr(scraper, '_fetch_html', lambda *a, **k: '<html/>')

        bundle = scraper.read_coach_data(
            '2DVB', 2023, memberships=memberships, coach_profile_cache={},
        )

        legacy = bundle['legacy_coaches']
        assert len(legacy) == 1
        assert legacy.iloc[0]['season'] == '2024'
        assert legacy.iloc[0]['league'] == 'TM-2DVB'

    def test_a_coach_whose_bio_page_failed_is_still_a_coach(self, monkeypatch):
        # His club's history page named him, so the legacy projection lists him
        # with an empty bio.  Without an identity row on the native side the
        # dual-write parity gate fails the whole scope over one lost page.
        import scrapers.transfermarkt.scraper as tm

        scraper = TransfermarktScraper(
            competition_records=(self._calendar_record(),),
            canonical_season='2024',
        )
        memberships = pd.DataFrame([
            {'club_id': '1', 'club_slug': 'a', 'club_name': 'A'},
        ])
        # One page in twelve fails — under the mass-failure ratio that aborts
        # the scrape, so the scope commits and the gap must be representable.
        monkeypatch.setattr(tm, '_parse_coach_history', lambda html, club_id: [
            {
                'coach_id': str(index), 'coach_slug': f'coach-{index}',
                'name': f'Coach {index}', 'role': 'Manager', 'club_id': club_id,
                'appointed_date': date(2024, 8, 1), 'left_date': None,
            }
            for index in range(12)
        ])
        monkeypatch.setattr(tm, '_parse_coach_profile', lambda html, coach_id: {
            'coach_id': coach_id, 'name': f'Coach {coach_id} Full',
            'dob': date(1970, 1, 1), 'nationality': 'Russia',
        })

        def _fetch(url, label='html', context=None):
            if label == 'coach_profile' and (context or {}).get('coach_id') == '7':
                return None
            return '<html/>'

        monkeypatch.setattr(scraper, '_fetch_html', _fetch)

        bundle = scraper.read_coach_data(
            '2DVB', 2023, memberships=memberships, coach_profile_cache={},
        )

        profiles = bundle['profiles'].set_index('coach_id')
        assert len(profiles) == 12
        assert pd.isna(profiles.loc['7', 'dob'])
        assert profiles.loc['7', 'name'] == 'Coach 7'
        assert profiles.loc['3', 'name'] == 'Coach 3 Full'
        # Both projections know every coach the source named — the parity gate
        # compares them key for key.
        assert set(bundle['legacy_coaches']['coach_id']) == set(profiles.index)


class TestWithMetadataDatetimeUnit:
    def test_ingested_at_is_stamped_in_nanoseconds(self):
        """A scalar datetime assignment gets a microsecond unit on pandas>=2.1
        while bronze reads infer nanoseconds; concatenating the two units
        crashed the cache merge of a partially reused scope (#982), so the
        unit is pinned at the source."""
        from scrapers.transfermarkt.scraper import (
            COACH_PROFILE_COLUMNS, _with_metadata,
        )

        frame = _with_metadata(
            [{'coach_id': '1', 'coach_slug': 'one', 'name': 'One'}],
            COACH_PROFILE_COLUMNS,
            entity_type='coach_profiles', batch_id='batch-982',
        )

        assert str(frame['_ingested_at'].dtype) == 'datetime64[ns]'


class TestEmptyShellListing:
    """#1025: competition pages that render no participant listing at all."""

    FIXTURES = (
        Path(__file__).parents[2] / 'fixtures' / 'transfermarkt' / 'listing'
    )

    @staticmethod
    def _shell(competition_id: str = 'GB1') -> str:
        return (
            '<html><head>'
            f'<link hreflang="de" rel="alternate" '
            f'href="https://www.transfermarkt.de/x/startseite/'
            f'pokalwettbewerb/{competition_id}/saison_id/2014/plus/" />'
            '</head><body><div id="main">chrome only</div></body></html>'
        )

    def test_real_afc_cup_fixture_is_empty_shell(self):
        html = (
            self.FIXTURES / 'ac14_afc_challenge_cup_2014_plus_saison.html'
        ).read_text(encoding='utf-8')
        assert tm_scraper._listing_page_is_empty_shell(html, 'AC14') is True
        # The same shell is NOT authoritative for another competition.
        assert tm_scraper._listing_page_is_empty_shell(html, 'GB1') is False

    def test_pages_with_tables_or_club_links_are_not_empty_shell(self):
        with_table = (
            '<html><head><link rel="alternate" href="/x/startseite/'
            'wettbewerb/GB1/" /></head>'
            '<body><table class="auflistung"><tr><td>x</td></tr></table>'
            '</body></html>'
        )
        assert tm_scraper._listing_page_is_empty_shell(with_table, 'GB1') is False
        with_club_link = self._shell('GB1').replace(
            '<div id="main">chrome only</div>',
            '<a href="/fc/startseite/verein/11">FC</a>',
        )
        assert (
            tm_scraper._listing_page_is_empty_shell(with_club_link, 'GB1')
            is False
        )
        no_alternates = '<html><body><div id="main">bare</div></body></html>'
        assert (
            tm_scraper._listing_page_is_empty_shell(no_alternates, 'GB1')
            is False
        )

    def test_validator_passes_empty_shell_but_keeps_drift_error(self):
        validator = TransfermarktScraper._endpoint_validator('listing', False)
        assert validator(self._shell()) is None
        assert validator('<html/>') == 'missing table.items'
        with_stray_table = (
            '<html><head><link rel="alternate" href="/x" /></head>'
            '<body><table class="other"></table></body></html>'
        )
        assert validator(with_stray_table) == 'missing table.items'

    def test_empty_shell_listing_is_authoritative_empty(self, monkeypatch):
        scraper = TransfermarktScraper()
        monkeypatch.setattr(
            scraper, '_fetch_html',
            lambda *args, **kwargs: self._shell('GB1'),
        )

        bundle = scraper.read_squad_data('ENG-Premier League', 2025)

        capture = scraper.get_scope_capture()
        assert capture['listing_status'] == 'authoritative_empty'
        assert capture['expected_team_ids'] == []
        assert capture['endpoint_status_by_team'] == {}
        assert capture['listing_source_body_hash'] is not None
        record = scraper.get_fetch_outcomes()['listing'][
            'ENG-Premier League:2025'
        ]
        assert record['status'] == 'authoritative_empty'
        assert bundle['memberships'].empty
        assert (
            bundle['memberships'].attrs['fetch_status']
            == 'authoritative_empty'
        )
        assert (
            bundle['contract_observations'].attrs['fetch_status']
            == 'authoritative_empty'
        )

    def test_coach_listing_empty_shell_is_authoritative_empty(
        self, monkeypatch,
    ):
        scraper = TransfermarktScraper()
        monkeypatch.setattr(
            scraper, '_fetch_html',
            lambda *args, **kwargs: self._shell('GB1'),
        )

        bundle = scraper.read_coach_data('ENG-Premier League', 2025)

        assert bundle['profiles'].empty
        assert bundle['profiles'].attrs['fetch_status'] == 'authoritative_empty'
        record = scraper.get_fetch_outcomes()['listing'][
            'ENG-Premier League:2025'
        ]
        assert record['status'] == 'authoritative_empty'

    def test_populated_scope_cannot_become_authoritative_empty(
        self, monkeypatch,
    ):
        scraper = TransfermarktScraper()
        monkeypatch.setattr(
            scraper, '_fetch_html',
            lambda *args, **kwargs: self._shell('GB1'),
        )
        monkeypatch.setattr(
            scraper, '_bronze_scope_has_roster',
            lambda league, season_short: True,
        )

        bundle = scraper.read_squad_data('ENG-Premier League', 2025)

        assert scraper.get_scope_capture()['listing_status'] == 'schema_error'
        assert bundle['memberships'].empty

    def test_bronze_roster_guard_defaults_open_on_lookup_failure(
        self, monkeypatch,
    ):
        scraper = TransfermarktScraper()
        monkeypatch.setattr(
            scraper, '_resolve_player_ids_from_bronze',
            lambda *args, **kwargs: (_ for _ in ()).throw(
                RuntimeError('native tables absent'),
            ),
        )
        assert scraper._bronze_scope_has_roster('ENG-Premier League', '2526') is False
        monkeypatch.setattr(
            scraper, '_resolve_player_ids_from_bronze',
            lambda *args, **kwargs: ['7'],
        )
        assert scraper._bronze_scope_has_roster('ENG-Premier League', '2526') is True
