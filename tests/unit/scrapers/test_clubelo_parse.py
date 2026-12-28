"""ClubElo page parsers (#1462) on the 2026-09-24 fixtures + synthetic layout breaks."""

from __future__ import annotations

import gzip
from datetime import date
from pathlib import Path

import pytest

from scrapers.clubelo.parse import H1_SLUG_ALIASES, LayoutChanged, parse_club_page, parse_ranking_slugs
from tests.unit.scrapers.clubelo_fakes import fixture_html

RATING_DATE = date(2026, 9, 22)


@pytest.fixture(scope="module")
def riverplate_html():
    return fixture_html("club_riverplate.html.gz")


def test_ranking_queue_is_the_498_linked_slugs():
    rating_date, slugs = parse_ranking_slugs(fixture_html("Ranking.html.gz"))
    assert rating_date == RATING_DATE
    assert len(slugs) == len(set(slugs)) == 498
    assert slugs[:3] == ["Bayern", "Dortmund", "Leverkusen"]
    assert {"riverplate", "Arsenal", "lsapi-4199", "santos-fc_2"} <= set(slugs)
    # the dead club (302) and country flags are not in the queue
    assert "lsapi-2483" not in slugs and "GER" not in slugs


def test_ranking_without_country_links_fails_closed():
    with pytest.raises(LayoutChanged):
        parse_ranking_slugs('<h1><a href="/2026-09-22/Ranking">Ranking</a></h1><div class="stamm"></div>')


def test_ranking_without_h1_fails_closed():
    with pytest.raises(LayoutChanged, match="h1"):
        parse_ranking_slugs(fixture_html("Ranking.html.gz").replace("<h1>", "<h2>"))


def test_saved_20261002_ranking_with_lazy_flags_passes_completeness():
    import hashlib

    path = Path(__file__).resolve().parents[2] / "fixtures/clubelo/20261002/Ranking.html.gz"
    body = gzip.decompress(path.read_bytes())
    assert hashlib.sha256(body).hexdigest() == (
        "6b630d953414cede731367c8e1df9767dd9ef309939faa55d7d4f030f268ced1")
    page = parse_ranking(body.decode("utf-8"))
    check_ranking(page)
    assert page.rating_date == date(2026, 10, 1)
    assert (page.elo_rows, page.provisional, page.levels_matched) == (1744, 52, 1723)
    assert len(page.linked_slugs) == 498
    first = page.rows[0]
    assert (first["slug"], first["name"], first["country"], first["rank"], first["elo"]) == (
        "Bayern", "Bayern München", "GER", 1, 2046)
    assert (first["elo_delta_1d_raw"], first["golo"]) == ("+0.00", 2.38)


@pytest.mark.parametrize("attributes", [
    "", ' loading="lazy"', ' decoding="async"', ' loading="lazy" decoding="async"',
])
def test_flag_rendering_hints_do_not_change_ranking_values(attributes):
    original = fixture_html("Ranking.html.gz")
    changed = original.replace("<img src=", f"<img{attributes} src=")
    page = parse_ranking(changed)
    check_ranking(page)
    assert page == parse_ranking(original)


@pytest.mark.parametrize("old, new", [
    ('alt="GER"', 'title="GER"'),
    ('src="/static/flags/deu.png"', 'data-src="/static/flags/deu.png"'),
    ('href="/Bayern"', 'href="/GER/Bayern"'),
    ('<small> 1 </small>', '<small> first </small>'),
])
def test_lazy_flag_cell_still_rejects_broken_required_fields(old, new):
    html = fixture_html("Ranking.html.gz").replace(
        '<img src=', '<img loading="lazy" decoding="async" src=')
    # Mutate eloData, not an earlier navigation/table occurrence.
    start = html.index("eloData = [")
    assert old in html[start:]
    broken = html[:start] + html[start:].replace(old, new, 1)
    with pytest.raises(LayoutChanged, match="C3 eloData row 0 club cell"):
        parse_ranking(broken)


@pytest.mark.parametrize(
    "slug, points, first, last, no_result",
    [
        ("riverplate", 205, date(2022, 9, 24), date(2026, 9, 12), 2),
        ("Arsenal", 220, date(2022, 10, 1), date(2026, 9, 15), 0),
        ("lsapi-4199", 30, date(2026, 1, 21), date(2026, 9, 13), 4),
        ("santos-fc_2", 216, date(2022, 9, 28), date(2026, 9, 16), 2),
    ],
)
def test_club_pages(slug, points, first, last, no_result):
    page = parse_club_page(fixture_html(f"club_{slug}.html.gz"), slug)
    assert page.captured_rating_date == RATING_DATE
    assert len(page.points) == points
    assert (page.points[0]["point_date"], page.points[-1]["point_date"]) == (first, last)
    assert [p["point_seq"] for p in page.points] == list(range(points))
    assert len(page.matches) == 16
    assert [m["row_seq"] for m in page.matches] == list(range(16))
    assert sum(not m["has_result"] for m in page.matches) == no_result


def history_headers_html(slug):
    path = Path(__file__).parents[2] / "fixtures/clubelo/history_headers" / f"{slug}.html.gz"
    with gzip.open(path, "rt", encoding="utf-8") as fh:
        return fh.read()


@pytest.mark.parametrize("slug, points, boundary, newer, older", [
    ("sk-beveren", 29, 14,
     (date(2026, 1, 17), "2-1", 1623), (date(2025, 12, 20), "4-2", 1579)),
    ("bandirmaspor", 53, 14,
     (date(2026, 1, 17), "4-1", 1587), (date(2025, 12, 27), "0-2", 1572)),
    ("johor-darul-tazim", 32, 9,
     (date(2026, 2, 10), "1-2", 1572), (date(2025, 12, 9), "0-0", 1559)),
])
def test_club_matches_with_year_headers(slug, points, boundary, newer, older):
    page = parse_club_page(history_headers_html(slug), slug)
    assert page.captured_rating_date == date(2026, 10, 27)
    assert len(page.points) == points
    assert len(page.matches) == 16
    assert [m["row_seq"] for m in page.matches] == list(range(16))
    for row, expected in zip(page.matches[boundary:boundary + 2], (newer, older)):
        assert (row["match_date"], row["ft"], row["new_elo"]) == expected


@pytest.mark.parametrize("old, new, error", [
    ("<th>New Rank</th>", "", "14 th"),
    ("<th>P</th>", "<th>Pen</th>", "headers changed"),
    ("<th>Elo %</th><th>FT</th>", "<th>FT</th><th>Elo %</th>", "headers changed"),
])
def test_second_year_header_fails_closed(old, new, error):
    html = history_headers_html("sk-beveren")
    start = html.index('<tr><th><span class="max960">2025</span>')
    assert old in html[start:]
    broken = html[:start] + html[start:].replace(old, new, 1)
    with pytest.raises(LayoutChanged, match=error):
        parse_club_page(broken, "sk-beveren")


def test_match_table_without_headers_fails_closed():
    html = history_headers_html("sk-beveren")
    # Keep header text so the table is still found, but remove every th row.
    broken = html.replace("<th", "<caption").replace("</th>", "</caption>")
    with pytest.raises(LayoutChanged, match="no headers"):
        parse_club_page(broken, "sk-beveren")


def test_riverplate_header_and_rows(riverplate_html):
    page = parse_club_page(riverplate_html, "riverplate")
    assert page.club_name == "River Plate"
    assert page.header == {"elo": 1732, "elo_best": 1866,
                           "elo_best_reached_on": date(1986, 7, 24), "golo": 1.12}
    assert page.points[0] == {"point_seq": 0, "point_date": date(2022, 9, 24),
                              "elo": 1784.0233989796975, "golo": 1.3348056, "segment_id": 0}
    first = page.matches[0]
    assert first["match_date"] == date(2026, 9, 19)
    assert (first["venue"], first["opp_slug"], first["opp_tlc"], first["opp_name"]) == (
        "H", "huracan", "HUR", "Huracán")
    assert (first["opp_country"], first["opp_rank"]) == ("ARG", 127)
    # value and sigma apart; Elo % from span.min1081 (not the rounded max1080)
    assert (first["prior_delta"], first["prior_delta_sigma"]) == (55.0, 80.0)
    assert first["hfa"] == 75.0 and first["elo_pct"] == 67.9
    assert first["ft"] == "1-2" and first["et"] is None and first["pen"] is None
    assert (first["game_delta"], first["game_delta_sigma"]) == (-438.0, 436.0)
    assert (first["post_game_delta"], first["post_game_delta_sigma"]) == (39.0, 79.0)
    assert first["elo_change"] is None and first["new_elo"] == 1732 and first["new_rank"] == 80
    assert first["has_result"] is True


def test_header_without_best_block_parses(riverplate_html):
    html = riverplate_html
    old = " (Best: 1866, reached on 1986-07-24)"
    assert old in html
    baseline = parse_club_page(html, "riverplate")
    page = parse_club_page(html.replace(old, "", 1), "riverplate")
    assert page.header == {"elo": 1732, "elo_best": None,
                           "elo_best_reached_on": None, "golo": 1.12}
    assert page.captured_rating_date == baseline.captured_rating_date
    assert page.club_name == baseline.club_name
    assert page.points == baseline.points
    assert page.matches == baseline.matches


def test_header_without_best_and_golo_parses(riverplate_html):
    html = riverplate_html
    old = " (Best: 1866, reached on 1986-07-24),                     Golo: 1.12"
    assert old in html
    page = parse_club_page(html.replace(old, "", 1), "riverplate")
    assert page.header == {"elo": 1732, "elo_best": None,
                           "elo_best_reached_on": None, "golo": None}


def test_non_numeric_header_elo_fails_closed(riverplate_html):
    html = riverplate_html
    old = "Elo: <b>1732</b>"
    assert old in html
    with pytest.raises(LayoutChanged, match="header 'Elo: …' not found"):
        parse_club_page(html.replace(old, "Elo: <b>soon</b>", 1), "riverplate")


def test_six_cell_row_is_a_fixture_without_result(riverplate_html):
    rows = [m for m in parse_club_page(riverplate_html, "riverplate").matches if not m["has_result"]]
    row = next(m for m in rows if m["match_date"] == date(2026, 8, 12))
    assert (row["opp_slug"], row["prior_delta"], row["prior_delta_sigma"], row["elo_pct"]) == (
        "santa-fe", 62.0, 81.0, 46.6)
    assert row["ft"] is None and row["new_elo"] is None and row["game_delta"] is None


@pytest.mark.parametrize("prior_cell", ["55 ±80", "62 ±81"])
def test_new_prior_keeps_match_and_fixture_rows(riverplate_html, prior_cell):
    value, sigma = prior_cell.split(" ±")
    old = f'{value}<span class="min961"> ±{sigma}</span>'
    assert riverplate_html.count(old) == 1
    baseline = parse_club_page(riverplate_html, "riverplate")
    page = parse_club_page(riverplate_html.replace(old, "NEW", 1), "riverplate")
    expected = [dict(row) for row in baseline.matches]
    prior = float(prior_cell.split()[0])
    changed = next(row for row in expected if row["prior_delta"] == prior)
    changed.update(prior_delta=None, prior_delta_sigma=None)
    assert page.matches == expected
    assert (page.header, page.points, page.captured_rating_date) == (
        baseline.header, baseline.points, baseline.captured_rating_date)


@pytest.mark.parametrize("text", ["new", "UNKNOWN", "NEW ±80", "NaN"])
def test_unknown_prior_still_fails_closed(riverplate_html, text):
    broken = riverplate_html.replace('55<span class="min961"> ±80</span>', text, 1)
    with pytest.raises(LayoutChanged, match="Prior Δ"):
        parse_club_page(broken, "riverplate")


@pytest.mark.parametrize("old, field", [
    ("-438 ±436", "Game Δ"),
    ('39<span class="min961"> ±79</span>', "Post-Game Δ"),
])
def test_new_in_other_delta_fields_still_fails_closed(riverplate_html, old, field):
    assert old in riverplate_html
    broken = riverplate_html.replace(old, "NEW", 1)
    with pytest.raises(LayoutChanged, match=field):
        parse_club_page(broken, "riverplate")


def test_santos_keeps_both_rows_of_the_duplicate_match():
    page = parse_club_page(fixture_html("club_santos-fc_2.html.gz"), "santos-fc_2")
    same_day = [m for m in page.matches if m["match_date"] == date(2026, 9, 2)]
    assert len(same_day) == 2
    assert sorted(m["has_result"] for m in same_day) == [False, True]


def _break_first_row(html: str, cells: int) -> str:
    """Rewrite the first match row to ``cells`` cells (synthetic layout change)."""

    start = html.index("<tr><td>", html.index("<h3>Calculation</h3>"))
    end = html.index("</tr>", start)
    row = "<tr>" + "".join(f"<td>{i}</td>" for i in range(cells))
    return html[:start] + row + html[end:]


@pytest.mark.parametrize("cells", [5, 7, 13, 15])
def test_row_with_other_cell_count_fails_closed(riverplate_html, cells):
    with pytest.raises(LayoutChanged, match=f"{cells} cells"):
        parse_club_page(_break_first_row(riverplate_html, cells), "riverplate")


def test_missing_vega_fails_closed(riverplate_html):
    with pytest.raises(LayoutChanged, match="vegaJson"):
        parse_club_page(riverplate_html.replace("var vegaJson = ", "var otherJson = "), "riverplate")


def test_second_non_empty_dataset_fails_closed(riverplate_html):
    broken = riverplate_html.replace('"datasets": {', '"datasets": {"data-x": [{"Date": "2026-01-01"}],', 1)
    with pytest.raises(LayoutChanged, match="one non-empty vega dataset"):
        parse_club_page(broken, "riverplate")


def test_missing_header_fails_closed(riverplate_html):
    with pytest.raises(LayoutChanged, match="header"):
        parse_club_page(riverplate_html.replace("reached on", "reached"), "riverplate")


@pytest.mark.parametrize("corrupt", [
    " Best: 1866, reached on 1986-07-24)",    # opening paren dropped
    " (Best 1866, reached on 1986-07-24)",    # colon dropped
    " (best: 1866, reached on 1986-07-24)",   # lowercase remnant
    ", Best: 1866, reached on 1986-07-24)",   # comma instead of paren
])
def test_malformed_best_block_without_paren_fails_closed(riverplate_html, corrupt):
    html = riverplate_html.replace(" (Best: 1866, reached on 1986-07-24)", corrupt)
    assert html != riverplate_html
    with pytest.raises(LayoutChanged, match="header"):
        parse_club_page(html, "riverplate")


def test_header_of_14_th_required(riverplate_html):
    with pytest.raises(LayoutChanged, match="14 th"):
        parse_club_page(riverplate_html.replace("<th>New Rank</th>", ""), "riverplate")


def test_h1_of_another_page_fails_closed(riverplate_html):
    with pytest.raises(LayoutChanged, match="expected 'boca'"):
        parse_club_page(riverplate_html, "boca")


def _h1_pointing_at(html: str, page_slug: str) -> str:
    old = '<h1><a href="/2026-09-22/riverplate">'
    assert old in html
    return html.replace(old, f'<h1><a href="/2026-09-22/{page_slug}">')


@pytest.mark.parametrize("slug, page_slug", sorted(H1_SLUG_ALIASES.items()))
def test_confirmed_h1_aliases_are_accepted(riverplate_html, slug, page_slug):
    page = parse_club_page(_h1_pointing_at(riverplate_html, page_slug), slug)
    assert page.captured_rating_date == RATING_DATE
    assert page.club_name == "River Plate"


@pytest.mark.parametrize("slug, page_slug", [
    ("Vicenza", "vicenza"),           # renamed again: not the confirmed pair
    ("riverplate", "l-r-vicenza"),    # a canonical slug of someone else's pair
    ("l-r-vicenza", "Vicenza"),       # the alias direction is not reversible
    ("Juventude", "criciuma-sc"),     # canonical slug of a foreign pair
    ("Antequera", "arenas-de-getxo"),
    ("antequera-cf", "Antequera"),
    ("Porto B", "riverplate"),
    ("AlAhly", "zamalek"),
    ("alahly", "AlAhly"),
    ("Berkane", "pyramids-fc"),
    ("KACM", "lsapi-5197"),
])
def test_unconfirmed_h1_mismatch_still_fails_closed(riverplate_html, slug, page_slug):
    with pytest.raises(LayoutChanged, match="h1 points"):
        parse_club_page(_h1_pointing_at(riverplate_html, page_slug), slug)


def test_dateless_h1_parses_with_captured_date_none(riverplate_html):
    baseline = parse_club_page(riverplate_html, "riverplate")
    dateless = riverplate_html.replace(
        '<h1><a href="/2026-09-22/riverplate">', "<h1>").replace("</a></h1>", "</h1>")
    assert dateless != riverplate_html
    page = parse_club_page(dateless, "riverplate")
    assert page.captured_rating_date is None
    assert page.club_name == baseline.club_name
    assert page.header == baseline.header
    assert page.points == baseline.points
    assert page.matches == baseline.matches


def _dateless_riverplate(riverplate_html):
    dateless = riverplate_html.replace(
        '<h1><a href="/2026-09-22/riverplate">', "<h1>").replace("</a></h1>", "</h1>")
    assert dateless != riverplate_html  # the replacement really happened
    return dateless


@pytest.mark.parametrize("decoy", [
    # linked-h1 string inside an HTML comment
    "<!-- <h1><a href=\"/2026-09-22/riverplate\">Decoy</a></h1> -->",
    # linked-h1 string inside a script
    "<script>var s = '<h1><a href=\"/2026-09-22/riverplate\">Decoy</a></h1>';</script>",
    # linked-h1 string as plain body text
    "<p>&lt;h1&gt;&lt;a href=\"/2026-09-22/riverplate\"&gt;</p>",
])
def test_dateless_h1_with_linked_h1_decoy_stays_dateless(riverplate_html, decoy):
    html = decoy + _dateless_riverplate(riverplate_html)
    page = parse_club_page(html, "riverplate")
    assert page.captured_rating_date is None
    assert page.club_name == "River Plate"


def test_dateless_h1_with_foreign_slug_decoy_stays_dateless(riverplate_html):
    # the decoy points at another club; it must not fake a slug mismatch
    decoy = "<!-- <h1><a href=\"/2026-09-22/boca\">Decoy</a></h1> -->"
    html = decoy + _dateless_riverplate(riverplate_html)
    page = parse_club_page(html, "riverplate")
    assert page.captured_rating_date is None
    assert page.club_name == "River Plate"


def test_multiple_h1_fail_closed(riverplate_html):
    extra = "<h1>Extra</h1>"
    with pytest.raises(LayoutChanged, match="h1"):
        parse_club_page(riverplate_html + extra, "riverplate")
    dateless = _dateless_riverplate(riverplate_html) + extra
    with pytest.raises(LayoutChanged, match="h1"):
        parse_club_page(dateless, "riverplate")


def test_nested_h1_anchor_fails_closed(riverplate_html):
    broken = riverplate_html.replace(
        '<h1><a href="/2026-09-22/riverplate">',
        '<h1><span><a href="/2026-09-22/riverplate">').replace(
        "</a></h1>", "</a></span></h1>")
    assert broken != riverplate_html
    with pytest.raises(LayoutChanged, match="h1"):
        parse_club_page(broken, "riverplate")


@pytest.mark.parametrize("old,new", [
    # link without a date in the href
    ('<h1><a href="/2026-09-22/riverplate">', '<h1><a href="/riverplate">'),
    # invalid ISO date in the link
    ('<h1><a href="/2026-09-22/riverplate">', '<h1><a href="/2026-13-01/riverplate">'),
    # empty dateless h1
    ('<h1><a href="/2026-09-22/riverplate">River Plate</a></h1>', "<h1></h1>"),
])
def test_damaged_h1_still_fails_closed(riverplate_html, old, new):
    with pytest.raises(LayoutChanged):
        parse_club_page(riverplate_html.replace(old, new), "riverplate")


def test_non_numeric_cell_fails_closed(riverplate_html):
    broken = riverplate_html.replace('<td class="r">1732</td>', '<td class="r">n/a</td>', 1)
    with pytest.raises(LayoutChanged, match="New Elo"):
        parse_club_page(broken, "riverplate")


@pytest.mark.parametrize("old, new", [
    ("<th>Elo %</th><th>FT</th>", "<th>FT</th><th>Elo %</th>"),  # swapped columns
    ("<th>P</th>", "<th>Pen</th>"),  # renamed column
])
def test_match_headers_must_match_exactly(riverplate_html, old, new):
    assert old in riverplate_html
    with pytest.raises(LayoutChanged, match="headers changed"):
        parse_club_page(riverplate_html.replace(old, new), "riverplate")


def test_match_table_without_rows_fails_closed(riverplate_html):
    start = riverplate_html.index("<tr><td>", riverplate_html.index("<h3>Calculation</h3>"))
    end = riverplate_html.index("</table>", start)
    with pytest.raises(LayoutChanged, match="no rows"):
        parse_club_page(riverplate_html[:start] + riverplate_html[end:], "riverplate")


def test_missing_elo_pct_span_fails_closed(riverplate_html):
    broken = riverplate_html.replace('<span class="min1081">67.9</span>', "", 1)
    with pytest.raises(LayoutChanged, match="Elo %"):
        parse_club_page(broken, "riverplate")


def _empty_first_row_cells(html: str, empty: list[int]) -> str:
    """Rewrite the first match row with the indexed cells emptied entirely."""
    start = html.index("<tr><td>", html.index("<h3>Calculation</h3>"))
    end = html.index("</tr>", start)
    chunks = html[start:end].split("</td>")
    for i in empty:
        chunks[i] = chunks[i][:chunks[i].index(">") + 1]
    return html[:start] + "</td>".join(chunks) + "</tr>" + html[end:]


def test_blank_prior_hfa_and_elo_pct_cell_parse_as_none(riverplate_html):
    html = _empty_first_row_cells(riverplate_html, empty=[3, 4, 5])
    first = parse_club_page(html, "riverplate").matches[0]
    assert (first["prior_delta"], first["prior_delta_sigma"]) == (None, None)
    assert first["hfa"] is None and first["elo_pct"] is None


def test_blank_elo_pct_with_filled_prior_or_hfa_fails_closed(riverplate_html):
    html = _empty_first_row_cells(riverplate_html, empty=[5])
    with pytest.raises(LayoutChanged, match="Elo %"):
        parse_club_page(html, "riverplate")


@pytest.mark.parametrize("old, new, what", [
    ('"Elo": 1784.0233989796975', '"Elo": NaN', "Elo"),
    ('"Golo": 1.3348056', '"Golo": Infinity', "Golo"),
    ('"Elo": 1784.0233989796975', '"Elo": "1784"', "Elo"),
    ('"segment_id": 0', '"segment_id": 1.5', "segment_id"),
])
def test_bad_vega_values_fail_closed(riverplate_html, old, new, what):
    assert old in riverplate_html
    with pytest.raises(LayoutChanged, match=what):
        parse_club_page(riverplate_html.replace(old, new, 1), "riverplate")


def test_long_opponent_names_are_joined_from_both_spans():
    page = parse_club_page(fixture_html("club_riverplate.html.gz"), "riverplate")
    names = {m["opp_name"] for m in page.matches}
    assert "Argentinos Juniors" in names and "Argentinos Junio" not in names


@pytest.mark.parametrize("datasets", ['"datasets": [], "x": {', '"datasets": null, "x": {',
                                      '"datasets": {"a": 5}, "x": {'])
def test_bad_vega_datasets_shape_fails_closed(riverplate_html, datasets):
    with pytest.raises(LayoutChanged, match="vegaJson"):
        parse_club_page(riverplate_html.replace('"datasets": {', datasets, 1), "riverplate")


# ---------------------------------------------------------------------------
# /Ranking and /Results — daily snapshot (#1463)
# ---------------------------------------------------------------------------

from datetime import datetime  # noqa: E402
import re  # noqa: E402

from scrapers.clubelo.parse import check_ranking, parse_ranking, parse_results  # noqa: E402


@pytest.fixture(scope="module")
def ranking_html():
    return fixture_html("Ranking.html.gz")


@pytest.fixture(scope="module")
def ranking(ranking_html):
    return parse_ranking(ranking_html)


@pytest.fixture(scope="module")
def results_html():
    return fixture_html("Results.html.gz")


def test_ranking_fixture_snapshot(ranking):
    check_ranking(ranking)  # the 2026-09-22 page passes the contract
    assert ranking.rating_date == RATING_DATE  # from the page h1, not the run date
    assert ranking.page_created_at == datetime(2026, 9, 24, 8, 50, 18)
    assert (ranking.elo_rows, ranking.provisional, len(ranking.rows)) == (1741, 53, 1794)
    assert ranking.levels_matched == 1722 and ranking.levels_matched_pct == 98.91
    assert ranking.elo_precise_matched == 100 and ranking.elo_precise_ambiguous == 0
    assert len(ranking.linked_slugs) == 498
    assert ranking.rows[0] == {
        "club_key": "Bayern", "slug": "Bayern", "name": "Bayern München", "country": "GER",
        "rank": 1, "elo": 2046, "elo_delta_1d_raw": "-0.00", "golo": 2.38, "level": 1,
        "level_group": "Level 1 (18 teams) ⌀1751", "level_section": "Germany",
        "elo_precise": 2046.021137444632, "is_provisional": False,
    }
    assert all(r["elo_delta_1d_raw"] == "-0.00" for r in ranking.rows[:1741])
    assert sum(r["elo_precise"] is not None for r in ranking.rows) == 100


def test_ranking_provisional_rows(ranking):
    prov = [r for r in ranking.rows if r["is_provisional"]]
    assert len(prov) == 53
    assert all(r["slug"] is None and r["club_key"].startswith("~") for r in prov)
    lok = next(r for r in prov if r["name"] == "Lok Leipzig")
    assert (lok["club_key"], lok["elo"], lok["golo"], lok["level_group"]) == (
        "~GER:Lok Leipzig", 1255, None, "Lower")
    assert len({r["club_key"] for r in ranking.rows}) == len(ranking.rows)


def test_negative_provisional_elo(ranking_html):
    # "-29p" occurs in the continent tables (Oceania, no flag); here in a country table
    assert '<td class="r">1255p</td>' in ranking_html
    page = parse_ranking(ranking_html.replace('<td class="r">1255p</td>', '<td class="r">-29p</td>', 1))
    lok = next(r for r in page.rows if r["club_key"] == "~GER:Lok Leipzig")
    assert lok["elo"] == -29 and lok["is_provisional"] is True


def test_signed_one_day_delta_is_kept_raw(ranking_html):
    # the live page of 2026-09-25 carries "+0.00" next to "-0.00"
    page = parse_ranking(ranking_html.replace("'2046', '-0.00', '2.38'", "'2046', '+0.00', '2.38'", 1))
    assert page.rows[0]["elo_delta_1d_raw"] == "+0.00"
    with pytest.raises(LayoutChanged, match="1-day"):
        parse_ranking(ranking_html.replace("'2046', '-0.00', '2.38'", "'2046', '±0.00', '2.38'", 1))


def test_slug_twins_are_not_glued(ranking):
    twins = {r["club_key"]: r for r in ranking.rows if r["slug"] in ("Vikingur", "vikingur")}
    assert set(twins) == {"Vikingur", "vikingur"}
    assert (twins["Vikingur"]["country"], twins["vikingur"]["country"]) == ("ISL", "FRO")


def test_unmatched_levels_fail_closed(ranking_html):
    # club links of the country tables no longer point to eloData slugs
    broken = re.sub(r'href="/([^"]+)"><span class="NonAst">', r'href="/zz\1"><span class="NonAst">',
                    ranking_html)
    page = parse_ranking(broken)
    with pytest.raises(LayoutChanged, match="C6 levels matched"):
        check_ranking(page)


def test_thresholds_are_checked(ranking):
    with pytest.raises(LayoutChanged, match="C5 eloData has 1741 rows"):
        check_ranking(ranking, min_rows=1742)
    with pytest.raises(LayoutChanged, match="C6"):
        check_ranking(ranking, min_levels_ratio=0.99)


def test_saved_20261221_ranking_with_regional_catchall_passes_c6():
    import hashlib

    path = Path(__file__).resolve().parents[2] / "fixtures/clubelo/20261221/Ranking.html.gz"
    body = gzip.decompress(path.read_bytes())
    assert hashlib.sha256(body).hexdigest() == (
        "c5095a230f538f89a852e2e92a028299e051ce6e00eb8b31d11330f2d8dca9ac"
    )
    html = body.decode("utf-8")
    page = parse_ranking(html)
    check_ranking(page)
    assert page.rating_date == date(2026, 12, 21)
    assert (page.elo_rows, page.provisional) == (1732, 1)
    assert page.levels_matched == 1480
    assert page.levels_matched_pct == 85.45
    assert page.regional_matched == 252
    assert page.accordion_matched == 1732
    assert page.accordion_matched_pct == 100.0
    assert len(page.linked_slugs) == 1481

    by_key = {row["club_key"]: row for row in page.rows}
    for slug in ("Brescia", "BarcelonaB", "deportivo-saprissa"):
        row = by_key[slug]
        assert row["is_provisional"] is False
        assert (row["level"], row["level_group"], row["level_section"]) == (None, None, None)
        assert slug not in page.linked_slugs

    assert "lsapi-6590" not in by_key
    assert "lsapi-6590" not in page.linked_slugs


def test_20261221_regional_catchall_breaks_fail_closed():
    path = Path(__file__).resolve().parents[2] / "fixtures/clubelo/20261221/Ranking.html.gz"
    html = gzip.decompress(path.read_bytes()).decode("utf-8")

    # Dropping the link on the World regional header drops its catch-all rows.
    world_marker = '<div class="accordion-header"> <a href="FIFA">World</a></div>'
    assert world_marker in html
    broken_world = html.replace(
        world_marker, '<div class="accordion-header">World</div>', 1
    )
    with pytest.raises(LayoutChanged, match="C6 levels matched"):
        check_ranking(parse_ranking(broken_world))

    # Tightening the country-table floor still catches collapse of country sections.
    with pytest.raises(LayoutChanged, match="C6 country levels matched"):
        check_ranking(parse_ranking(html), min_country_levels_ratio=0.90)


def test_saved_20261226_ranking_winter_offseason_passes_c6():
    import hashlib

    path = Path(__file__).resolve().parents[2] / "fixtures/clubelo/20261226/Ranking.html.gz"
    body = gzip.decompress(path.read_bytes())
    assert hashlib.sha256(body).hexdigest() == (
        "32d5f0424dec044d984302c59147ae48d62711d028f78b67d3c24ef6004d0846"
    )
    html = body.decode("utf-8")
    page = parse_ranking(html)
    check_ranking(page)
    assert page.rating_date == date(2026, 12, 26)
    assert (page.elo_rows, page.provisional) == (1732, 3)
    assert page.levels_matched == 1047
    assert page.levels_matched_pct == 60.45
    assert page.regional_matched == 685
    assert page.accordion_matched == 1732
    assert page.accordion_matched_pct == 100.0
    assert len(page.linked_slugs) == 1050

    by_key = {row["club_key"]: row for row in page.rows}
    for slug in ("Flamengo", "BocaJuniors", "BodoeGlimt"):
        row = by_key[slug]
        assert row["is_provisional"] is False
        assert (row["level"], row["level_group"], row["level_section"]) == (None, None, None)
        assert slug not in page.linked_slugs

    arsenal = by_key["Arsenal"]
    assert arsenal["level"] == 1
    assert arsenal["level_section"] == "England"
    assert "Arsenal" in page.linked_slugs

    # Regional catch-all break and severe country-table collapse still fail closed.
    sa_marker = '<div class="accordion-header"> <a href="CONMEBOL">South America</a></div>'
    assert sa_marker in html
    broken_sa = html.replace(
        sa_marker, '<div class="accordion-header">South America</div>', 1
    )
    with pytest.raises(LayoutChanged, match="C6 levels matched"):
        check_ranking(parse_ranking(broken_sa))

    with pytest.raises(LayoutChanged, match="C6 country levels matched"):
        check_ranking(page, min_country_levels_ratio=0.65)


def test_regional_fallback_rejects_duplicates_and_mismatches():
    path = Path(__file__).resolve().parents[2] / "fixtures/clubelo/20261221/Ranking.html.gz"
    html = gzip.decompress(path.read_bytes()).decode("utf-8")
    base = parse_ranking(html)
    assert base.regional_matched == 252

    # Duplicate club across two regional sections is ambiguous -> not counted.
    dup_row = (
        '<tr><td class="l"><a href="/ITA"><img alt="ITA" src="/static/flags/ita.png"/></a> '
        '<a href="/Brescia"><span class="NonAst">BRE</span>'
        '<span class="Ast">Brescia</span></a></td><td class="r">1513</td></tr>'
    )
    dup_html = html + (
        '<div class="stamm"><div class="accordion-item">'
        '<div class="accordion-header"> <a href="UEFA">Europe</a></div>'
        f'<div class="accordion-content"><table class="ast">{dup_row}</table></div>'
        '</div></div>'
    )
    assert parse_ranking(dup_html).regional_matched == 251

    # Mismatched country flag or Elo in regional table is ignored -> not counted.
    bad_elo = dup_row.replace('<td class="r">1513</td>', '<td class="r">1514</td>').replace(
        'Brescia', 'BarcelonaB'
    )
    assert 'href="/BarcelonaB"' in html
    replaced = html.replace('href="/BarcelonaB"', 'href="/not-barcab"', 1)
    bad_html = replaced + (
        '<div class="stamm"><div class="accordion-item">'
        '<div class="accordion-header"> <a href="FIFA">World</a></div>'
        f'<div class="accordion-content"><table class="ast">'
        f'{bad_elo.replace("not-barcab", "BarcelonaB").replace("ITA", "ESP")}'
        '</table></div></div></div>'
    )
    assert parse_ranking(bad_html).regional_matched == 251


def test_c6_country_floor_rejects_empty_country_tables_even_when_regional_covers_all(ranking_html):
    # Move almost all country clubs into a World catch-all while keeping one tiny country section
    # with >= RANKING_MIN_LINKED links so C7 passes, ensuring the C6 country floor triggers.
    import html as html_lib
    from lxml import html as lxml_html
    from scrapers.clubelo.parse import _elo_data

    elo_clubs = _elo_data(ranking_html)

    def _synth_row(c):
        flag = f'<a href="/{c["country"]}"><img alt="{c["country"]}" src="/x.png"/></a> ' if c["country"] else ""
        return (
            f'<tr><td class="l">{flag}'
            f'<a href="/{c["slug"]}"><span class="NonAst">X</span>'
            f'<span class="Ast">{html_lib.escape(c["name"])}</span></a></td><td class="r">{c["elo"]}</td></tr>'
        )

    world_rows = "".join(_synth_row(c) for c in elo_clubs)
    england_rows = "".join(_synth_row(c) for c in elo_clubs[:500])
    doc = lxml_html.fromstring(ranking_html)
    for node in doc.xpath('//div[@class="stamm"]'):
        node.getparent().remove(node)
    synthetic = lxml_html.tostring(doc, encoding="unicode") + (
        '<div class="stamm">'
        '<div class="accordion-item"><div class="accordion-header"> <a href="ENG">England</a></div>'
        f'<div class="accordion-content"><table class="ast">{england_rows}</table></div></div>'
        '<div class="accordion-item"><div class="accordion-header"> <a href="FIFA">World</a></div>'
        f'<div class="accordion-content"><table class="ast">{world_rows}</table></div></div>'
        '</div>'
    )
    page = parse_ranking(synthetic)
    assert page.accordion_matched == page.elo_rows
    assert page.levels_matched == 500
    with pytest.raises(LayoutChanged, match="C6 country levels matched"):
        check_ranking(page)


@pytest.mark.parametrize("old, new, check", [
    ("<h1>", "<h2>", "h1"),
    ("Page created on", "Page built on", "Page created"),
    ("eloData = [", "eloRows = [", "C1 eloData not found"),
    ("var vegaJson = ", "var otherJson = ", "C1 vegaJson"),
    ("'2046', '-0.00', '2.38']", "'2046', '-0.00']", "C2 eloData row 0"),
    ("'2046', '-0.00', '2.38']", "'2046.5', '-0.00', '2.38']", "C3 eloData row 0 Elo"),
    ('<small> 1 </small><a href="/Bayern">', '<small> 1 </small><a class="x" href="/Bayern">', "C3 eloData row 0 club cell"),
    ('<td class="r">2046</td>', '<td class="r">2046?</td>', "C3 country table 'Germany'"),
])
def test_ranking_layout_breaks_fail_closed(ranking_html, old, new, check):
    assert old in ranking_html
    with pytest.raises(LayoutChanged, match=re.escape(check)):
        parse_ranking(ranking_html.replace(old, new, 1))


def test_renamed_level_headers_fail_closed(ranking_html):
    # every level would be NULL while the rows still match (Sol r1 #3)
    with pytest.raises(LayoutChanged, match="C3 country table 'Germany': group header"):
        parse_ranking(ranking_html.replace("<i> Level ", "<i> Tier "))


def test_fallback_key_needs_country_and_name(ranking_html, results_html):
    # A provisional Ranking club still requires country and name.
    lok = '<span class="NonAst">LOK</span><span class="Ast">Lok Leipzig</span>'
    assert lok in ranking_html
    with pytest.raises(LayoutChanged, match="provisional club without country or name"):
        parse_ranking(ranking_html.replace(lok, '<span class="NonAst">LOK</span><span class="Ast"></span>', 1))
    jag = ('<a href="/COL"><img alt="COL" src="/static/flags/col.png" style="width:20px; opacity:0.8;"/></a> '
           '<span class="min481"></span> <span class="max640">JAG</span>')
    assert jag in results_html
    with pytest.raises(LayoutChanged, match="without link, country or name"):
        parse_results(results_html.replace(jag, '<span class="min481"></span> <span class="Code">JAG</span>', 1))


def test_lost_club_links_fail_closed(ranking_html):
    # Sol r1 #5: without the NonAst links the page still matches levels by name
    page = parse_ranking(ranking_html.replace('<span class="NonAst">', '<span class="Code">'))
    assert page.linked_slugs == []
    with pytest.raises(LayoutChanged, match="C7 country tables link 0 club pages"):
        check_ranking(page)


def test_duplicate_club_key_fails_closed(ranking_html):
    # Sol r1 #7: Bayern twice instead of Man City
    assert '<a href="/ManCity">Man City<span class="min481">' in ranking_html
    broken = ranking_html.replace('<a href="/ManCity">Man City<span class="min481">',
                                  '<a href="/Bayern">Bayern München<span class="min481">', 1)
    with pytest.raises(LayoutChanged, match="C3 club_key not unique: \\['Bayern'\\]"):
        parse_ranking(broken)


def test_ranking_without_country_tables_fails_closed(ranking_html):
    broken = ranking_html.replace('<div class="accordion-header"> <a href=',
                                  '<div class="accordion-header"> <b x=')
    with pytest.raises(LayoutChanged, match="C1 no country tables"):
        parse_ranking(broken)


def test_results_fixture(results_html):
    assert "</tr><tr><tr>" in results_html  # the broken markup is really there
    page = parse_results(results_html)
    assert page.rating_date == RATING_DATE
    assert page.page_created_at == datetime(2026, 9, 24, 8, 57, 26)
    assert len(page.rows) == 63 and page.duplicates == 0
    by_date = {}
    for row in page.rows:
        by_date[row["match_date"]] = by_date.get(row["match_date"], 0) + 1
    # the block before the first separator carries the h1 date
    assert by_date == {date(2026, 9, 22): 3, date(2026, 9, 21): 15, date(2026, 9, 20): 45}
    assert [r["row_seq"] for r in page.rows] == list(range(63))
    assert sum(not r["is_final"] for r in page.rows) == 4
    no_score = [r for r in page.rows if r["ft"] is None]
    assert len(no_score) == 1 and no_score[0]["is_final"] is False  # kept, not dropped
    jag = page.rows[2]
    assert (jag["home_key"], jag["away_key"], jag["away_slug"], jag["away_name"]) == (
        "independiente-medellin", "~COL:Jaguares", None, "Jaguares")
    assert (jag["prior_delta"], jag["prior_delta_sigma"], jag["hfa"], jag["elo_pct"], jag["ft"]) == (
        201.9, 82.0, 85.0, 83.9, "2-1")
    final = next(r for r in page.rows if r["home_slug"] == "barracas-central")
    assert final["match_date"] == date(2026, 9, 21) and final["is_final"] is True
    assert (final["game_delta"], final["game_delta_sigma"]) == (-423.4, 456.0)
    assert (final["post_game_delta"], final["post_game_delta_sigma"]) == (-110.5, 79.0)


def test_results_prior_new_is_kept_raw(results_html):
    # the live /Results of 2026-09-25 shows "NEW" for a club without a prior rating
    old = '<td class="r">201.9<span class="min961"> ±82</span></td>'
    assert old in results_html
    row = parse_results(results_html.replace(old, '<td class="r">NEW</td>', 1)).rows[2]
    assert (row["prior_delta"], row["prior_delta_sigma"], row["prior_delta_raw"]) == (None, None, "NEW")
    assert parse_results(results_html).rows[2]["prior_delta_raw"] == "201.9 ±82"
    with pytest.raises(LayoutChanged, match="Prior Δ"):
        parse_results(results_html.replace(old, '<td class="r">OLD</td>', 1))


def test_results_duplicate_key_keeps_first(results_html):
    start = results_html.index('<tr><td class="l"><a href="/CHI">')
    end = results_html.index("</tr>", start) + len("</tr>")
    page = parse_results(results_html[:end] + results_html[start:end] + results_html[end:])
    assert len(page.rows) == 63 and page.duplicates == 1
    assert page.rows[1]["row_seq"] == 2  # the page order is kept


def test_results_without_club_links_fail_closed(results_html):
    with pytest.raises(LayoutChanged, match="C7 results table has no club links"):
        parse_results(results_html.replace('class="max640"', 'class="compact-code"'))


def test_results_one_day_page_without_separators():
    # live page of 30.09 (#1465 first run): only the h1 date, no separators
    path = Path(__file__).parents[2] / "fixtures" / "clubelo" / "20260930" / "Results.html.gz"
    with gzip.open(path, "rt", encoding="utf-8") as fh:
        page = parse_results(fh.read())
    assert page.rating_date == date(2026, 9, 26)
    assert len(page.rows) == 62 and page.duplicates == 1
    assert {row["match_date"] for row in page.rows} == {date(2026, 9, 26)}


@pytest.mark.parametrize("count", [0, 1])  # all separators changed / only the second one
def test_results_changed_separator_markup_fails_closed(results_html, count):
    # Sol r1 #6, Astra r1 P1: a separator not read as one would give its rows
    # the previous date
    broken = re.sub(r'<tr><td class="l" colspan="3">(2026-09-2[01])</td></tr>',
                    r'<tr class="d"><span>\1</span></tr>', results_html)
    if count:
        broken = broken.replace('<tr class="d"><span>2026-09-21</span></tr>',
                                '<tr><td class="l" colspan="3">2026-09-21</td></tr>')
    with pytest.raises(LayoutChanged, match="dates outside date separators"):
        parse_results(broken)


@pytest.mark.parametrize("old, new, check", [
    ('<td class="l" colspan="3">2026-09-21</td>', '<td class="l" colspan="3">21.09.2026</td>',
     "not an ISO date"),
    ('<td class="l" colspan="3">2026-09-20</td>', '<td class="l" colspan="3">2026-09-21</td>',
     "separator 2026-09-21 is not before 2026-09-21"),
    ("<th>FT</th>", "<th>Score</th>", "C1 results table headers changed"),
    ('<td class="c">57</td>', '<td class="c">57</td><td>x</td>', "C3 results row 0 has 11 cells"),
    ('<h1><a href="/2026-09-22/Results">', '<h1><a href="/2026-09-22/Fixtures">', "expected 'Results'"),
])
def test_results_layout_breaks_fail_closed(results_html, old, new, check):
    assert old in results_html
    with pytest.raises(LayoutChanged, match=re.escape(check)):
        parse_results(results_html.replace(old, new, 1))


def _empty_result_row_cells(html: str, marker: str, empty: list[int]) -> str:
    """Rewrite the /Results data row containing marker with the indexed <td> cells emptied."""
    anchor = html.index(marker)
    row_start = html.rindex('<tr><td class="l">', 0, anchor)
    row_end = html.index("</tr>", anchor)
    chunks = html[row_start:row_end].split("</td>")
    for idx in empty:
        chunks[idx] = chunks[idx][:chunks[idx].index(">") + 1]
    return html[:row_start] + "</td>".join(chunks) + "</tr>" + html[row_end:]


def test_results_blank_elo_columns_parse_as_none(results_html):
    html = _empty_result_row_cells(results_html, "/barracas-central", empty=[2, 3, 4, 8, 9])
    row = next(r for r in parse_results(html).rows if r["home_slug"] == "barracas-central")
    assert (row["prior_delta"], row["prior_delta_sigma"], row["prior_delta_raw"]) == (None, None, "")
    assert (row["hfa"], row["elo_pct"]) == (None, None)
    assert (row["game_delta"], row["post_game_delta"], row["is_final"]) == (None, None, False)
    assert row["ft"] is not None


def test_results_missing_elo_pct_span_with_cell_text_fails_closed(results_html):
    broken = re.sub(r'<span class="min1081">[^<]+</span>', "", results_html, count=1)
    with pytest.raises(LayoutChanged, match="C3 results row 0: Elo %"):
        parse_results(broken)


@pytest.mark.parametrize("empty", [
    [4],           # Prior Δ, HFA, Game Δ, Post-Game Δ all still filled
    [3, 4, 8, 9],  # Prior Δ still filled
    [2, 4, 8, 9],  # HFA still filled
    [2, 3, 4, 9],  # Game Δ still filled
    [2, 3, 4, 8],  # Post-Game Δ still filled
])
def test_results_blank_elo_pct_with_any_other_elo_cell_filled_fails_closed(results_html, empty):
    html = _empty_result_row_cells(results_html, "/barracas-central", empty=empty)
    with pytest.raises(LayoutChanged, match=r"C3 results row \d+: Elo %"):
        parse_results(html)


@pytest.mark.parametrize("day, teams, created, dates", [
    ("20261012", {"ALQ": "Al Quwa Al Jawiya"}, datetime(2026, 10, 12, 16, 19, 8),
     {date(2026, 10, 12)}),
    ("20261021", {"YOU": "Young Africans", "CFF": "CFFA"}, datetime(2026, 10, 21, 13, 22, 6),
     {date(2026, 10, 21), date(2026, 10, 20)}),
    ("20261027", {"CON": "Cong An Nhan Dan"}, datetime(2026, 10, 27, 16, 2, 6),
     {date(2026, 10, 27), date(2026, 10, 26)}),
])
def test_saved_results_with_external_clubs(day, teams, created, dates):
    from tests.unit.scrapers.clubelo_fakes import external_results_html

    page = parse_results(external_results_html(day))
    assert page.rating_date == max(dates)
    assert page.page_created_at == created
    assert {r["match_date"] for r in page.rows} == dates
    found = {}
    for row in page.rows:
        for side in ("home", "away"):
            if row[f"{side}_tlc"] in teams:
                name = teams[row[f"{side}_tlc"]]
                assert row[f"{side}_name"] == name
                assert row[f"{side}_key"] == f"~:{name}"
                assert all(row[f"{side}_{k}"] is None for k in ("slug", "country", "rank"))
                assert row["match_date"] == page.rating_date
                found[row[f"{side}_tlc"]] = name
    assert found == teams


@pytest.mark.parametrize("old, new", [
    ('>CON<', '> <'),
    ('>Cong An Nhan Dan<', '> <'),
    ('class="max640"', 'class="NonAst"'),
    ('class="min641"', 'class="Ast"'),
    ('class="min481"', 'class="rank"'),
    ('class="min1081"', 'class="suffix"'),
    ('</td>', '<b>extra</b></td>'),
    ('<td class="l">', '<td class="l">unexpected'),
    ('>CON</span>', '>CON</span>unexpected'),
    ('>CON<', '><b>CON</b><'),
    ('<span class="min481"></span>', '<span class="min481"><small>1</small></span>'),
    ('<span class="max640">CON</span>', '<a><span class="max640">CON</span></a>'),
    ('<td class="l">', '<td class="l"><img src="/flag.png">'),
    ('<td class="l">', '<td class="l"><a href="/VNM"><img src="/flag.png"></a>'),
])
def test_external_results_unknown_markup_fails_closed(old, new):
    from tests.unit.scrapers.clubelo_fakes import external_results_html

    html = external_results_html("20261027")
    cell = re.search(r'<td class="l"> <span class="min481">.*?</td>', html).group()
    assert old in cell
    broken = html.replace(cell, cell.replace(old, new, 1), 1)
    with pytest.raises(LayoutChanged, match="C3 result team"):
        parse_results(broken)


def test_external_results_duplicate_keeps_first_row_and_key():
    from tests.unit.scrapers.clubelo_fakes import external_results_html

    html = external_results_html("20261027")
    row = next(r for r in re.findall(r'<tr>.*?</tr>', html) if 'Cong An Nhan Dan' in r)
    changed = row.replace('>2-3<', '>2-4<')
    assert changed != row
    page = parse_results(html.replace(row, row + changed))
    baseline = parse_results(html)
    assert page.duplicates == 1
    assert len(page.rows) == len(baseline.rows)
    assert [(r["match_date"], r["home_key"], r["away_key"], r["ft"]) for r in page.rows] == [
        (r["match_date"], r["home_key"], r["away_key"], r["ft"]) for r in baseline.rows]


# ---- /Fixtures (#1982) ------------------------------------------------------

LIVE_FIXTURES = Path(__file__).parents[2] / "fixtures" / "clubelo" / "20261030" / "Fixtures.html.gz"


def _live_fixtures_html() -> str:
    with gzip.open(LIVE_FIXTURES, "rt", encoding="utf-8") as fh:
        return fh.read()


def test_live_fixtures_parse_every_match():
    from datetime import datetime
    from scrapers.clubelo.parse import parse_fixtures

    page = parse_fixtures(_live_fixtures_html())
    assert page.rating_date == date(2026, 10, 30)
    assert page.page_created_at == datetime(2026, 10, 30, 16, 20, 19)
    assert len(page.rows) == 50 and [r["row_seq"] for r in page.rows] == list(range(50))
    assert len({r["competition"] for r in page.rows}) == 19
    assert sum(bool(r["home_slug"]) for r in page.rows) == 33
    first = page.rows[0]
    assert first["game_id"] == 1709689 and first["kickoff_utc"] == datetime(2026, 10, 30, 15, 0)
    assert (first["competition"], first["so_far_unit"]) == ("Regular Season", "Points")
    assert (first["home_key"], first["home_slug"], first["home_tlc"]) == (
        "~BUL:CSKA 1948 Sofia", None, "CSK")
    assert (first["home_so_far"], first["home_win_pct"], first["draw_pct"], first["away_win_pct"]) == (
        25.0, 68.3, 21.5, 10.2)
    assert (first["home_stake"], first["home_stake_chance"], first["home_stake_if_win"],
            first["home_stake_if_draw"], first["home_stake_if_loss"]) == (
        "Champion", "2.2", "2.8", "1.0", "0.5")
    assert (first["away_key"], first["away_stake"], first["away_stake_chance"]) == (
        "~BUL:Spartak Varna", "Bottom 3", "23.7")
    linked = next(r for r in page.rows if r["home_slug"] == "Shakhtar")
    assert (linked["home_key"], linked["home_country"], linked["home_rank"]) == ("Shakhtar", "UKR", 137)
    stakes = {r[f"{side}_stake"] for r in page.rows for side in ("home", "away")}
    assert {"Champion", "Relegation", "Round of 16", "Clausura Champion"} <= stakes
    shown = {r[f"{side}_stake_{n}"] for r in page.rows for side in ("home", "away")
             for n in ("chance", "if_win", "if_draw", "if_loss")}
    assert {"<0.1", "0"} <= shown and not any(v and v.endswith("%") for v in shown)


LIVE_FIXTURES_1102 = LIVE_FIXTURES.parents[1] / "20261102" / "Fixtures.html.gz"


def _fixtures_1102_html() -> str:
    with gzip.open(LIVE_FIXTURES_1102, "rt", encoding="utf-8") as fh:
        return fh.read()


def test_fixtures_with_a_played_game_and_sides_without_stake_parse_every_match():
    # 02.11: the page failed closed on both variants — the day's 50 matches lost
    from scrapers.clubelo.parse import parse_fixtures

    page = parse_fixtures(_fixtures_1102_html())
    assert page.rating_date == date(2026, 11, 1) and len(page.rows) == 50
    played = next(r for r in page.rows if r["game_id"] == 1736307)
    assert played["kickoff_utc"] is None
    assert (played["home_key"], played["away_slug"]) == ("Palermo", "l-r-vicenza")
    assert (played["home_win_pct"], played["draw_pct"], played["away_win_pct"]) == (57.9, 26.0, 16.1)
    assert sum(r["kickoff_utc"] is None for r in page.rows) == 1
    no_stake = next(r for r in page.rows if r["game_id"] == 1556399)
    assert all(no_stake[f"home_stake{n}"] is None
               for n in ("", "_chance", "_if_win", "_if_draw", "_if_loss"))
    assert (no_stake["away_stake"], no_stake["away_stake_chance"]) == ("Top 2", "0.1")
    assert sum(r["home_stake"] is None for r in page.rows) == 3
    assert sum(r["away_stake"] is None for r in page.rows) == 1


@pytest.mark.parametrize("old, new, check", [
    # a played game's cell that is not "<status> <score>"
    ('rowspan="2">FT<br/>3-1</td>', 'rowspan="2">FT<br/>3:1</td>', "F3 fixtures game 1736307: kick-off"),
    # a short home row whose stake cells are not empty
    ('<td></td><td></td><td></td><td></td></tr>', '<td>Top 2</td><td></td><td></td><td></td></tr>',
     "F2 fixtures row"),
])
def test_fixtures_new_variants_still_fail_closed(old, new, check):
    from scrapers.clubelo.parse import parse_fixtures

    html = _fixtures_1102_html()
    assert old in html
    with pytest.raises(LayoutChanged, match=check):
        parse_fixtures(html.replace(old, new, 1))


LIVE_FIXTURES_1109 = LIVE_FIXTURES.parents[1] / "20261109" / "Fixtures.html.gz"


def _fixtures_1109_html() -> str:
    with gzip.open(LIVE_FIXTURES_1109, "rt", encoding="utf-8") as fh:
        return fh.read()


def test_saved_1109_fixtures_with_upper_bound_parse_every_match():
    from datetime import datetime
    from scrapers.clubelo.parse import parse_fixtures

    page = parse_fixtures(_fixtures_1109_html())
    assert page.rating_date == date(2026, 11, 8)
    assert page.page_created_at == datetime(2026, 11, 9, 17, 42, 33)
    assert len(page.rows) == 50
    game = next(r for r in page.rows if r["game_id"] == 1700437)
    assert (game["home_stake"], game["home_stake_chance"], game["home_stake_if_win"],
            game["home_stake_if_draw"], game["home_stake_if_loss"]) == (
        "Relegation", ">99.9", "99.9", "100", "100")
    shown = {r[f"{side}_stake_{field}"] for r in page.rows for side in ("home", "away")
             for field in ("chance", "if_win", "if_draw", "if_loss")}
    bounds = {value for value in shown if value and value.startswith(("<", ">"))}
    assert bounds == {"<0.1", ">99.9"}
    assert not any(value and value.endswith("%") for value in shown)


def _home_row_1109(html: str) -> str:
    start = html.rfind("<tr", 0, html.find('data-live-status-game-id="1700437"'))
    end = html.find("</tr>", start)
    return html[start:end + 5]


@pytest.mark.parametrize("field, nth100", [
    ("home_stake_if_win", None),
    ("home_stake_if_draw", 1),
    ("home_stake_if_loss", 2),
])
def test_fixtures_upper_bound_in_win_draw_loss_positions_parses(field, nth100):
    from scrapers.clubelo.parse import parse_fixtures

    html = _fixtures_1109_html()
    upper = '<span class="min1081">&gt;99.9</span>'
    if nth100 is None:
        win = '<span class="min1081">99.9</span>'
        assert html.count(win) == 1
        html = html.replace(win, upper, 1)
    else:
        row = _home_row_1109(html)
        hundred = '<span class="min1081">100%</span>'
        assert row.count(hundred) == 2
        start = row.index(hundred) if nth100 == 1 else row.rindex(hundred)
        changed = row[:start] + upper + row[start + len(hundred):]
        html = html.replace(row, changed, 1)
    page = parse_fixtures(html)
    game = next(r for r in page.rows if r["game_id"] == 1700437)
    assert game[field] == ">99.9"
    assert game["home_stake_chance"] == ">99.9"


def test_fixtures_unknown_bound_marker_still_fails_closed():
    from scrapers.clubelo.parse import parse_fixtures

    html = _fixtures_1109_html()
    upper = '<span class="min1081">&gt;99.9</span>'
    assert upper in html
    with pytest.raises(LayoutChanged, match="F3 chance"):
        parse_fixtures(html.replace(upper, '<span class="min1081">≥99.9</span>', 1))


def test_empty_fixtures_page_is_data_truth():
    from scrapers.clubelo.parse import parse_fixtures

    page = parse_fixtures(fixture_html("Fixtures.html.gz"))
    assert page.rating_date == date(2026, 9, 22) and page.rows == []


@pytest.mark.parametrize("old, new, check", [
    ('<h1><a href="/2026-10-30/Fixtures">', '<h1><a href="/2026-10-30/Results">', "F1 h1"),
    ("<th>Game</th>", "<th>Match</th>", "F1 fixtures table headers"),
    ('data-live-status-game-id="1709689"', 'data-live-status-game-id="x1"', "F3 fixtures game id"),
    ('data-utc-time="2026-10-30T15:00Z"></span></span><span class="max960">',
     'data-utc-time="2026-10-30 15:00"></span></span><span class="max960">', "F3 fixtures game 1709689: kick-off"),
    ('<span class="min1081">68.3</span>', '<span class="min1081">78.3</span>', "do not sum to 100"),
    ('<span class="min1081">2.2</span>', '<span class="min1081">2,2</span>', "F3 chance"),
    ('<i>  Regular Season</i>', '<i></i>', "F2 fixtures section row without a name"),
])
def test_fixtures_layout_changes_fail_closed(old, new, check):
    from scrapers.clubelo.parse import parse_fixtures

    html = _live_fixtures_html()
    assert old in html
    with pytest.raises(LayoutChanged, match=check):
        parse_fixtures(html.replace(old, new, 1))


def test_fixtures_repeated_game_fails_closed():
    import re
    from scrapers.clubelo.parse import parse_fixtures

    html = _live_fixtures_html()
    second = re.findall(r'data-live-status-game-id="(\d+)"', html)[1]
    with pytest.raises(LayoutChanged, match="repeated"):
        parse_fixtures(html.replace('data-live-status-game-id="1709689"',
                                    f'data-live-status-game-id="{second}"', 1))


def test_synthetic_watch_fixture_is_not_the_live_layout():
    from scrapers.clubelo.parse import parse_fixtures

    with gzip.open(Path(__file__).parents[2] / "fixtures" / "clubelo" / "watch" / "Fixtures_rows.html.gz",
                   "rt", encoding="utf-8") as fh:
        with pytest.raises(LayoutChanged, match="F1"):
            parse_fixtures(fh.read())


@pytest.mark.parametrize("img_tag", [
    '<img alt="GER" src="/static/flags/deu.png" style="width:20px; opacity:0.8;">',
    '<img src="/static/flags/deu.png" alt="GER" width="20" height="14" fetchpriority="low">',
    '<img loading="lazy" alt="GER" src="/static/flags/deu.png">',
])
def test_elo_cell_lxml_accepts_reordered_or_extra_img_hints(ranking_html, img_tag):
    old = '<img src="/static/flags/deu.png" alt="GER"  style="width:20px; opacity:0.8;">'
    start = ranking_html.index("eloData = [")
    assert old in ranking_html[start:]
    changed = ranking_html[:start] + ranking_html[start:].replace(old, img_tag, 1)
    page = parse_ranking(changed)
    check_ranking(page)
    assert page.rows[0]["country"] == "GER"
    assert page.rows[0]["slug"] == "Bayern"
    assert page.rows[0]["rank"] == 1


@pytest.mark.parametrize("old, new", [
    ('<td class="l">', '<td class="l x">'),
    ('alt="GER"', ''),
    ('src="/static/flags/deu.png"', 'src=""'),
    ('<span class="min481">', '<span class="min641">'),
    ('<small> 1 </small>', '<small> 1 </small>extra'),
])
def test_elo_cell_lxml_still_rejects_structural_drift(ranking_html, old, new):
    start = ranking_html.index("eloData = [")
    assert old in ranking_html[start:]
    broken = ranking_html[:start] + ranking_html[start:].replace(old, new, 1)
    with pytest.raises(LayoutChanged, match="C3 eloData row 0 club cell"):
        parse_ranking(broken)
