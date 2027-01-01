"""Temporal club membership intervals for Transfermarkt players (#2886).

Reconstructs `(tm_player_id, club_id, valid_from, valid_to, membership_kind)` from
`transfermarkt_squad_memberships` and `transfermarkt_transfer_events`:
- Loans produce overlapping intervals: `loan` at the destination club AND
  `parent_club_during_loan` at the parent club (never overwriting the parent club).
- Mid-season / winter permanent transfers close the outgoing interval at `transfer_date`
  and open the incoming interval from `transfer_date` (keeping both clubs intact).
- Loan ends close the loan interval and continue/reopen the parent club interval.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Mapping, Sequence

from identity.backbone_models import parse_iso_date
from identity.contracts import normalize_season


@dataclass(frozen=True, slots=True)
class TMEditionWindow:
    """Season date window derived from transfermarkt_competition_editions."""

    competition_id: str
    edition_id: str
    season_slug: str
    season_format: str
    start_date: date
    end_date: date

    @property
    def canonical_season_key(self) -> str:
        try:
            key, _phase, _fmt = normalize_season(
                self.season_slug,
                source_system="slug_split" if self.season_format == "split_year" else "calendar",
            )
            return key
        except ValueError:
            return str(self.season_slug)


@dataclass(frozen=True, slots=True)
class TMSquadMembershipInput:
    """Normalized row from iceberg.silver.transfermarkt_squad_memberships."""

    competition_id: str
    edition_id: str
    season_slug: str
    club_id: int
    player_id: int
    club_name: str | None = None
    player_name: str | None = None
    shirt_number: int | None = None
    joined_at: date | None = None
    signed_from_club_id: int | None = None
    is_on_loan: bool = False
    loan_from_club_id: int | None = None
    loan_from_club_name: str | None = None
    loan_until: date | None = None
    nationality_secondary: str | None = None


@dataclass(frozen=True, slots=True)
class TMTransferEventInput:
    """Normalized row from iceberg.silver.transfermarkt_transfer_events."""

    transfer_id: str
    player_id: int
    transfer_date: date | None
    event_season: str | None
    from_club_id: int | None
    to_club_id: int | None
    fee_kind: str
    is_loan_end: bool = False
    is_upcoming: bool = False
    from_club_name: str | None = None
    to_club_name: str | None = None
    from_is_special: bool = False
    to_is_special: bool = False


@dataclass(frozen=True, slots=True)
class TMMembershipInterval:
    """One temporal club stint for a Transfermarkt player."""

    tm_player_id: int
    club_id: int
    valid_from: date
    valid_to: date
    membership_kind: str  # squad | loan | parent_club_during_loan | transfer_in | transfer_out
    source: str  # squad_memberships | transfer_events | merged
    season_keys: tuple[str, ...] = ()
    shirt_number: int | None = None
    canonical_team_entity_id: str | None = None
    canonical_club_entity_id: str | None = None
    club_name: str | None = None


@dataclass(frozen=True)
class IntervalOverlapResult:
    """Overlap assessment between a TM player's intervals and a canonical player's appearances."""

    has_direct_team_overlap: bool
    has_parent_club_overlap: bool
    has_loan_overlap: bool
    overlapping_team_ids: tuple[str, ...]
    overlapping_club_ids: tuple[str, ...]
    overlap_days: int
    overlap_score: float


def derive_edition_window(
    competition_id: str,
    edition_id: str,
    season_slug: str,
    season_format: str | None,
    start_date_raw: date | str | None,
    end_date_raw: date | str | None,
    edition_end_date_raw: date | str | None,
) -> TMEditionWindow:
    """Compute a bounded [start_date, end_date] window for one TM edition."""
    fmt = (season_format or "split_year").strip().lower()
    end_dt = parse_iso_date(end_date_raw) or parse_iso_date(edition_end_date_raw)
    start_dt = parse_iso_date(start_date_raw)

    slug_s = str(season_slug or edition_id or "").strip()
    if end_dt is None:
        if fmt == "single_year" and slug_s.isdigit() and len(slug_s) == 4:
            end_dt = date(int(slug_s), 12, 31)
        elif str(edition_id).isdigit() and len(str(edition_id)) == 4:
            end_dt = date(int(str(edition_id)) + 1, 6, 30)
        else:
            end_dt = date(2027, 6, 30)

    if start_dt is None:
        if fmt == "single_year":
            start_dt = date(end_dt.year, 1, 1)
        else:
            start_dt = date(end_dt.year - 1, 7, 1)

    if start_dt > end_dt:
        start_dt = date(end_dt.year, 1, 1) if fmt == "single_year" else date(end_dt.year - 1, 7, 1)

    return TMEditionWindow(
        competition_id=str(competition_id).strip().upper(),
        edition_id=str(edition_id).strip(),
        season_slug=slug_s,
        season_format=fmt,
        start_date=start_dt,
        end_date=end_dt,
    )


def _season_window_from_slug(season_slug: str | None) -> tuple[date, date, str]:
    s = str(season_slug or "").strip()
    if len(s) == 4 and s.isdigit():
        hi, lo = int(s[:2]), int(s[2:])
        if lo == (hi + 1) % 100:
            y1 = (1900 if hi >= 70 else 2000) + hi
            return date(y1, 7, 1), date(y1 + 1, 6, 30), f"{y1}-{lo:02d}"
        yr = int(s)
        if 1990 <= yr <= 2100:
            return date(yr, 1, 1), date(yr, 12, 31), str(yr)
    return date(2025, 7, 1), date(2026, 6, 30), s or "2025-26"


def _canonical_season_keys_for_range(start_dt: date, end_dt: date) -> tuple[str, ...]:
    keys: set[str] = set()
    for yr in range(start_dt.year - 1, end_dt.year + 1):
        # Split-year season (Jul Y .. Jun Y+1)
        sp_s, sp_e = date(yr, 7, 1), date(yr + 1, 6, 30)
        if start_dt <= sp_e and end_dt >= sp_s:
            keys.add(f"{yr}-{(yr + 1) % 100:02d}")
        # Calendar-year season (Jan Y .. Dec Y)
        cy_s, cy_e = date(yr, 1, 1), date(yr, 12, 31)
        if start_dt <= cy_e and end_dt >= cy_s:
            keys.add(str(yr))
    return tuple(sorted(keys))


def _coalesce_intervals(raw: Sequence[TMMembershipInterval]) -> list[TMMembershipInterval]:
    """Merge overlapping/adjacent intervals for the same (player, club, membership_kind)."""
    grouped: dict[tuple[int, int, str], list[TMMembershipInterval]] = defaultdict(list)
    for iv in raw:
        grouped[(iv.tm_player_id, iv.club_id, iv.membership_kind)].append(iv)

    out: list[TMMembershipInterval] = []
    for key in sorted(grouped):
        items = sorted(grouped[key], key=lambda x: (x.valid_from, x.valid_to))
        cur = items[0]
        season_set = set(cur.season_keys)
        shirt = cur.shirt_number
        cname = cur.club_name
        src_set = {cur.source}
        for nxt in items[1:]:
            if nxt.valid_from <= cur.valid_to + timedelta(days=1):
                new_end = max(cur.valid_to, nxt.valid_to)
                season_set.update(nxt.season_keys)
                if shirt is None and nxt.shirt_number is not None:
                    shirt = nxt.shirt_number
                if not cname and nxt.club_name:
                    cname = nxt.club_name
                src_set.add(nxt.source)
                cur = TMMembershipInterval(
                    tm_player_id=cur.tm_player_id,
                    club_id=cur.club_id,
                    valid_from=cur.valid_from,
                    valid_to=new_end,
                    membership_kind=cur.membership_kind,
                    source="merged" if len(src_set) > 1 else cur.source,
                    season_keys=tuple(sorted(season_set)),
                    shirt_number=shirt,
                    canonical_team_entity_id=cur.canonical_team_entity_id or nxt.canonical_team_entity_id,
                    canonical_club_entity_id=cur.canonical_club_entity_id or nxt.canonical_club_entity_id,
                    club_name=cname,
                )
            else:
                out.append(cur)
                cur = nxt
                season_set = set(cur.season_keys)
                shirt = cur.shirt_number
                cname = cur.club_name
                src_set = {cur.source}
        out.append(cur)
    return sorted(out, key=lambda x: (x.tm_player_id, x.valid_from, x.valid_to, x.club_id, x.membership_kind))


def build_tm_membership_intervals(
    squad_memberships: Sequence[TMSquadMembershipInput],
    transfer_events: Sequence[TMTransferEventInput],
    *,
    editions: Mapping[tuple[str, str], TMEditionWindow] | None = None,
    tm_club_to_team_eid: Mapping[int, str] | None = None,
    tm_club_to_club_eid: Mapping[int, str] | None = None,
    as_of_date: date | None = None,
) -> dict[int, list[TMMembershipInterval]]:
    """Build coalesced overlapping membership intervals keyed by `tm_player_id`."""
    edition_map = editions or {}
    team_map = tm_club_to_team_eid or {}
    club_map = tm_club_to_club_eid or {}
    cutoff = as_of_date or date(2026, 12, 31)

    raw_by_player: dict[int, list[TMMembershipInterval]] = defaultdict(list)

    # 1. Seed intervals from squad memberships (preserving parent club during loans!).
    for sm in sorted(
        squad_memberships,
        key=lambda r: (r.player_id, r.season_slug, r.club_id, r.competition_id),
    ):
        ed = edition_map.get((sm.competition_id.upper(), str(sm.edition_id)))
        if ed is not None:
            s_start, s_end, s_key = ed.start_date, ed.end_date, ed.canonical_season_key
        else:
            s_start, s_end, s_key = _season_window_from_slug(sm.season_slug)

        v_from = s_start
        if sm.joined_at is not None and s_start <= sm.joined_at <= s_end:
            v_from = sm.joined_at
        v_to = s_end
        if sm.is_on_loan and sm.loan_until is not None and sm.loan_until >= v_from:
            v_to = max(v_from, sm.loan_until)

        kind = "loan" if sm.is_on_loan else "squad"
        raw_by_player[sm.player_id].append(
            TMMembershipInterval(
                tm_player_id=sm.player_id,
                club_id=sm.club_id,
                valid_from=v_from,
                valid_to=v_to,
                membership_kind=kind,
                source="squad_memberships",
                season_keys=tuple(sorted({s_key, *_canonical_season_keys_for_range(v_from, v_to)})),
                shirt_number=sm.shirt_number,
                canonical_team_entity_id=team_map.get(sm.club_id),
                canonical_club_entity_id=club_map.get(sm.club_id),
                club_name=sm.club_name,
            )
        )

        # CRITICAL: Never erase the parent club when a player is on loan!
        if sm.is_on_loan and sm.loan_from_club_id is not None and sm.loan_from_club_id != sm.club_id:
            raw_by_player[sm.player_id].append(
                TMMembershipInterval(
                    tm_player_id=sm.player_id,
                    club_id=sm.loan_from_club_id,
                    valid_from=s_start,
                    valid_to=max(s_end, v_to),
                    membership_kind="parent_club_during_loan",
                    source="squad_memberships",
                    season_keys=tuple(sorted({s_key, *_canonical_season_keys_for_range(s_start, max(s_end, v_to))})),
                    shirt_number=None,
                    canonical_team_entity_id=team_map.get(sm.loan_from_club_id),
                    canonical_club_entity_id=club_map.get(sm.loan_from_club_id),
                    club_name=sm.loan_from_club_name,
                )
            )

    # 2. Refine intervals chronologically from transfer events (loans, loan_ends, winter transfers).
    events_by_player: dict[int, list[TMTransferEventInput]] = defaultdict(list)
    for ev in transfer_events:
        if ev.transfer_date is None:
            continue
        events_by_player[ev.player_id].append(ev)

    for pid, evs in sorted(events_by_player.items()):
        evs_sorted = sorted(evs, key=lambda e: (e.transfer_date, 0 if e.is_loan_end else 1, e.transfer_id))
        intervals = raw_by_player[pid]

        # Pre-index upcoming loan_end dates per (loan_club, parent_club) so active loans are bounded.
        loan_end_caps: dict[tuple[int, int], list[date]] = defaultdict(list)
        for ev in evs_sorted:
            if (ev.is_loan_end or ev.fee_kind == "loan_end") and ev.from_club_id and ev.to_club_id:
                loan_end_caps[(ev.from_club_id, ev.to_club_id)].append(ev.transfer_date)

        for ev in evs_sorted:
            td = ev.transfer_date
            assert td is not None
            is_end = bool(ev.is_loan_end or ev.fee_kind == "loan_end")
            is_loan = bool(ev.fee_kind == "loan" and not is_end)

            # Skip future permanent/loan starts beyond cutoff; DO allow future loan_end to cap active loans.
            if ev.is_upcoming and td > cutoff and not is_end:
                continue

            ev_s_start, ev_s_end, ev_s_key = _season_window_from_slug(ev.event_season)

            if is_loan:
                # Open loan interval at to_club_id and preserve overlapping parent_club_during_loan at from_club_id.
                cap_end = max(ev_s_end, td)
                if ev.from_club_id and ev.to_club_id:
                    future_ends = [d for d in loan_end_caps.get((ev.to_club_id, ev.from_club_id), ()) if d >= td]
                    if future_ends:
                        cap_end = min(future_ends)
                if ev.to_club_id and not ev.to_is_special:
                    intervals.append(
                        TMMembershipInterval(
                            tm_player_id=pid,
                            club_id=ev.to_club_id,
                            valid_from=td,
                            valid_to=max(td, cap_end),
                            membership_kind="loan",
                            source="transfer_events",
                            season_keys=tuple(sorted({ev_s_key, *_canonical_season_keys_for_range(td, max(td, cap_end))})),
                            canonical_team_entity_id=team_map.get(ev.to_club_id),
                            canonical_club_entity_id=club_map.get(ev.to_club_id),
                            club_name=ev.to_club_name,
                        )
                    )
                if ev.from_club_id and not ev.from_is_special:
                    p_start = min(ev_s_start, td)
                    p_end = max(ev_s_end, cap_end)
                    intervals.append(
                        TMMembershipInterval(
                            tm_player_id=pid,
                            club_id=ev.from_club_id,
                            valid_from=p_start,
                            valid_to=p_end,
                            membership_kind="parent_club_during_loan",
                            source="transfer_events",
                            season_keys=tuple(sorted({ev_s_key, *_canonical_season_keys_for_range(p_start, p_end)})),
                            canonical_team_entity_id=team_map.get(ev.from_club_id),
                            canonical_club_entity_id=club_map.get(ev.from_club_id),
                            club_name=ev.from_club_name,
                        )
                    )
            elif is_end:
                # Close active loan interval at from_club_id on transfer_date;
                # continue/reopen permanent interval at to_club_id from transfer_date.
                if ev.from_club_id:
                    updated: list[TMMembershipInterval] = []
                    for iv in intervals:
                        if iv.club_id == ev.from_club_id and iv.membership_kind == "loan" and iv.valid_from <= td < iv.valid_to:
                            updated.append(
                                TMMembershipInterval(
                                    tm_player_id=iv.tm_player_id,
                                    club_id=iv.club_id,
                                    valid_from=iv.valid_from,
                                    valid_to=td,
                                    membership_kind=iv.membership_kind,
                                    source="merged",
                                    season_keys=iv.season_keys,
                                    shirt_number=iv.shirt_number,
                                    canonical_team_entity_id=iv.canonical_team_entity_id,
                                    canonical_club_entity_id=iv.canonical_club_entity_id,
                                    club_name=iv.club_name,
                                )
                            )
                        else:
                            updated.append(iv)
                    intervals = updated
                if ev.to_club_id and not ev.to_is_special and td <= cutoff:
                    intervals.append(
                        TMMembershipInterval(
                            tm_player_id=pid,
                            club_id=ev.to_club_id,
                            valid_from=td,
                            valid_to=max(td, ev_s_end),
                            membership_kind="transfer_in",
                            source="transfer_events",
                            season_keys=tuple(sorted({ev_s_key, *_canonical_season_keys_for_range(td, max(td, ev_s_end))})),
                            canonical_team_entity_id=team_map.get(ev.to_club_id),
                            canonical_club_entity_id=club_map.get(ev.to_club_id),
                            club_name=ev.to_club_name,
                        )
                    )
            else:
                # Permanent transfer (including winter / mid-season transfers!).
                # Trim outgoing permanent interval at transfer_date (keep first half of season intact!).
                if ev.from_club_id and not ev.from_is_special:
                    has_from_cover = False
                    updated = []
                    for iv in intervals:
                        if (
                            iv.club_id == ev.from_club_id
                            and iv.membership_kind in ("squad", "transfer_in")
                            and iv.valid_from < td < iv.valid_to
                        ):
                            has_from_cover = True
                            updated.append(
                                TMMembershipInterval(
                                    tm_player_id=iv.tm_player_id,
                                    club_id=iv.club_id,
                                    valid_from=iv.valid_from,
                                    valid_to=td,
                                    membership_kind=iv.membership_kind,
                                    source="merged",
                                    season_keys=iv.season_keys,
                                    shirt_number=iv.shirt_number,
                                    canonical_team_entity_id=iv.canonical_team_entity_id,
                                    canonical_club_entity_id=iv.canonical_club_entity_id,
                                    club_name=iv.club_name,
                                )
                            )
                        else:
                            if iv.club_id == ev.from_club_id and iv.valid_from <= td:
                                has_from_cover = True
                            updated.append(iv)
                    intervals = updated
                    if not has_from_cover:
                        o_start = min(ev_s_start, td - timedelta(days=1))
                        intervals.append(
                            TMMembershipInterval(
                                tm_player_id=pid,
                                club_id=ev.from_club_id,
                                valid_from=o_start,
                                valid_to=td,
                                membership_kind="transfer_out",
                                source="transfer_events",
                                season_keys=tuple(sorted({ev_s_key, *_canonical_season_keys_for_range(o_start, td)})),
                                canonical_team_entity_id=team_map.get(ev.from_club_id),
                                canonical_club_entity_id=club_map.get(ev.from_club_id),
                                club_name=ev.from_club_name,
                            )
                        )
                if ev.to_club_id and not ev.to_is_special:
                    # Keep incoming interval starting at transfer_date (winter arrival keeps both clubs!).
                    i_end = max(ev_s_end, td)
                    intervals.append(
                        TMMembershipInterval(
                            tm_player_id=pid,
                            club_id=ev.to_club_id,
                            valid_from=td,
                            valid_to=i_end,
                            membership_kind="transfer_in",
                            source="transfer_events",
                            season_keys=tuple(sorted({ev_s_key, *_canonical_season_keys_for_range(td, i_end)})),
                            canonical_team_entity_id=team_map.get(ev.to_club_id),
                            canonical_club_entity_id=club_map.get(ev.to_club_id),
                            club_name=ev.to_club_name,
                        )
                    )

        raw_by_player[pid] = intervals

    result: dict[int, list[TMMembershipInterval]] = {}
    for pid in sorted(raw_by_player):
        result[pid] = _coalesce_intervals(raw_by_player[pid])
    return result


def interval_overlaps_appearances(
    intervals: Sequence[TMMembershipInterval],
    canon_appearances: Sequence[tuple[str | None, str | None, date]],
    *,
    grace_days: int = 14,
) -> IntervalOverlapResult:
    """Evaluate temporal club overlap between TM intervals and canonical appearances.

    `canon_appearances` items are `(canonical_team_entity_id, canonical_club_entity_id, match_date_utc)`.
    """
    grace = timedelta(days=grace_days)
    direct_hit = False
    parent_hit = False
    loan_hit = False
    hit_teams: set[str] = set()
    hit_clubs: set[str] = set()
    hit_dates: set[date] = set()

    for team_eid, club_eid, mdate in canon_appearances:
        if not team_eid and not club_eid:
            continue
        for iv in intervals:
            if not ((iv.valid_from - grace) <= mdate <= (iv.valid_to + grace)):
                continue
            team_match = bool(team_eid and iv.canonical_team_entity_id and team_eid == iv.canonical_team_entity_id)
            club_match = bool(club_eid and iv.canonical_club_entity_id and club_eid == iv.canonical_club_entity_id)
            if not (team_match or club_match):
                continue
            hit_dates.add(mdate)
            if team_match and team_eid:
                hit_teams.add(team_eid)
            if club_match and club_eid:
                hit_clubs.add(club_eid)
            if iv.membership_kind == "loan":
                loan_hit = True
                direct_hit = True
            elif iv.membership_kind == "parent_club_during_loan":
                parent_hit = True
            else:
                direct_hit = True

    total = max(len(canon_appearances), 1)
    overlap_score = 0.0
    if direct_hit:
        overlap_score = min(1.0, 0.70 + 0.30 * (len(hit_dates) / total))
    elif parent_hit:
        overlap_score = min(0.85, 0.55 + 0.30 * (len(hit_dates) / total))

    return IntervalOverlapResult(
        has_direct_team_overlap=direct_hit,
        has_parent_club_overlap=parent_hit,
        has_loan_overlap=loan_hit,
        overlapping_team_ids=tuple(sorted(hit_teams)),
        overlapping_club_ids=tuple(sorted(hit_clubs)),
        overlap_days=len(hit_dates),
        overlap_score=round(overlap_score, 4),
    )
