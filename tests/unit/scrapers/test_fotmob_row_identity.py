from datetime import date, datetime, timezone
from decimal import Decimal

import pandas as pd
import pytest

from scrapers.fotmob.row_identity import identity_value, multiset_signature, row_multiset


@pytest.mark.parametrize(("stored", "pending"), [(None, "false"), (False, "true"), ("false", '"false"'), ('{"x":1}', '{"x":2}')])
def test_1291_json_identity_still_rejects_changed_payload(stored, pending):
    assert row_multiset([{"fragment_json": stored}], ["fragment_json"], {}) != row_multiset(
        [{"fragment_json": pending}], ["fragment_json"], {},
    )


@pytest.mark.parametrize(('expected', 'persisted', 'kind'), [
    ('7', 7, 'BIGINT'),
    (7, '7', 'VARCHAR'),
    ('False', False, 'BOOLEAN'),
    (datetime(2026, 7, 1, 12), date(2026, 7, 1), 'DATE'),
    ('2026-07-01T12:00:00Z', datetime(2026, 7, 1, 12), 'TIMESTAMP(6)'),
    (datetime(2026, 7, 1, 12, tzinfo=timezone.utc), datetime(2026, 7, 1, 12), 'TIMESTAMP(6)'),
    (Decimal('1.235'), Decimal('1.24'), 'DECIMAL(8, 2)'),
    (pd.NA, None, 'VARCHAR'),
    (float('nan'), None, 'DOUBLE'),
])
def test_identity_matches_persisted_trino_scalar(expected, persisted, kind):
    assert identity_value(expected, kind) == identity_value(persisted, kind)


def test_identity_preserves_duplicate_multiplicity_and_ignores_row_order():
    left = row_multiset([{'id': '1'}, {'id': '2'}, {'id': '1'}], ['id'], {})
    same = row_multiset([{'id': '1'}, {'id': '1'}, {'id': '2'}], ['id'], {})
    fewer = row_multiset([{'id': '1'}, {'id': '2'}], ['id'], {})
    assert left == same
    assert left != fewer


def _read_signature(signature):
    """The reading rule of multiset_signature: 32 bytes, '#', digits up to ';' or the end."""

    multiset, position = {}, 0
    while position < len(signature):
        digest = signature[position:position + 32].hex()
        assert signature[position + 32:position + 33] == b"#"
        end = signature.find(b";", position + 33)
        end = len(signature) if end < 0 else end
        multiset[digest] = int(signature[position + 33:end])
        position = end + 1
    return multiset


def test_multiset_signature_is_an_exact_compact_form_of_the_multiset():
    rows = lambda *ids: [{'id': value} for value in ids]  # noqa: E731
    left = row_multiset(rows('1', '2', '1'), ['id'], {})
    same = row_multiset(rows('2', '1', '1'), ['id'], {})
    fewer = row_multiset(rows('1', '2'), ['id'], {})
    other = row_multiset(rows('1', '3'), ['id'], {})
    empty = row_multiset([], ['id'], {})
    signatures = {multiset_signature(multiset) for multiset in (left, same, fewer, other, empty)}
    assert multiset_signature(left) == multiset_signature(same)
    assert len(signatures) == 4, "multiplicity, another digest and emptiness must all differ"
    assert multiset_signature(empty) == b""
    # Per row: the digest's 32 bytes, a separator, the multiplicity; rows are separated too.
    assert len(multiset_signature(left)) == 2 * 34 + 1
    assert len(multiset_signature(row_multiset(rows(*[str(i) for i in range(10)]), ['id'], {}))) == 10 * 34 + 9


@pytest.mark.parametrize(('digests', 'counts'), [
    (['23' * 32, '3b' * 32], [1, 1]),  # digests made of the separator bytes only
    (['233b' * 16, '3b23' * 16, '0123456789abcdef' * 4], [1, 2, 12]),
    (['00' * 32], [300]),
])
def test_multiset_signature_reads_back_even_when_a_digest_contains_separator_bytes(digests, counts):
    multiset = dict(zip(digests, counts))
    signature = multiset_signature(multiset)
    assert _read_signature(signature) == multiset
    for digest, count in multiset.items():
        changed = dict(multiset)
        changed[digest] = count + 1
        assert multiset_signature(changed) != signature, "a multiplicity is part of the form"
        assert _read_signature(multiset_signature(changed)) == changed


@pytest.mark.parametrize(('value', 'kind'), [
    (True, 'BIGINT'), (1.5, 'BIGINT'), (Decimal('1.5'), 'INTEGER'),
    (True, 'DOUBLE'), (False, 'REAL'),
])
def test_identity_refuses_values_the_physical_writer_would_reject(value, kind):
    with pytest.raises(ValueError, match='incompatible'):
        identity_value(value, kind)
