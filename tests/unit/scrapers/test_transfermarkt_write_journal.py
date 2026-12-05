from __future__ import annotations

from scrapers.transfermarkt import write_journal


def test_finish_intent_is_idempotent_when_intent_file_already_unlinked(monkeypatch, tmp_path):
    monkeypatch.setenv("TM_CORE_WRITE_JOURNAL_DIR", str(tmp_path / "journal"))
    intent_path = write_journal.save_intent(
        {"scope": "GB1:2627", "run_id": "run-1", "statement_protocol": 1},
        {"plans": []},
    )
    assert intent_path.exists()
    write_journal.finish_intent(intent_path)
    assert not intent_path.exists()
    # Second call after intent_path is already unlinked must be a clean no-op.
    write_journal.finish_intent(intent_path)
    assert write_journal._record_path("finished-identities", intent_path.stem).exists()
    assert write_journal.pending_intents({"scope": "GB1:2627"}) == []
