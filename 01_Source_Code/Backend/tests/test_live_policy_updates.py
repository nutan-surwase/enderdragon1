from pathlib import Path
import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import policy_updates


def test_all_supplied_policy_snapshots_validate():
    for version in ("V2", "V3", "V4"):
        result = policy_updates.validate_snapshot(version)
        assert result["valid"] is True
        assert result["counts"]["test_cases"] == 8000


def test_invalid_v3_examples_are_rejected():
    for name in ("duplicate_id", "unknown_department", "unknown_field", "unsafe_closure"):
        result = policy_updates.validate_invalid_case(name)
        assert result["rejected"] is True
        assert result["error_count"] >= 1


def test_updates_must_be_applied_in_order_and_same_version_is_idempotent(tmp_path, monkeypatch):
    monkeypatch.setattr(policy_updates, "STATE_FILE", tmp_path / "active_policy.json")
    first = policy_updates.apply_version("V2")
    assert first["ok"] is True and first["active_version"] == "V2"
    repeat = policy_updates.apply_version("V2")
    assert repeat["ok"] is True and repeat["already_active"] is True
    skipped = policy_updates.apply_version("V4")
    assert skipped["ok"] is False
    assert policy_updates.active_version() == "V2"
    second = policy_updates.apply_version("V3")
    third = policy_updates.apply_version("V4")
    assert second["ok"] is True and third["ok"] is True


def test_required_answer_validation_obeys_active_schema():
    assert policy_updates.validate_answers("V4", "C001", {
        "landmark": "Bus stand", "access_blocked": True, "days_seen": 4
    })["valid"] is True
    missing = policy_updates.validate_answers("V4", "C001", {"landmark": "Bus stand"})
    assert missing["valid"] is False
    assert any("access_blocked" in item or "days_seen" in item for item in missing["errors"])


def test_store_reloads_live_category_department_and_sla_snapshot(tmp_path, monkeypatch):
    import agentic
    monkeypatch.setattr(policy_updates, "STATE_FILE", tmp_path / "active_policy.json")
    try:
        result = policy_updates.apply_version("V2")
        assert result["ok"] is True
        agentic.STORE.load()
        assert len(agentic.STORE.cats) == 40
        assert len(agentic.STORE.depts) == 28
        assert agentic.STORE.cats["C001"]["dept"] == "Road Inspection Cell"
        assert agentic.STORE.cats["C001"]["sla"] == 4
        assert len(agentic.STORE.local_rules) == 160
    finally:
        monkeypatch.undo()
        agentic.STORE.load()


def test_v4_narrowed_affected_sites_range_is_enforced():
    assert policy_updates.validate_field_answer("V4", "affected_sites", 100)[0] is True
    ok, reason = policy_updates.validate_field_answer("V4", "affected_sites", 101)
    assert ok is False and "1 and 100" in reason
