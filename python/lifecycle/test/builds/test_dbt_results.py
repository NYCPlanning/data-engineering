"""dcpy.lifecycle.builds.dbt_results: per-node results from dbt's JSON log."""

import json

from dcpy.lifecycle.builds import dbt_results


def _node_finished(unique_id: str, status: str, seconds: float) -> str:
    return json.dumps(
        {
            "info": {"name": "NodeFinished", "ts": "2026-12-07T12:00:01Z"},
            "data": {
                "node_info": {
                    "unique_id": unique_id,
                    "resource_type": "model",
                    "node_status": status,
                    "node_started_at": "2026-12-07T12:00:00.000000",
                    "node_finished_at": "2026-12-07T12:00:01.500000",
                },
                "run_result": {"status": status, "execution_time": seconds},
            },
        }
    )


def test_read_collects_finished_nodes_in_order(tmp_path):
    lines = [
        json.dumps({"info": {"name": "MainReportVersion"}, "data": {}}),
        _node_finished("model.p.stg_a", "success", 1.23456),
        "not json",
        _node_finished("model.p.product_b", "error", 0.5),
    ]
    (tmp_path / dbt_results.LOG_FILE).write_text("\n".join(lines) + "\n")

    results = dbt_results.read(tmp_path)
    assert [(r.unique_id, r.status, r.seconds) for r in results] == [
        ("model.p.stg_a", "success", 1.235),
        ("model.p.product_b", "error", 0.5),
    ]
    assert results[0].resource_type == "model"
    assert results[0].started_at is not None and results[0].finished_at is not None


def test_read_without_a_log(tmp_path):
    assert dbt_results.read(tmp_path) == []


def test_log_env_starts_a_fresh_json_log(tmp_path, monkeypatch):
    monkeypatch.setattr(
        dbt_results, "log_dir", lambda product, build: tmp_path / "logs"
    )
    (tmp_path / "logs").mkdir()
    (tmp_path / "logs" / dbt_results.LOG_FILE).write_text("old")
    env = dbt_results.log_env("p", "b")
    assert env == {
        "DBT_LOG_PATH": str(tmp_path / "logs"),
        "DBT_LOG_FORMAT_FILE": "json",
    }
    assert not (tmp_path / "logs" / dbt_results.LOG_FILE).exists()
