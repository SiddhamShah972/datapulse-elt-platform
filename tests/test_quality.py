import pytest
import yaml

from datapulse.quality.checks import DataQualityError, QualityRunner, compile_check


@pytest.fixture
def seeded(warehouse):
    warehouse.execute("CREATE TABLE raw.parent AS SELECT * FROM (VALUES (1), (2)) t(id)")
    warehouse.execute(
        "CREATE TABLE raw.child AS SELECT * FROM (VALUES (1, 1, 'a', 5.0), (2, 1, 'b', -1.0), (2, 3, NULL, 7.0)) t(id, parent_id, status, amount)"
    )
    return warehouse


@pytest.mark.parametrize(
    "check,expected",
    [
        ({"type": "not_null", "column": "status"}, 1),
        ({"type": "unique", "column": "id"}, 1),
        ({"type": "accepted_values", "column": "status", "values": ["a"]}, 1),
        ({"type": "relationships", "column": "parent_id", "to": "raw.parent", "field": "id"}, 1),
        ({"type": "range", "column": "amount", "min": 0}, 1),
        ({"type": "row_count", "min": 5}, 1),
        ({"type": "expression", "expr": "amount < 10"}, 0),
    ],
)
def test_checks_count_failing_rows(seeded, check, expected):
    _, sql = compile_check("raw.child", check)
    assert seeded.scalar(sql) == expected


def test_runner_raises_on_error_and_persists_results(seeded, tmp_path):
    spec = {
        "checks": [
            {
                "table": "raw.child",
                "tests": [
                    {"type": "unique", "column": "id"},
                    {"type": "not_null", "column": "status", "severity": "warn"},
                ],
            }
        ]
    }
    path = tmp_path / "q.yml"
    path.write_text(yaml.safe_dump(spec))
    with pytest.raises(DataQualityError):
        QualityRunner(seeded, str(path)).run("run1")
    statuses = dict(seeded.execute("SELECT check_name, status FROM meta.dq_results"))
    assert statuses == {"unique_id": "fail", "not_null_status": "warn"}


def test_threshold_allows_known_issues(seeded, tmp_path):
    path = tmp_path / "q.yml"
    path.write_text(
        yaml.safe_dump(
            {"checks": [{"table": "raw.child", "tests": [{"type": "not_null", "column": "status", "max_failing_rows": 1}]}]}
        )
    )
    results = QualityRunner(seeded, str(path)).run("run1")
    assert results[0].status == "pass"
