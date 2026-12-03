"""Recipe reproducibility, split isolation and source ground truth without a JVM."""
from collections import Counter
import csv
from datetime import date
import json

import pytest

from evaluation.corpus import INCIDENTS, immutable_write, prepare, specifications


def test_full_recipe_split_and_ordering():
    specs = specifications()
    assert len(specs) == 48
    assert Counter(spec["split"] for spec in specs) == {"baseline": 24, "validation": 12, "test": 12}
    assert Counter(spec["scenario"] for spec in specs) == {"healthy": 36, **{name: 2 for name in INCIDENTS}}
    assert len({spec["generation"]["seed"] for spec in specs}) == 48
    assert len({spec["observation_id"] for spec in specs}) == 48
    assert all(not spec["is_incident"] for spec in specs[:24])
    assert [spec["logical_date"] for spec in specs] == sorted(spec["logical_date"] for spec in specs)
    assert all("healthy" not in spec["observation_id"] and "spike" not in spec["observation_id"] for spec in specs)
    assert specifications() == specs
    assert specifications(seed=7) != specs


def test_preparation_is_byte_reproducible_and_keeps_source_counts(tmp_path):
    first, second = tmp_path / "one", tmp_path / "two"
    plan = prepare(first)
    assert prepare(second) == plan
    assert (first / "plan.json").read_bytes() == (second / "plan.json").read_bytes()
    timestamp = (first / "plan.json").stat().st_mtime_ns
    assert prepare(first) == plan
    assert (first / "plan.json").stat().st_mtime_ns == timestamp
    for spec in plan["observations"]:
        path = first / "source" / f"{spec['observation_id']}.csv"
        assert path.read_bytes() == (second / "source" / path.name).read_bytes()
        with path.open(newline="") as stream:
            rows = list(csv.DictReader(stream))
        assert len(rows) == spec["expected_source_counts"]["input_count"]
        assert all(row["transaction_timestamp"].startswith(spec["logical_date"] + "T") for row in rows)
        assert date.fromisoformat(spec["logical_date"])
    assert not (first / "dataset.json").exists()


def test_changed_configuration_and_tampering_are_rejected(tmp_path):
    plan = prepare(tmp_path, profile="smoke")
    before = (tmp_path / "plan.json").read_bytes()
    with pytest.raises(ValueError, match="configuration"):
        prepare(tmp_path, seed=9, profile="smoke")
    assert (tmp_path / "plan.json").read_bytes() == before
    source = tmp_path / "source" / f"{plan['observations'][0]['observation_id']}.csv"
    source.write_bytes(source.read_bytes() + b"\n")
    with pytest.raises(FileExistsError, match="different data"):
        prepare(tmp_path, profile="smoke")


def test_partial_or_conflicting_artifact_never_replaces_evidence(tmp_path):
    path = tmp_path / "artifact.json"
    immutable_write(path, b'{"a":1}\n')
    with pytest.raises(ValueError, match="Conflicting"):
        immutable_write(path, b'{"a":2}\n')
    assert json.loads(path.read_text()) == {"a": 1}
    assert list(tmp_path.iterdir()) == [path]


@pytest.mark.parametrize("seed", [-1, True, 2**32])
def test_invalid_seed(seed):
    with pytest.raises(ValueError): specifications(seed=seed)
