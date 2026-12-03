"""Build and resume real Delta observations, retaining one original measurement each."""
import json

import pytest

from evaluation import corpus
from pipelines.replay import digest

pytestmark = pytest.mark.integration


def read_rows(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def test_smoke_corpus_resume_publication_and_integrity(tmp_path, monkeypatch):
    root = tmp_path / "corpus"
    result = corpus.build(root, profile="smoke", max_new_runs=2)
    assert result == {"status": "incomplete", "completed": 2, "planned": 6}
    assert not (root / "dataset.json").exists()
    assert not (root / "features.jsonl").exists()
    original_reports = {path.name: path.read_bytes() for path in (root / "pipeline/metrics").glob("*.json")}
    # Simulate an interruption after the third batch commits but before event export.
    real_write = corpus.immutable_write
    with monkeypatch.context() as patch:
        def fail_export(path, content):
            if path.name == "c1-smoke-0003.json" and path.parent.name == "events":
                raise OSError("Injected export interruption")
            real_write(path, content)
        patch.setattr(corpus, "immutable_write", fail_export)
        with pytest.raises(OSError, match="Injected"):
            corpus.build(root, profile="smoke")
    assert not (root / "dataset.json").exists()
    assert len(list((root / "pipeline/batches").glob("*.json"))) == 3
    summary = corpus.build(root, profile="smoke")
    assert summary["status"] == "complete" and summary["observations"] == 6
    features = read_rows(root / "features.jsonl")
    labels = read_rows(root / "labels.jsonl")
    index = read_rows(root / "index.jsonl")
    assert len(features) == len(labels) == len(index) == 6
    assert len({row["observation_id"] for row in features}) == 6
    assert {row["observation_id"] for row in features} == {row["observation_id"] for row in labels}
    assert all(set(row) == {"observation_id", *summary["feature_columns"]} for row in features)
    assert all(row["input_count"] == row["valid_count"] + row["quarantined_count"] for row in features)
    empty_id = next(row["observation_id"] for row in labels if row["scenario"] == "empty_batch")
    empty = next(row for row in features if row["observation_id"] == empty_id)
    assert empty["input_count"] == 0 and empty["quarantined_rate"] is None
    assert next(row for row in index if row["observation_id"] == empty_id)["status"] == "completed"
    null_id = next(row["observation_id"] for row in labels if row["scenario"] == "null_customer_spike")
    assert next(row for row in features if row["observation_id"] == null_id)["null_customer_id_rate"] > 0
    assert len(list((root / "pipeline/metrics").glob("*.json"))) == 6
    for name, content in original_reports.items():
        assert (root / "pipeline/metrics" / name).read_bytes() == content
    for relative, checksum in summary["artifacts"].items():
        assert digest(root / relative) == checksum
    before = (root / "dataset.json").read_bytes()
    import pipelines.spark
    monkeypatch.setattr(pipelines.spark, "create_local_spark", lambda *args: pytest.fail("Completed build must not start Spark"))
    assert corpus.build(root, profile="smoke") == summary
    assert (root / "dataset.json").read_bytes() == before
    # Altered labels must not be silently regenerated or accepted.
    (root / "labels.jsonl").write_text("{}\n")
    with pytest.raises(ValueError, match="artifact changed"):
        corpus.build(root, profile="smoke")
