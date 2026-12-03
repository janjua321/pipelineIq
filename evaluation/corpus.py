"""Prepare, execute and verify a versioned synthetic evaluation corpus."""
import argparse
from collections import Counter
import csv
from dataclasses import asdict
from datetime import date, timedelta
from decimal import Decimal
from importlib.metadata import version
import json
import os
from pathlib import Path
import platform
import random
from uuid import uuid4

from monitoring.events import dumps_event, loads_json
from pipelines.generate import GenerationConfig, write_batch
from pipelines.monitoring import adapt_report
from pipelines.replay import batch_lock, digest, verify_manifest

RECIPE_VERSION = "c1-v1"
DEFAULT_SEED = 20261203
INCIDENTS = ("duplicate_spike", "null_customer_spike", "invalid_amount_spike", "volume_drop", "mixed_quality", "empty_batch")
COUNT_FIELDS = ("input_count", "valid_count", "quarantined_count", "duplicate_count", "null_customer_id_count", "invalid_amount_count")
RATE_FIELDS = ("quarantined_count", "duplicate_count", "null_customer_id_count", "invalid_amount_count")


def encoded(value: object) -> bytes:
    return (json.dumps(value, sort_keys=True, indent=2, allow_nan=False) + "\n").encode()


def immutable_write(path: Path, content: bytes) -> None:
    """Create a complete artifact once; never replace conflicting evidence."""
    if path.exists():
        if path.read_bytes() != content:
            raise ValueError(f"Conflicting artifact: {path}; preserve it and choose a new root")
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{uuid4()}.tmp")
    try:
        temporary.write_bytes(content)
        try:
            os.link(temporary, path)
        except FileExistsError:
            if path.read_bytes() != content:
                raise ValueError(f"Conflicting artifact: {path}") from None
    finally:
        temporary.unlink(missing_ok=True)


def specifications(seed: int = DEFAULT_SEED, profile: str = "full") -> list[dict]:
    if type(seed) is not int or not 0 <= seed <= 2**32 - 1:
        raise ValueError("seed must be an integer between 0 and 2**32-1")
    if profile not in ("full", "smoke"):
        raise ValueError("profile must be full or smoke")
    schedule = [("baseline", "healthy")] * (24 if profile == "full" else 2)
    for split in ("validation", "test"):
        cases = INCIDENTS if profile == "full" else (("null_customer_spike",) if split == "validation" else ("empty_batch",))
        for scenario in cases:
            schedule += [(split, "healthy"), (split, scenario)]
    rng = random.Random(seed)
    result = []
    for index, (split, scenario) in enumerate(schedule, 1):
        rows = rng.randint(90, 110) if profile == "full" else rng.randint(8, 12)
        parameters = {}
        if scenario == "duplicate_spike": parameters["duplicate_ids"] = max(1, rows // 4)
        if scenario == "null_customer_spike": parameters["null_customer_ids"] = max(1, rows * 3 // 10)
        if scenario == "invalid_amount_spike": parameters.update(invalid_quantities=max(1, rows // 5), invalid_prices=max(1, rows // 4))
        if scenario == "volume_drop": parameters["drop_rows"] = rows * 7 // 10
        if scenario == "mixed_quality": parameters.update(duplicate_ids=rows // 10, null_customer_ids=rows // 5,
                                                           invalid_quantities=rows // 10, invalid_prices=rows // 10)
        if scenario == "empty_batch": parameters["drop_rows"] = rows
        observation_id = f"c1-{profile}-{index:04d}"
        logical_date = (date(2026, 2, 1) + timedelta(days=index - 1)).isoformat()
        config = GenerationConfig(batch_id=observation_id, rows=rows, seed=seed * 1000 + index,
                                  event_date=logical_date, **parameters)
        result.append({"observation_id": observation_id, "sequence": index, "logical_date": logical_date,
                       "split": split, "scenario": scenario, "is_incident": scenario != "healthy",
                       "generation": asdict(config)})
    return result


def _prepare(root: Path, seed: int, profile: str) -> dict:
    header = {"recipe_version": RECIPE_VERSION, "seed": seed, "profile": profile,
              "runtime": {"python": platform.python_version(), "pyspark": version("pyspark"), "delta": version("delta-spark")}}
    plan_path = root / "plan.json"
    existing = loads_json(plan_path.read_text()) if plan_path.exists() else None
    if existing and any(existing.get(name) != value for name, value in header.items()):
        raise ValueError("Corpus configuration/runtime changed; use a new root")
    specs = specifications(seed, profile)
    for spec in specs:
        source = root / "source" / f"{spec['observation_id']}.csv"
        if existing and not source.exists():
            raise ValueError(f"Missing planned source: {source}")
        write_batch(GenerationConfig(**spec["generation"]), root / "source")
        with source.open(newline="", encoding="utf-8") as stream:
            rows = list(csv.DictReader(stream))
        spec["source_sha256"] = digest(source)
        spec["expected_source_counts"] = {
            "input_count": len(rows), "duplicate_count": len(rows) - len({row["transaction_id"] for row in rows}),
            "null_customer_id_count": sum(not row["customer_id"] for row in rows),
            "invalid_amount_count": sum(int(row["quantity"]) <= 0 or Decimal(row["unit_price"]) < 0 for row in rows),
        }
    plan = header | {"observations": specs}
    immutable_write(plan_path, encoded(plan))
    return plan


def prepare(root: Path, seed: int = DEFAULT_SEED, profile: str = "full") -> dict:
    root = root.resolve()
    with batch_lock(root / "corpus.lock"):
        return _prepare(root, seed, profile)


def _published_report(root: Path, spec: dict, policy: str) -> tuple[dict, Path]:
    path = root / "pipeline/batches" / f"{spec['observation_id']}.json"
    manifest = loads_json(path.read_text())
    if manifest["source_path"] != str(root / "source" / f"{spec['observation_id']}.csv") or any(
        not Path(location).resolve().is_relative_to(root / "pipeline") for location in manifest["outputs"].values()
    ):
        raise ValueError("Corpus evidence points outside this root; rebuild in a new root rather than moving artifacts")
    verify_manifest(manifest, spec["source_sha256"], policy)
    report_path = root / "pipeline/metrics" / f"{manifest['run_id']}.json"
    report = loads_json(report_path.read_text())
    if report != {name: value for name, value in manifest.items() if name != "artifacts"}:
        raise ValueError(f"Original report disagrees with completion manifest: {report_path}")
    if report["status"] not in ("completed", "completed_with_warnings") or report["batch_id"] != spec["observation_id"]:
        raise ValueError("Corpus requires one original completed execution per observation")
    for name, expected in spec["expected_source_counts"].items():
        if report[name] != expected:
            raise ValueError(f"Measured {name} disagrees with source for {spec['observation_id']}")
    return report, report_path


def build(root: Path, seed: int = DEFAULT_SEED, profile: str = "full", max_new_runs: int | None = None) -> dict:
    if max_new_runs is not None and (type(max_new_runs) is not int or max_new_runs < 1):
        raise ValueError("max_new_runs must be positive")
    from pipelines.run import POLICY_VERSION, run_pipeline
    from pipelines.spark import create_local_spark
    root = root.resolve()
    with batch_lock(root / "corpus.lock"):
        if (root / "dataset.json").exists():
            published = loads_json((root / "dataset.json").read_text())
            for relative, checksum in published["artifacts"].items():
                path = (root / relative).resolve()
                if not path.is_relative_to(root) or not path.is_file() or digest(path) != checksum:
                    raise ValueError(f"Published corpus artifact changed or missing: {relative}")
        plan = _prepare(root, seed, profile)
        features, labels, index, artifacts = [], [], [], [root / "plan.json"]
        spark, new_runs = None, 0
        try:
            for spec in plan["observations"]:
                observation_id = spec["observation_id"]
                source = root / "source" / f"{observation_id}.csv"
                manifest_path = root / "pipeline/batches" / f"{observation_id}.json"
                if not manifest_path.exists():
                    if max_new_runs is not None and new_runs >= max_new_runs:
                        return {"status": "incomplete", "completed": len(index), "planned": len(plan["observations"])}
                    if spark is None:
                        spark = create_local_spark("pipelineiq-c1-corpus")
                    run_pipeline(spark, source, observation_id, root / "pipeline")
                    new_runs += 1
                report, report_path = _published_report(root, spec, POLICY_VERSION)
                event = adapt_report(report, report_path)
                event_path = root / "events" / f"{observation_id}.json"
                immutable_write(event_path, dumps_event(event).encode())
                features.append({"observation_id": observation_id, **{name: report[name] for name in COUNT_FIELDS},
                                 **{name.removesuffix("_count") + "_rate": report["rates"][name] for name in RATE_FIELDS}})
                labels.append({name: spec[name] for name in ("observation_id", "sequence", "logical_date", "split", "scenario", "is_incident")})
                index.append({"observation_id": observation_id, "run_id": report["run_id"], "status": report["status"],
                              "duration_ms": report["duration_ms"], "source_sha256": spec["source_sha256"],
                              "report_path": str(report_path.relative_to(root)), "event_path": str(event_path.relative_to(root))})
                artifacts.extend([source, manifest_path, report_path, event_path])
                print(f"{len(index)}/{len(plan['observations'])} {observation_id}: {report['status']}", flush=True)
        finally:
            if spark is not None:
                spark.stop()
        for name, rows in (("features", features), ("labels", labels), ("index", index)):
            path = root / f"{name}.jsonl"
            immutable_write(path, "".join(json.dumps(row, sort_keys=True, allow_nan=False) + "\n" for row in rows).encode())
            artifacts.append(path)
        summary = {"recipe_version": RECIPE_VERSION, "profile": profile, "status": "complete",
                   "observations": len(index), "policy_version": POLICY_VERSION,
                   "split_counts": dict(Counter(label["split"] for label in labels)),
                   "scenario_counts": dict(Counter(label["scenario"] for label in labels)),
                   "totals": {name: sum(row[name] for row in features) for name in ("input_count", "valid_count", "quarantined_count")},
                   "feature_columns": list(COUNT_FIELDS) + [name.removesuffix("_count") + "_rate" for name in RATE_FIELDS],
                   "artifacts": {str(path.relative_to(root)): digest(path) for path in artifacts}}
        immutable_write(root / "dataset.json", encoded(summary))
        return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("prepare", "build"))
    parser.add_argument("--root", type=Path, default=Path("data/evaluation/c1"))
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--profile", choices=("full", "smoke"), default="full")
    parser.add_argument("--max-new-runs", type=int, help="Pause an incomplete build after this many new pipeline runs")
    args = parser.parse_args()
    try:
        if args.command == "prepare":
            if args.max_new_runs is not None:
                parser.error("--max-new-runs applies only to build")
            plan = prepare(args.root, args.seed, args.profile)
            summary = {"status": "prepared", "observations": len(plan["observations"]), "root": str(args.root.resolve())}
        else:
            summary = build(args.root, args.seed, args.profile, args.max_new_runs)
            summary = {name: value for name, value in summary.items() if name != "artifacts"}
    except (OSError, ValueError) as error:
        parser.exit(2, f"Corpus operation failed: {error}\n")
    print(json.dumps(summary, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
