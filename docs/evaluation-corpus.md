# Deterministic evaluation history (C1)

C1 builds labeled synthetic history by executing the real retail pipeline. It
produces measured quality features plus separately stored evaluation labels. It
adds no anomaly rules, trained model, alert service or accuracy claim; those are
later C batches. Inputs and observed outcomes remain inspectable down to the CSV,
Bronze/Silver/quarantine/Gold Delta tables, run reports and monitoring events.

## Entry point and profiles

Run from the repository root with the existing Python/Spark/Delta environment:

```bash
# Generate and inspect the immutable plan and source CSVs; no Spark JVM starts.
bash scripts/corpus.sh prepare
# Process all planned observations and publish the completed dataset.
bash scripts/corpus.sh build
# Repeating this verifies the saved evidence and preserves original measurements.
bash scripts/corpus.sh build
```

Default output is `data/evaluation/c1`, with fixed seed `20261203` and recipe
`c1-v1`. This seed is a constant, not today's date. Use `--root` for another corpus;
changing the seed, profile or runtime at an existing root is rejected. No new
libraries are needed. The corpus does not require PostgreSQL, Airflow or the API,
and it does not automatically publish evaluation runs to the operational database.

For a smaller end-to-end check or a deliberately bounded first build:

```bash
bash scripts/corpus.sh build --profile smoke --root data/evaluation/c1-smoke
bash scripts/corpus.sh build --root data/evaluation/c1 --max-new-runs 3
# Later, resume the same full plan:
bash scripts/corpus.sh build --root data/evaluation/c1
```

The six-observation smoke profile is a development check, not the full C1 corpus.
It contains two baseline healthy observations, then healthy/incident pairs for
validation (missing customers) and test (empty input). The full profile is:

| Split | Healthy | Incidents | Total | Intended later use |
| --- | ---: | ---: | ---: | --- |
| baseline | 24 | 0 | 24 | Fit healthy reference behavior |
| validation | 6 | 6 | 12 | Choose/check settings without consulting final test outcomes |
| test | 6 | 6 | 12 | Evaluate frozen settings later |
| Total | 36 | 12 | 48 | One original processing observation per planned batch |

Validation and test each include all six incident families, with different source
seeds. They test new synthetic draws, not entirely unseen incident families. The
splits are disjoint in observation ID, source seed and synthetic date. Transaction
business keys include the observation ID; customer/product domains intentionally
overlap across runs. This is not an entity-generalization benchmark.

## What is controlled

The full profile varies requested volume from 90 to 110 rows using a local seeded
random generator. Healthy means no injected quality defects in this initial recipe.
Each observation has a consecutive synthetic UTC date starting 2026-02-01. Source
rows actually carry that day; the ordinary generator still defaults to 2026-01-01
unless `--event-date YYYY-MM-DD` is supplied.

| Incident | Injection before running Spark |
| --- | --- |
| duplicate_spike | Replace approximately 25% of keys with earlier keys |
| null_customer_spike | Missing customer IDs in approximately 30% of rows |
| invalid_amount_spike | Invalid quantities in approximately 20%, negative prices in approximately 25%; categories may overlap |
| volume_drop | Remove approximately 70% of the planned rows |
| mixed_quality | Combine duplicates, missing customers and invalid amounts |
| empty_batch | Remove all planned rows, leaving the CSV header |

Integer counts use floor division. The exact configuration and independently
counted source properties are recorded in `plan.json`. The generator samples
quality categories independently, so counts overlap. The pipeline's duplicate
survivor policy still determines Silver/quarantine membership.

An incident label describes the injected scenario, not a runtime status or detector
prediction. A volume collapse or empty input can correctly have `status=completed`
while being labeled an incident. This is precisely why technical job success alone
cannot establish that data is healthy.

The synthetic date establishes scenario order, not wall-clock execution time.
Reports record when the job really ran. C1 does not simulate seasonality, normal
background defects, schema drift, late arrival or orchestration failures. Healthy
and incident cases are deliberately clear; their separability must not be presented
as evidence of production-grade detection performance.

## Saved artifacts and leakage boundaries

| Artifact | Purpose |
| --- | --- |
| `plan.json` | Versioned recipe, runtime versions, ordered configurations, source hashes and expected source counts |
| `source/*.csv` | Reproducible healthy/incident inputs |
| `pipeline/` | Existing A6 attempt tables, original run reports and completion manifests |
| `events/<observation-id>.json` | Validated B1 monitoring event from the original execution |
| `features.jsonl` | Observation key plus measured numeric counts/rates; no labels, split, source seed, UUID, date or status |
| `labels.jsonl` | Observation key, sequence, logical date, split, scenario and incident truth for evaluation |
| `index.jsonl` | Observation/run identity, original report/event references, source hash, status and measured duration |
| `dataset.json` | Final completion marker, feature-column allowlist, summary totals and artifact hashes |

JSONL stores one JSON object per line. Join artifacts by `observation_id`, not by
assuming arbitrary row order after filtering. The ID is a join key, **not a model
input**; its numeric sequence can reveal split placement. Use only the explicit
`feature_columns` allowlist for future numeric analysis. Labels, scenario names,
split assignments and generation parameters must not become predictors. Split
metadata can select baseline/validation/test subsets; it is not a feature.

Features contain six measured counts (input, valid, quarantined, duplicate,
missing customer and invalid amount) and four corresponding quality rates. All
rates use actual input rows as denominator. Empty-input rates are null, not zero.
The invalid-amount count counts the union of invalid quantity and price rows once.
The builder verifies source counts against the pipeline report and relies on the
retail adapter for conservation: input = valid + quarantined.

Duration stays in the index/original reports and is excluded from the feature
allowlist: JVM warmup and machine load are not deterministic data-quality signals.
These measurements are recorded honestly rather than fabricated from scenario
labels. Revenue and all remaining evidence remain in original reports/events.

## Reproducibility, recovery and publication

`specifications()` defines the seeded sequence. `prepare()` creates the plan and
CSV inputs. `build()` holds an exclusive local corpus lock, starts Spark lazily,
runs missing batches, and checks A6 completion manifests and Delta-file hashes.
The final JSONL tables are published only after every observation has been collected;
`dataset.json` is written last. Consumers should require that completion marker
and verify its hashes before reading a corpus for evaluation.

A run budget (`--max-new-runs`) returns an explicit incomplete status and retains
completed batches. It does not publish a smaller dataset under the full profile.
If export fails after a pipeline batch commits, resume reads that original report
and completes the export without another processing execution. Failed attempts
remain diagnostic evidence; they are not silently converted into labeled rows.
A resumed or completed build preserves one original run ID and measurement per
observation instead of adding A6 reused executions to the dataset.

Complete rebuilds verify existing exports, source files, original reports and
published Delta artifacts. Changed evidence/configuration is rejected. Original
artifacts are never overwritten to hide a mismatch. Preserve the existing corpus
and select a new root for intentional changes. The batch tables carry absolute
paths, so moving the complete corpus to another root is unsupported; rebuild there.

Under the pinned environment and recipe, source bytes, order, labels and quality
measurements are reproducible. Fresh executions have different UUIDs, wall-clock
timestamps, durations, ingestion metadata and Delta file bytes. Consequently the
entire directory and evidence hashes are not promised to match across fresh builds.
Repeat builds in the same root preserve the original artifacts. Runtime versions
are recorded; recipe changes require a recipe-version bump, and validation changes
require the pipeline's policy-version bump.

This is single-host, small-fixture tooling with no automatic artifact cleanup.
Partial writes of a source CSV can require a fresh root; they are rejected rather
than silently repaired. During execution one Spark session is shared to avoid
restarting Java for every observation, so duration also reflects session warmup.

## Verify and learn

```bash
.venv/bin/python -m pytest -q tests/unit/test_corpus.py tests/unit/test_generate.py
bash scripts/test.sh tests/integration/test_corpus_build.py
```

Tests cover deterministic source bytes across two roots, split composition and
isolation, valid source dates, configuration/tamper rejection, partial execution,
interrupted export after commit, resume without extra runs, label/feature separation,
empty input, original report preservation and no-JVM repeat verification. Actual
full-corpus measurements and final regression results are in [PROGRESS.md](PROGRESS.md).

Exercise: find an `empty_batch` label, join its feature and index records, and
explain why `is_incident=true`, `status=completed`, `input_count=0`, and a null
quarantine rate can all be correct. Then identify which files a future detector
must not use as numeric inputs.

Next batch: C2 — transparent thresholds and rolling baselines. C1 does not choose
thresholds, fit a model, tune against the test set, or report detection accuracy.
