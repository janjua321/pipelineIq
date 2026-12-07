# PipelineIQ: understand the code and explain the design

Rewritten on 2026-12-07 against code revision `dc28ebc`, covering A1–A6,
B1–B5 and C1. This guide is tracked for reading on GitHub; other learning notes
remain local-only.

The purpose of this guide is to help you understand the project well enough to
open the repository, trace a result through the code, explain why it behaves that
way, and defend its design in an interview. You can start without knowing this
project. We introduce concepts where the code needs them, rather than asking you
to memorize a glossary first.

For each component, ask five questions: **What problem required this code? What
comes in? What does the code do? What comes out? What would break if we removed
the protection?** That is the level of understanding an interviewer can probe.

Code blocks marked as excerpts come from the linked implementation. Explanatory
control flows and invented examples are labeled separately. Read excerpts inside
their linked functions; they are not standalone scripts to paste into a terminal.
Historical measured
results are dated. Interview wording is a model for explaining the implementation;
adapt it to your actual contribution and what you can demonstrate. Learning the
code includes knowing where AI assistance was used, which decisions you understand,
and what you would change yourself.

The previous glossary, complete function inventory and five command walkthroughs
remain available locally in `docs/REFERENCE_GUIDE.md` and are not included on
GitHub. For setup and runnable commands available from any device, use
[README](../README.md). Read this guide in order for the implementation reasoning.

## Reading map

1. [The problem and the system we chose to build](#1-the-problem-and-the-system-we-chose-to-build)
2. [The structure and the actual starting points](#2-the-structure-and-the-actual-starting-points)
3. [One batch that we will follow through the code](#3-one-batch-that-we-will-follow-through-the-code)
4. [Source generation: controlling the experiment](#4-source-generation-controlling-the-experiment)
5. [Spark and Bronze: preserving what arrived](#5-spark-and-bronze-preserving-what-arrived)
6. [Quality rules: turning policy into row decisions](#6-quality-rules-turning-policy-into-row-decisions)
7. [Silver and Gold: proving the output is consistent](#7-silver-and-gold-proving-the-output-is-consistent)
8. [The runner: tying stages and evidence together](#8-the-runner-tying-stages-and-evidence-together)
9. [Replay: recovering without hiding previous work](#9-replay-recovering-without-hiding-previous-work)
10. [Monitoring: separating retail meaning from a shared contract](#10-monitoring-separating-retail-meaning-from-a-shared-contract)
11. [PostgreSQL: identities, transactions and concurrency](#11-postgresql-identities-transactions-and-concurrency)
12. [The API: one request all the way to a database commit](#12-the-api-one-request-all-the-way-to-a-database-commit)
13. [Airflow: processing success and reporting success](#13-airflow-processing-success-and-reporting-success)
14. [History: comparisons that do not mislead](#14-history-comparisons-that-do-not-mislead)
15. [C1: creating evaluation evidence without giving away the answer](#15-c1-creating-evaluation-evidence-without-giving-away-the-answer)
16. [Tests as evidence for engineering claims](#16-tests-as-evidence-for-engineering-claims)
17. [How to explain the whole project in an interview](#17-how-to-explain-the-whole-project-in-an-interview)
18. [Follow-up questions and the reasoning behind the answers](#18-follow-up-questions-and-the-reasoning-behind-the-answers)
19. [What you would change next and how to prove you understand it](#19-what-you-would-change-next-and-how-to-prove-you-understand-it)

## 1. The problem and the system we chose to build

Imagine a retailer sends a file of transactions. A reporting job calculates
daily revenue. The job exits successfully, but the source has repeated transaction
IDs and missing customers. A technically successful job could therefore publish
an inflated revenue number or unusable records.

There are two separate questions:

- **Did the computation finish?** This is execution status.
- **Is the arriving/produced data acceptable and expected?** This needs quality
  measurements and, for unusual behavior, historical context.

PipelineIQ first makes those questions observable. The retail pipeline preserves
the source, validates transactions, retains rejected rows with reasons, and
produces daily product totals from accepted rows. The monitoring subsystem records
what happened in a shared format and makes execution history queryable.

Think through the requirements before looking at tool names. We need controlled
input to reproduce defects. We need original values to investigate rejection. We
need a deterministic policy so reruns make the same decisions. We need evidence
when a step fails. We need to retry without quietly counting the same work twice.
Finally, we need to distinguish a healthy job from an empty or defective batch.
Each of those requirements explains a group of functions in this repository.

### Why we built a real pipeline before a monitoring dashboard

A dashboard fed invented metrics would prove that a page can render numbers. It
would not establish what those numbers mean. Our metrics come from actual Spark
rows and persisted outputs. We can trace a quarantine count to reason codes in a
table, and a revenue total to accepted transactions. This gives later detection
and investigation work something testable to rely on.

The original roadmap is broader than today's implementation. We have a local
data pipeline, reliable rerun handling, monitoring events/storage/API, manual
Airflow orchestration, history comparisons and a synthetic evaluation corpus.
We have **not** implemented anomaly thresholds, trained a model, detected drift,
built a RAG copilot or created a dashboard yet. C1 incident labels describe known
injections; they are not alerts predicted by a detector.

### Why these tools, with honest boundaries

PySpark lets us express typed transformations, grouping and window-based duplicate
selection with a processing model that also exists on larger installations. The
tiny local fixtures do not require Spark for performance; Python or SQL could
process them. Here Spark is a deliberate engineering/learning choice, not a
claim that 100 rows need distributed computing.

Delta stores each table's data and transaction log, allowing committed versions
and metadata to be read. PostgreSQL stores searchable execution snapshots and
measurements, not the large transaction tables. FastAPI provides an HTTP boundary
over the same store. Airflow coordinates existing commands and their retries.
None of those tools automatically supplies the entire reliability design.

**Explain it aloud:** “The project separates processing from observing that
processing. I can demonstrate actual rejected records and reconcile them with
metrics. The current implementation establishes reliable evidence and history;
automated anomaly decisions are the next layer.”

## 2. The structure and the actual starting points

Do not read the repository alphabetically. Start from the operation a user asks
for and follow its calls.

```mermaid
flowchart TD
    CLI[run.sh or a direct Python caller] --> Runner[pipelines.run.run_pipeline]
    Corpus[evaluation.corpus.build] --> Runner
    DAG[Airflow DAG] --> Worker[orchestration.worker.process]
    Worker --> Runner
    Runner --> Ingest[bronze.ingest_csv]
    Ingest --> Validate[silver.process_bronze]
    Validate --> Rules[quality.classify_transactions and split_classified]
    Rules --> Aggregate[gold.aggregate_daily]
    Aggregate --> Report[Original report and completion manifest]
    Report --> Adapter[pipelines.monitoring.adapt_report]
    Adapter --> Contract[monitoring.events.validate_event]
    Contract --> File[Local event evidence]
    File --> Submit[CLI or API or worker publication]
    Submit --> Store[monitoring.store.EventStore]
    Store --> Database[(PostgreSQL)]
    Database --> History[monitoring.history]
```

The diagram groups responsibilities; the full runner is what invokes the stage
functions in order. Ingestion does not itself call Silver, and Gold does not
itself create the final batch manifest. Keeping control flow in the runner lets
individual stages be tested and invoked separately.

### Three main paths, not one giant server

**Process transactions:** `scripts/run.sh` selects `.venv` and Java, then executes
`python -m pipelines.run`. `main()` parses arguments, creates Spark, and calls
`run_pipeline`. This path needs no PostgreSQL, HTTP server or Airflow.

**Store/query evidence:** the monitoring CLI, HTTP handlers and Airflow publisher
call `EventStore`. They validate events and use PostgreSQL. These operations do
not process the source CSV again. The HTTP server cannot run Spark through a
`POST /v1/runs` request.

**Build evaluation history:** `scripts/corpus.sh` executes
`evaluation.corpus.main()`, which calls `prepare` or `build`. The builder invokes
the real pipeline repeatedly in an isolated directory. It exports features and
labels locally; it does not automatically submit them to operational PostgreSQL.

### Why the folders match these boundaries

| Folder | Question it should answer | Example of something kept out of it |
| --- | --- | --- |
| `pipelines/` | What does a valid retail transaction mean, and how is it processed? | Generic HTTP request handling |
| `monitoring/` | What is an execution event, and how do we store/compare it? | Hardcoded retail column-cleaning rules |
| `api/` | How does an HTTP caller submit/query an event? | Spark jobs inside requests |
| `orchestration/` | What runs next, what retries, and what counts as workflow success? | A second copy of retail transformation logic |
| `evaluation/` | What controlled histories will later detectors be evaluated on? | Fabricated metrics derived from labels |
| `tests/` | What observed behavior supports our claims? | A substitute for the implementation |

Configuration is also separated. `pyproject.toml` installs the application and
optional testing/database/API dependencies. `.venv` contains that Python
environment. `.tools/jdk-21` provides Java. Airflow uses `.tools/airflow-venv`
because its dependency constraints are separate. `scripts/airflow.sh` launches
Airflow, but its DAG calls `scripts/orchestrate.sh` to use the application environment.

**A question to answer without notes:** If PostgreSQL is unavailable, can I still
process a source CSV and save Delta outputs? Yes. I can run the standalone pipeline;
monitoring delivery can fail separately. That answer should follow from the calls
and imports, not from memorizing a slogan about separation.

## 3. One batch that we will follow through the code

Use this invented six-row batch as a mental execution trace. It is a teaching
fixture, not one of the historical C1 observations. Every row has the same valid
UTC date, source filename and batch ID. Only the important fields are shown.

| Row | Transaction | Customer | Product | Quantity | Price | UTC time |
| --- | --- | --- | --- | ---: | ---: | --- |
| A | t1 | c1 | p1 | 2 | 10.00 | 10:00 |
| B | t1 | c1 | p1 | 1 | 10.00 | 11:00 |
| C | t2 | missing | p1 | 1 | 5.00 | 10:00 |
| D | t3 | c3 | p2 | 0 | 7.00 | 10:00 |
| E | t4 | missing | p2 | 1 | -1.00 | 09:00 |
| F | t4 | c4 | p2 | 3 | 4.00 | 10:00 |

Bronze should preserve all six rows. The policy should accept A and F. B repeats
t1 and loses to the earlier valid A. C has a missing customer. D has invalid
quantity. E has a missing customer and invalid price, and loses the duplicate
selection to the otherwise-valid F even though E's timestamp is earlier.

The intended outcomes are:

```text
input_count = 6
valid_count = 2
quarantined_count = 4
duplicate_count = 2                 # B and E
null_customer_id_count = 2          # C and E
invalid_amount_count = 2            # D and E
quarantined_rate = 4 / 6
total_revenue = (2 × 10.00) + (3 × 4.00) = 32.00
```

Notice two different uses of “duplicate.” B and E are additional occurrences of
transaction IDs. They are not necessarily identical rows. Also notice that
duplicate + missing-customer + invalid-amount counts total six while there are
only four rejected rows. E belongs to three reason categories. We must count the
quarantine population directly instead of adding reasons.

The application does not contain the constants 6, 2, 4 or 32.00 for this fixture.
It must derive them by reading rows, classifying them and aggregating accepted
records. Keep asking where in the code each number is actually measured.

This teaching fixture was checked against the real `classify_transactions`,
`split_classified` and `aggregate_daily` functions on 2026-12-07. The check confirmed
all counts above, accepted transaction IDs t1/t4, E's three reasons, and Gold revenue
20.00 for p1 plus 12.00 for p2. It used in-memory Spark input and did not add an
observation to the C1 corpus. The local verification log is
`.cache/learning-guide-example.log`.

## 4. Source generation: controlling the experiment

Open [pipelines/generate.py](../pipelines/generate.py). The main design is
`configuration → generated rows → bytes on disk`. Generation and writing are
separate so we can test row behavior without needing a filesystem, and test
persistence without inventing a second generator.

### Why `GenerationConfig` exists

The generator needs batch identity, row volume, seed, date and several defect
counts. Passing these as unrelated variables through several functions would
make it easier to omit or mix them up. The frozen dataclass names the inputs and
keeps one recipe together. `validate()` checks that it is a possible recipe before
generation or file creation begins.

For example, after dropping 20 of 100 requested rows, there are 80 remaining.
Requesting 90 missing-customer rows is impossible. The code rejects that request
rather than clipping it to 80 and misleading the test writer. Duplicates must also
leave at least one distinct transaction key. Batch IDs are restricted because
they become filenames and table-directory names.

### Why the random generator is local

Actual excerpt:

<!-- excerpt: pipelines/generate.py -->
```python
config.validate()
rng = random.Random(config.seed)
start = datetime.combine(date.fromisoformat(config.event_date), datetime.min.time(), tzinfo=UTC)
```

Read these lines as decisions. First, reject an invalid experiment. Second, create
a private sequence of repeatable random choices rather than altering process-wide
random state. Third, anchor source timestamps to an explicit synthetic UTC day,
so two identical recipes do not produce different files merely because the clock
changed. C1 supplies different dates; the normal default is 2026-01-01.

The following loop generates `rows - drop_rows` dictionaries. IDs include batch
and row number, while customer/product/quantity/price/time values use the seeded
generator. Prices come from integer cents converted using `Decimal`; source
prices are serialized with exactly two places. `Transaction` documents the keys
of these dictionaries, but its type declaration does not enforce runtime validity.

### What duplicate injection actually does

Actual excerpt:

<!-- excerpt: pipelines/generate.py -->
```python
distinct_count = len(transactions) - config.duplicate_ids
for offset in range(config.duplicate_ids):
    # Reuse earlier keys while retaining each row's other generated values.
    transactions[distinct_count + offset]["transaction_id"] = transactions[offset % distinct_count]["transaction_id"]
```

With six rows and two duplicate injections, `distinct_count` is four. The last
two rows receive keys from the first two. Nothing is appended: row count remains
six and distinct keys become four. Other values remain what was generated for
those rows. Modulo lets a larger duplicate tail safely cycle through the distinct
prefix. Validation makes sure the divisor is positive whenever this loop runs.

Other injections use `rng.sample` to select distinct row positions within each
category. Customer and price categories are sampled independently. They can overlap
on a row; forcing mutually exclusive samples would prevent testing combined defects.

### Why `write_batch` refuses a changed existing file

The function calls `generate_transactions`, uses `csv.DictWriter` with fixed
column order/newlines, and constructs the desired bytes before opening the output.
It then opens a new file with `xb`: exclusive binary creation. If the path exists,
the function compares bytes. Equal content is a harmless repeat; different content
raises a conflict and asks for a new batch/output directory.

Without that check, repeating a generator command with different defect settings
could replace the input beneath an already published pipeline result. Evidence
would no longer describe the visible source. The source writer is intentionally
simple: an abrupt interrupted write can leave partial bytes that a repeat rejects.
It is not the atomic report-publication mechanism introduced later.

`main()` only turns CLI arguments into `GenerationConfig`, passes them to
`write_batch`, and reports the path/error. The business behavior lives in callable
functions so tests and the C1 builder do not need to invoke a shell to use it.

**Interview explanation:** “I made incidents reproducible by expressing them as
explicit generator settings. I can independently check input properties before
trusting the pipeline metrics. Existing source content is preserved so a rerun
cannot silently change the evidence behind an already processed batch.”

**Prove you understand it:** Change a seed in a new directory and predict what
stays fixed: requested counts and injected category counts. Customer/product/time
choices and which rows overlap can change. Do not claim every fresh execution
artifact, such as run UUID or measured duration, is deterministic.

## 5. Spark and Bronze: preserving what arrived

The next requirement is to preserve source values before making business decisions
about them. If a quantity says `banana`, we want to see that value in rejection
evidence. We do not want a parser to silently turn it into a value that looks valid.

Open [pipelines/spark.py](../pipelines/spark.py), then
[pipelines/bronze.py](../pipelines/bronze.py).

### What the Spark configuration changes in practice

`create_local_spark` creates local Ivy/download, scratch and warehouse directories,
sets `PYSPARK_PYTHON` to the driver's interpreter, and builds a Delta-enabled session.
The matching Python interpreter prevents a worker from using a different environment
than the program that launched it. The Delta helper makes the Java-side libraries
available; installing a Python package is not the entire JVM setup.

`local[2]` runs on this machine with two worker threads. Two shuffle partitions
keep small examples from paying the overhead of many default partitions. UTC
makes the date used for Gold grouping independent of the laptop's local timezone.
Loopback binding and disabled UI suit this local setup. These settings are explicit
development choices, not a tested production cluster configuration.

Spark DataFrame calls mostly build a plan. The expression `raw.withColumn(...)`
does not immediately process every row. A later count or write asks Spark to execute
the plan. Therefore “this line returned a DataFrame” is not evidence the input has
already been read successfully. This matters when locating errors and measuring work.

### Why Bronze declares quantity and price as text

`SOURCE_SCHEMA` makes all eight source columns nullable `StringType`. That includes
quantity and unit price. The schema tells Spark the shape we expect without asking
it to guess types from whatever sample happens to be in this batch.

In our six-row example, D's quantity is the string `"0"` and E's price is `"-1.00"`
in Bronze. Their interpretation is deferred to quality policy. A malformed numeric
string also survives as text. Bronze preserves parsed source field values, not
the original CSV quoting or exact file bytes; the complete runner separately saves
a byte snapshot before ingestion.

### Why `_check_csv_structure` runs before Spark ingestion

Some CSV reader behavior can pad missing fields or discard extra ones. The Python
preflight streams records with `csv.reader(..., strict=True)`, checks the exact
eight-column header, requires the correct width for every record, and returns
the record count. It handles CSV records rather than naively counting newlines,
because quoted fields can span lines.

This divides errors into two categories. A seven-field record is structurally
invalid and cannot be trusted as the expected schema. An eight-field record with
a negative price is structurally readable and should reach quarantine. The preflight
does not reject all undesirable business values before we can retain them.

The cost is another pass over the input. That is reasonable for these local
fixtures. At much larger scale we would revisit source validation and I/O, rather
than assume a separate Python scan remains efficient.

### Following `ingest_csv` in execution order

The function validates the batch name, computes the destination and rejects an
existing table. It resolves a real source path, performs the preflight, and creates
a stage UUID and ingestion timestamp. It reads with the explicit schema, strict
CSV options and whitespace preservation.

Actual metadata block:

<!-- excerpt: pipelines/bronze.py -->
```python
bronze = (
    raw.withColumn("run_id", F.lit(run_id))
    .withColumn("ingestion_batch_id", F.lit(batch_id))
    .withColumn("ingested_at", F.lit(ingested_at))
    .withColumn("ingestion_source_path", F.lit(str(source)))
    .cache()
)
```

`F.lit` gives each row the same stage metadata. The source's own `batch_id` column
is not replaced: `ingestion_batch_id` separately records what this ingestion was
asked to process. `ingestion_source_path` identifies the actual input location,
which is the attempt snapshot in a full run. The stage `run_id` is an ingestion
UUID, not the complete pipeline runner's UUID; later report paths use the latter.

`cache()` is useful because this same DataFrame is counted and written. The next
`bronze.count()` executes and materializes it. The count must equal the Python
preflight count. For our fixture both should be six. A disagreement fails ingestion
instead of producing an unexplained population change.

The result is packaged as `IngestionResult` and written as Delta commit
`userMetadata`, in addition to metadata columns. A header-only batch has no rows
to carry the columns' values, but the commit still records its batch/source/count.
This is why commit metadata is not redundant with row metadata.

The table write uses `errorifexists`; `finally` calls `unpersist` even after an
error. The function returns its receipt after the write. `inspect_bronze` reads
the committed table/history, prints the saved receipt and recounts actual stored
rows. Its output is evidence from disk, not just the in-memory input list.

**Interview explanation:** “Bronze separates structural input validity from business
validity. I preserve field values using an explicit string schema, validate record
shape separately, reconcile two independently obtained counts, and record provenance
even for empty batches.”

**Follow-up to expect:** “Does Delta make the whole pipeline atomic?” No. It provides
table-level commits. Bronze, Silver, quarantine, Gold and the final report are
separate artifacts; chapter 9 explains the completion protocol across them.

## 6. Quality rules: turning policy into row decisions

Open [pipelines/quality.py](../pipelines/quality.py). This is the core retail
decision logic. It does not save Delta tables or connect to PostgreSQL. It accepts
a DataFrame and returns transformations, allowing the stage writer and tests to
use the same policy.

The key design is to **annotate every row first**, then split into accepted and
quarantined outputs. If we filtered bad rows out immediately, later stages would
have less evidence about why they disappeared and could miscount overlapping defects.

### Normalizing IDs without destroying raw evidence

`_trimmed(name)` builds a Spark expression that removes leading/trailing whitespace.
`_missing(name)` combines a null check with a trimmed-empty check. These are Spark
column expressions evaluated for rows, not Python loops that collect all rows
onto the driver.

Actual normalization excerpt:

<!-- excerpt: pipelines/quality.py -->
```python
for name in ID_COLUMNS:
    result = result.withColumn(
        f"normalized_{name}", F.when(~_missing(name), _trimmed(name))
    )
```

For each ID column, the code adds a separate normalized column. `~` negates the
missing-value condition. `F.when` supplies trimmed text when the ID is present;
with no `otherwise`, the other case becomes null. The original field stays in
the DataFrame for quarantine. Whitespace is normalized; case is not changed.

This means `" t1 "` and `"t1"` are the same duplicate key, while `"T1"` and `"t1"`
remain different under this policy. That is a concrete behavior to explain, not
a vague claim that the system “cleans IDs.”

### Why parsing uses a regex as well as `try_cast`

Actual quantity expression:

<!-- excerpt: pipelines/quality.py -->
```python
F.when(quantity.rlike(r"^[+-]?[0-9]+$"), quantity.try_cast("int")),
```

The regular expression accepts integer text, optionally signed. It rejects decimal
or other text before casting. `try_cast("int")` also rejects values outside the
integer representation by producing null rather than raising for that bad value.
The later policy rejects parsed null and quantity ≤ 0. Parsing and business
acceptance are separate: `"0"` parses successfully but still fails the policy.

Price similarly requires decimal text with at most two fractional digits before
casting to `decimal(18,2)`. A bare decimal cast can round `12.345`; we do not want
that input silently becoming accepted `12.35`. The policy permits price zero
but forbids negative price. Timestamp parsing uses the configured explicit-zone
format and `try_to_timestamp`; missing and invalid timestamps have separate codes.

For our fixture, D parses to quantity 0, then receives `INVALID_QUANTITY`. E parses
to price -1.00, then receives `INVALID_UNIT_PRICE`. These are known failures with
original values available, not unknown engine errors.

### How the reason array is built

`checks` pairs each row-level condition with a reason string. The `_base_reasons`
expression constructs an array of conditional reason values and filters out nulls.
For a row with no failures the array is empty. For E it initially contains missing
customer and invalid price. The implementation can retain several reasons at once.

The code also creates `_source_payload`, a JSON representation of all source fields
with null fields retained, and hashes it into `source_record_hash`. The payload is
a stable final ordering key and the hash helps trace source content. Neither is
the transaction's business identity, and the hash is not what defines duplicates.

### Why we did not just call `dropDuplicates`

Business keys can repeat while other values disagree. We need an explainable
survivor and evidence for the rejected occurrences. Arbitrarily keeping one row
would not establish a stable preference for the valid record. Removing rows before
classification would also make row reconciliation and duplicate quarantine harder.

Actual ordering expression:

<!-- excerpt: pipelines/quality.py -->
```python
order = Window.partitionBy("normalized_transaction_id").orderBy(
    F.when(F.size("_base_reasons") == 0, 0).otherwise(1),
    F.col("parsed_transaction_timestamp").asc_nulls_last(),
    F.col("_source_payload").asc(),
)
```

`partitionBy` defines the comparison group: all rows with the same normalized key.
It does not declare storage partition folders. The first ordering expression maps
otherwise-valid rows to 0 and invalid rows to 1, so valid rows sort first. Timestamp
then chooses the earlier row, with unparseable/null timestamps last. Source payload
breaks remaining ties consistently. This work can require Spark to redistribute
and sort rows; the deterministic policy has an execution cost.

`row_number().over(order)` assigns a rank within the group. Nonmissing IDs ranked
after 1 receive `DUPLICATE_TRANSACTION_ID`. Missing transaction IDs already fail
their own rule; the code avoids labeling all such rows as duplicates of one real
business transaction.

Now apply the ordering to our example. For t1, A and B are both valid so A wins
on time. For t4, F has no base reasons while E has two; F wins before timestamps
are compared. E acquires a third reason, duplicate. If every row in a key group
were invalid, the top-ranked row would still be quarantined for its original reasons.
“Rank 1” is not an override of the validation policy.

Exact duplicate source rows are interchangeable under this business policy.
The implementation does not promise a meaningful distinction between two physically
different copies whose source values are identical. It also deduplicates within
one input batch, not against all prior batches.

### Splitting while retaining conservation

`split_classified` selects rows with zero reasons for Silver and rows with one or
more reasons for quarantine. On Silver only, normalized and parsed values replace
the source fields. Internal derived columns are dropped. Quarantine drops those
working columns but keeps original fields and `reason_codes`.

Every row belongs to exactly one output. Therefore we can assert:

```text
input rows = Silver rows + quarantine rows
```

That equation is a consequence of this design, not a universal property of all
data pipelines. A pipeline that explodes one input into several outputs or drops
duplicates before measurement would need a different conservation rule.

**Interview explanation:** “I classify rows before filtering, preserve overlapping
failure reasons, and use an explicit window ordering to select duplicate survivors.
This makes the outcome reproducible and keeps every input row accounted for.”

**Evidence to point at:** `test_duplicate_survivors_are_stable_and_prefer_valid_rows`
and `test_bad_numbers_do_not_crash_or_round_into_valid_data` in
[test_silver.py](../tests/integration/test_silver.py). Those tests target the actual
policy claims rather than just checking that a file exists.

## 7. Silver and Gold: proving the output is consistent

The quality module describes decisions. [pipelines/silver.py](../pipelines/silver.py)
owns reading a committed Bronze version, executing those decisions, measuring the
results and writing the two output tables.

### Why `process_bronze` reads a specific version

It obtains Bronze's latest history entry and reads the receipt from `userMetadata`.
It gets the batch ID from that ingestion receipt, checks output paths and refuses
overlapping/existing locations. It then reads with `versionAsOf` set to the history
entry's version. This ensures the stage's data matches the commit metadata it inspected,
rather than drifting to a newer commit between those operations.

The policy transformation is cached after attaching a validation UUID and timestamp.
The result is used for measurement and two writes. Caching avoids intentionally
re-running the same classification plan for each consumer when it can be reused;
it is a request to retain computed data, not a guarantee of unlimited memory.

### Why the aggregate counts reasons rather than adding categories

Actual measurement block:

<!-- excerpt: pipelines/silver.py -->
```python
totals = classified.agg(
    F.count("*").alias("input_count"),
    F.sum(F.when(F.size("reason_codes") == 0, 1).otherwise(0)).alias("valid_count"),
    F.sum(F.when(F.size("reason_codes") > 0, 1).otherwise(0)).alias("quarantined_count"),
    F.sum(F.when(F.array_contains("reason_codes", "DUPLICATE_TRANSACTION_ID"), 1).otherwise(0)).alias("duplicate_count"),
).first()
```

`agg` computes one summary row. Each conditional sum contributes 1 when a row
belongs to that population. `first()` is the action that obtains the summary.
For our six rows the four values are 6, 2, 4 and 2. E contributes once to quarantine
even though its reason array has three entries.

For a measured empty population, aggregate sums may be null; `SilverResult` uses
zero for those measured empty totals. This differs from an unfinished execution's
unknown counts. Zero means we measured none. Unknown means we have not established
the count. The distinction comes from what work actually happened.

Two checks follow: valid + quarantine equals measured input, and measured input
equals Bronze's ingestion count. The first catches a split accounting error;
the second catches disagreement with the previous stage. Either raises instead
of publishing a silently inconsistent result.

Both Delta writes contain `SilverResult` as commit metadata, including the Bronze
version. If the Silver write succeeds and quarantine write fails, the pair is
partial. The stage deliberately refuses overwriting existing outputs on a later
standalone retry. The runner will isolate a new complete attempt instead.

### Gold is a business result with its own reconciliation

Open [pipelines/gold.py](../pipelines/gold.py). Actual aggregation:

<!-- excerpt: pipelines/gold.py -->
```python
return silver.withColumn("transaction_date", F.to_date("transaction_timestamp")).groupBy(
    "transaction_date", "product_id"
).agg(
    F.count("*").alias("transaction_count"),
    F.sum("quantity").alias("units_sold"),
    F.sum(F.col("quantity") * F.col("unit_price")).alias("revenue"),
)
```

Gold consumes already accepted, typed Silver rows. It groups by UTC-derived date
and product, then counts transactions, sums units and sums quantity × price. It
does not re-decide which transactions are valid. That avoids maintaining a second
quality policy inside the aggregation.

For the running example, p1 has one transaction, two units and 20.00 revenue;
p2 has one transaction, three units and 12.00 revenue. The runner checks that
Gold transaction counts sum to Silver's two valid rows. It then saves the Gold
table and records total revenue `"32.00"` as exact decimal text in JSON.

`aggregate_daily` returns a plan; its caller performs the actions and write.
This separation lets `test_gold_exact_daily_totals_and_empty_schema` exercise
the aggregation directly using controlled typed input. It also makes it clear
where persistence and failure handling happen.

**Interview explanation:** “I validate conservation at stage boundaries: CSV versus
Bronze, Bronze versus classified population, accepted plus quarantined versus input,
and Gold transaction count versus Silver. These checks cannot prove every business
value is correct, but they expose unexplained row loss or duplication.”

## 8. The runner: tying stages and evidence together

Open [pipelines/run.py](../pipelines/run.py). `run_pipeline` owns an execution's
lifecycle; `execute_attempt` performs the actual data work. That separation lets
the runner decide whether processing is needed before invoking the stage chain.

### What `main` contributes and what it leaves to the runner

`main()` reads `--source`, `--batch-id`, optional `--root` and `--show-gold`.
It creates Spark, calls the runner, prints the report and optionally displays
Gold. `finally` stops Spark. This means a normal report's elapsed duration begins
inside the runner after Spark startup, not when you first pressed Enter.

The shell wrapper selects the project interpreter and Java. It does not implement
validation or store outcomes. Python callers such as C1 can bypass the CLI and
call `run_pipeline` with a Spark session they manage themselves.

### Reserving identity before doing work

The runner resolves the output root and obtains a new UUID, unless a caller such
as the Airflow worker explicitly supplies one. A report path is tied to that UUID.
Existing execution identities are rejected rather than allowed to overwrite history.

The initial report uses `status=running`, UTC start time and unknown counts. It is
saved exclusively before entering processing. Even an invalid batch name or missing
source encountered inside the runner can then have a failed report. If we created
the report only after success, failed invocations would disappear from the evidence.

Unknown counts start as `None`. For example, if source resolution fails before
Bronze, the runner has not measured an input population. Saving zero would make
“could not read input” indistinguishable from “read an empty input.”

### How `execute_attempt` creates an evidence trail

It creates `attempts/<execution-UUID>/`, reads source bytes, hashes them, and writes
an attempt-local snapshot. Stage output roots are inside this attempt directory.
It then calls ingestion, validation and aggregation in order. The report dictionary
is updated as measurements become available; the function does not return a new
independent report object.

The directory structure for an execution is conceptually:

```text
data/pipeline/
  metrics/<execution-UUID>.json
  attempts/<execution-UUID>/
    source/<source-file>.csv
    bronze/<batch-id>/
    silver/<batch-id>/
    quarantine/<batch-id>/
    gold/<batch-id>/
  batches/<batch-id>.json       ← present after publication of a complete batch
```

The full-run UUID identifies the attempt directory and report. `ingest_csv` and
`process_bronze` create their own stage UUIDs inside row/commit metadata. Those
values serve different scopes. When an interviewer asks how to find a complete
execution, use the manifest/report identity rather than assuming every field named
`run_id` is interchangeable.

### Where quality measurements come from

Missing customers and invalid amounts are aggregated from quarantine reasons.
The invalid-amount expression uses an OR between invalid quantity and invalid
price. A row with both gets counted once for that combined metric. In the six-row
example it counts D and E, not every individual defect code.

Rates are computed from measured counts and actual input size. The denominator
is not the requested generator size and not just the rejected population. For a
batch that requested 100 rows but dropped 20, 11 missing customers means 11/80.
For zero actual input, quality rates remain null.

Status becomes completed-with-warnings if quarantine is nonempty; otherwise
completed. It does not inspect an expected historical volume. A zero-row file
can therefore complete while still being an incident under C1's evaluation label.
This is an intentional boundary between execution/quality accounting and anomaly
decision-making, which has not yet been implemented.

### Why failures are saved and then raised again

Actual failure/timing block:

<!-- excerpt: pipelines/run.py -->
```python
except Exception as error:
    report["status"] = "failed"
    report["error_summary"] = f"{type(error).__name__}: {str(error)[:2000]}"
    raise
finally:
    if report["finished_at"] is None or report["status"] == "failed":
        report["finished_at"] = datetime.now(UTC).isoformat()
        report["duration_ms"] = round((time.perf_counter() - started) * 1000)
    save_json(report_path, report)
```

The exception becomes evidence and still propagates. Without `raise`, the command
could look successful to Airflow while its report said failure. Without `finally`,
the terminal timing/report update could be skipped on an error. `perf_counter`
measures elapsed time separately from wall-clock timestamps.

This is normal exception handling, not a promise to survive every crash. A process
killed before `finally`, an unwritable disk or Spark startup before the runner
can leave incomplete or absent terminal evidence. The worker supplies a startup
fallback where possible; complete hard-crash reconciliation remains future work.

**Interview explanation:** “The report is a record of one invocation, including
partial measurements when it fails. I create identity/evidence before processing,
update only measurements I actually obtain, persist caught failures, and propagate
errors so orchestration cannot mistake reporting for processing success.”

## 9. Replay: recovering without hiding previous work

Suppose a job is retried after writing Silver but before finishing Gold. Simply
appending everything again risks duplicates; simply overwriting the same folders
can destroy the evidence needed to understand the first failure. The A6 design
uses isolated attempts and a published manifest for the logical batch.

Read [pipelines/replay.py](../pipelines/replay.py) with `run_pipeline`.

### Why batch identity and execution identity are separate

The batch is the logical source being processed. An execution is one invocation.
One batch can have a failed attempt, a successful attempt and a later invocation
that reuses successful outputs. Those need separate reports but should not create
three successful copies of the same logical result.

`batch_lock` uses the batch ID, while data attempts use UUIDs. This lets unrelated
batches have separate locks and prevents cooperating processes on this host from
publishing the same batch simultaneously. The lock is nonblocking: a second caller
gets a visible error rather than silently waiting forever.

The lock file is retained after unlock. Removing it could allow one process to
hold a lock on the old filesystem object while another locks a newly created file
at the same path. The important identity is the underlying file, not just its name.
This is a local coordination mechanism, not a distributed locking service.

### Why a source hash and a policy version both matter

The same batch label is not enough to prove the same work is requested. The file
contents could have changed, or the meaning of valid data could have changed.
`digest` computes SHA-256 in chunks. The manifest stores source content identity
and `POLICY_VERSION`, currently `retail-v1`.

If either differs, reusing old output would be unjustified. The code fails and
requires another batch/root instead of deciding silently whether to overwrite,
merge or reinterpret prior evidence. The version is a maintained contract: changing
policy code without updating the version is something developers must avoid.

`output_digests` checks for initial Delta log commits and hashes table Parquet/JSON
files. `verify_manifest` compares these against the stored set. It can detect missing,
changed or added relevant output artifacts. Hashes are integrity comparisons, not
cryptographic proof of authorship, and the code does not re-run every business
validation during reuse.

### The manifest is the publication decision

After all stages succeed, the runner saves the completed report, obtains output
hashes and writes `batches/<batch-id>.json`. That manifest records the successful
run and exact output locations. It is the place consumers should follow to locate
published batch data. Directory existence alone is not completion.

`save_json` writes a complete temporary file and publishes it using either an
exclusive hard link or replacement. Exclusive publication is used to reserve the
initial UUID report without racing another caller. Replacement allows a running
report to become terminal. Temporary-file cleanup happens in `finally`.

This atomic visibility applies to that JSON file. It is not one transaction across
four Delta tables, reports and the manifest, and the code does not claim filesystem
power-loss durability through explicit fsync. There can be partial evidence between
steps. The purpose of the manifest is to separate a declared complete result from
unfinished attempts, not to erase every possible crash window.

### Exactly what a repeat does

If a manifest exists, the runner verifies source, policy and outputs. If they match,
it copies the original data measurements/output paths into a fresh invocation report,
sets status to `reused`, and records `reused_from_run_id`. It does not write new
Bronze/Silver/Gold tables for this invocation.

That is a concrete guarantee: repeated processing requests do not create new data
effects for an unchanged published batch. It is not a universal “exactly once”
guarantee across filesystems, networks and databases. Reused counts describe the
referenced result, so downstream totals must not count them as new processing.

For the standalone CLI, Spark is created before this reuse decision, so an A6
reused command can still start Java. C1 adds its own check before creating Spark
and directly reuses original reports; its completed verification can avoid starting
Java entirely. These are different entrypoints with different startup behavior.

### Walk through three failures

| Interruption point | Evidence left | What a later invocation can do |
| --- | --- | --- |
| After Bronze, before Silver completes | Failed/running report and partial attempt; no batch manifest | Start a new isolated attempt; retain the old one |
| After completed report, before batch manifest | A report may look complete but the batch is not published | Process again under a new UUID; consumers must not infer publication from the old report alone |
| After batch manifest, before a caller receives success | Published tables/manifest may already exist | Verify and reuse those outputs on a new invocation |

Failures while updating evidence can require investigation; the system does not
silently repair every contradiction. C1 additionally checks its original report
against its completion manifest and rejects disagreement. Absolute paths mean
moving a completed artifact tree is unsupported without a new build.

**Evidence to cite:** `test_partial_write_retry_reuse_and_conflict` in
[test_run.py](../tests/integration/test_run.py) injects a write failure and checks
retry/reuse/conflict behavior. The assertion that “retries work” needs a failure
between meaningful stages, not just two clean successful commands.

**Interview explanation:** “I treat a completed batch as an immutable published
result. Each execution writes to its own attempt root; a manifest selects the
successful artifacts. Reuse requires matching source, policy and output integrity.
This gives controlled local replay while retaining failed-attempt evidence.”

## 10. Monitoring: separating retail meaning from a shared contract

At this point the retail job has a report. Why create another event format?
Because a monitoring store should eventually accept another pipeline without
learning that pipeline's business columns. A file-ingestion pipeline might report
unreadable documents rather than missing customers. Both still have identity,
status, timing, named counts and evidence.

[pipelines/monitoring.py](../pipelines/monitoring.py) performs retail translation.
[monitoring/events.py](../monitoring/events.py) defines shared message rules.
Neither needs a Spark session to adapt a saved report.

### Follow `adapt_report` through our six-row example

It requires the supported retail producer/schema and expected report fields.
It puts input/valid/quarantine counts into `row_counts`. It creates quality
measurements with count, denominator and recomputed rate: duplicate 2/6, missing
customer 2/6, invalid amount 2/6, and quarantine 4/6. Producer schema, policy,
source hash and exact revenue text become properties. Source/report/table paths
become evidence references.

It then applies both the generic contract and retail-specific checks. Generic
validation can require a nonnegative count and consistent rate. The retail adapter
can additionally require input = valid + quarantine and every retail quality count
to fit within quarantined rows. These relationships should not be imposed on a
different producer whose output count semantics are different.

For successful/reused retail reports, the adapter requires known counts, source
hash, revenue, all four outputs and consistent rates. It checks that completed
versus completed-with-warnings agrees with quarantine for original processing.
It does not blindly trust a report because it contains the expected keys.

### Why `validate_event` returns a new normalized object

It checks the exact top-level field set, contract version, IDs, statuses, timing,
counts, rates and named mappings. It deep-copies the input and converts timestamps
to UTC. Two strings representing the same instant can then be compared in a
consistent representation without mutating the caller's dictionary.

The small helpers make these rules reusable: `_require` raises an explanatory
`EventValidationError`; `_text`, `_count`, `_uuid` and `_timestamp` validate common
shapes; `_named_mapping` constrains metric/property names. `_count` explicitly
rejects booleans as counts even though Python treats `bool` as an integer subclass.
Counts fit signed 64-bit storage, matching the PostgreSQL metric columns.

`quality_metric` checks count ≤ denominator and computes the rate. An unknown
numerator or unknown/zero denominator gives null. `validate_event` compares any
supplied rate with the derived one using a small numeric tolerance and requires
finite values. The input message cannot say “2 of 6” while claiming a rate of 0.

Lifecycle rules require finish/duration for terminal events and absence of those
fields' values for running events. Only failed events carry error text. Reused
events must reference a different UUID. These constraints prevent ambiguous states
before they are stored or displayed.

### Why strict JSON parsing matters before semantic validation

`loads_json` rejects duplicate object keys through its nested `unique_object`
helper and rejects NaN/Infinity through `reject_constant`. If the parser silently
accepted two different `status` keys, semantic validation would only see whichever
value survived. We reject that ambiguity at the earlier boundary.

`dumps_event` validates and produces sorted, finite JSON. `export_report` uses a
stable path keyed by pipeline/run. Identical content is retained; a changed snapshot
is atomically replaced. It never generates a new execution UUID just to export
the same report again.

The file exporter is not an append-only audit store and does not enforce B2's full
transition-conflict policy. Likewise, valid evidence paths are references: generic
validation does not open them or prove the producer actually ran the computation.
Structural validation and evidence verification are related but different jobs.

**Interview explanation:** “I kept producer-specific semantics in an adapter and
shared event semantics in a generic validator. That gives the API, CLI and database
one contract while allowing a future producer to define its own meaningful metrics.”

## 11. PostgreSQL: identities, transactions and concurrency

Open [monitoring/store.py](../monitoring/store.py) and the
[SQL migration](../monitoring/migrations/001_executions.sql). The problem is not
merely “save JSON somewhere.” We need a consistent answer when two callers submit
the same execution, when a running snapshot becomes terminal, and when writing
its related metric rows fails halfway through.

### Why execution identity is a composite key

`executions` has primary key `(pipeline_id, run_id)`. Batch ID is not the key:
different invocations of one batch need distinct stored outcomes. Including pipeline
identity keeps the producer boundary explicit. `row_counts` and `quality_metrics`
use that identity plus metric name and foreign-key back to the execution.

The execution row stores the full normalized event in `jsonb`, along with selected
status/time/batch columns for queries. Named metric rows offer a relational form
that can be queried independently. This duplicates some information, so keeping
the representations synchronized is part of the submission transaction.

Currently `get`, `list` and B5 history retrieve the stored event JSON; they do not
reconstruct it by joining metric tables. Do not claim the history command performs
analytics over a normalized metric-table join when that is not what the SQL does.

### Follow a first submission

`EventStore.__init__` stores a connection string. `submit` first calls
`validate_event`, then opens a connection/transaction using `with connect(self.dsn)`.
The insert uses this actual SQL fragment:

<!-- sql-excerpt: monitoring/store.py -->
```sql
ON CONFLICT (pipeline_id, run_id) DO NOTHING RETURNING run_id
```

If a row was inserted, the result contains its run ID and outcome becomes `created`.
`_write_metrics` writes the count and quality rows. Successful exit from the connection
context commits the work. An exception rolls it back.

For our example, the transaction writes an execution snapshot, row-count records
for 6/2/4, and quality measurements based on denominator 6. There must not be a
committed execution snapshot with only some of the intended metric rows because
the last insertion failed. This is the consistency requirement the database
transaction provides.

### What happens when the identity already exists

The insert does not overwrite the existing event. Instead, the code reads it using
`SELECT ... FOR UPDATE`. This locks that execution row while it checks transitions,
so competing updates cannot both make decisions from the same unlocked old state.

Actual decision block:

<!-- excerpt: monitoring/store.py -->
```python
if old == event:
    return "unchanged"
if old["status"] != "running" or event["status"] == "running":
    raise EventConflict("Only identical redelivery or running-to-terminal updates are allowed")
if any(old[name] != event[name] for name in ("contract_version", "batch_id", "started_at")):
    raise EventConflict("Execution contract, batch and start time cannot change")
```

First, an identical normalized event is a safe redelivery, so nothing is rewritten.
Second, any different terminal event is a conflict, and a different running snapshot
is also rejected. The only allowed different snapshot is a running-to-terminal
transition. Third, that transition cannot redefine contract version, batch or start
time. This is a state transition for the same execution, not an arbitrary update.

For a valid transition, the execution row and its metric rows are replaced within
one transaction. `_write_metrics` deletes the old child metric rows before inserting
the new complete set. That prevents a metric omitted from the new snapshot from
accidentally surviving as stale data. A failure in the replacement rolls the whole
transaction back, including those deletes.

### Walk through two competing callers

If two callers submit the same new UUID, the uniqueness constraint decides which
insert can create the row. The other resolves the conflict and compares the stored
event under row locking. Identical content becomes unchanged. Conflicting terminal
content cannot both become accepted history. This behavior needs both database
constraints/locking and application transition rules; a Python-only “check then
insert” outside a transaction would leave a race window.

The consequence is delivery at least once can be tolerated by the receiver through
idempotent submission. It is not a claim that the network delivers each message
exactly once, or that we retain an append-only audit record of every intermediate
state. The table stores the accepted current snapshot.

### Why validation exists in Python and SQL

Python supplies precise contract errors before attempting a write. SQL constraints
also protect status/time/count/rate relationships and referential integrity at
the storage boundary. They have different roles. A database constraint alone
does not replace the complete event contract, and application validation alone
does not create a uniqueness guarantee under concurrent insertions.

Parameterized SQL passes values separately from SQL syntax. In `list`, dynamic
column names come only from a fixed internal tuple; caller values remain parameters.
`connect` sets connection, statement and lock timeouts so failures are bounded.
`get` returns one event or None, `list` applies bounded pagination, and `ready`
checks the expected tables can be queried. Readiness is not an integrity audit.

### Why migrations have hashes

`migrate` obtains a transaction-scoped advisory lock, creates/reads the migration
ledger and finds bundled SQL files using `importlib.resources`. It records each
filename and checksum. A matching applied file is skipped; changed applied SQL
or a database migration unknown to this application is rejected.

Editing an old migration cannot retroactively change a database already initialized
from it. The checksum makes that inconsistency visible. A new schema change should
be another versioned SQL migration. The caller runs migration explicitly rather
than having every request attempt schema modifications.

`database_url` reads the environment; `monitoring.cli.main` exposes migration,
submission and query operations. `scripts/postgres.sh` starts a project-owned
cluster using a private local Unix socket with TCP listening disabled. The `_test`
database is separate from normal development history. This is not a public
production database authentication/availability design.

**Evidence to cite:** `test_concurrent_identical_submissions`,
`test_concurrent_conflicting_terminal_updates` and
`test_metric_failure_rolls_back_execution_and_children` in
[test_store.py](../tests/integration/test_store.py). The last deliberately breaks
metric writing to check the transaction claim, rather than assuming it from syntax.

**Interview explanation:** “I use a database identity and transactional update policy,
not just file naming, to make repeated delivery safe. Identical snapshots are accepted
without duplicate effects; only a stable running execution can become terminal;
conflicting terminal evidence is rejected.”

## 12. The API: one request all the way to a database commit

Open [api/app.py](../api/app.py) and [api/models.py](../api/models.py).
The API makes the existing monitoring operations available to another process over
HTTP. It does not introduce another pipeline implementation or storage policy.

### Why the app is a factory

`create_app(dsn=None)` constructs an application with one configured `EventStore`.
Tests can supply a dedicated database connection string; normal startup reads the
environment. The nested route/exception handlers share that store. Importing the
module is not the same as starting a server or executing Spark.

`scripts/api.sh` launches Uvicorn with the factory bound to 127.0.0.1:8000. That
is a local service with no implemented authentication. Public deployment would
require additional work; the presence of FastAPI is not that work.

### Trace `POST /v1/runs` without skipping boundaries

1. The request arrives with a content type and bytes. `parse_event` requires
   `application/json` and reads the body while counting bytes, rejecting over 1 MiB.
2. It parses through `loads_json`, so duplicate keys and non-finite constants are
   rejected before they can disappear into an ordinary dictionary.
3. It checks UTF-8 representability and calls `ExecutionEvent.model_validate`.
4. `ExecutionEvent.enforce_contract` delegates to the same generic validator used
   elsewhere. Pydantic also provides typed models for the API schema/responses.
5. The route passes `event.model_dump()` to `EventStore.submit`.
6. The store applies its transaction/conflict rules and returns created, updated
   or unchanged. The handler turns that into the HTTP status and receipt body.

Actual submission handler:

<!-- excerpt: api/app.py -->
```python
def submit(event: Annotated[ExecutionEvent, Depends(parse_event)], response: Response):
    outcome = store.submit(event.model_dump())
    response.status_code = 201 if outcome == "created" else 200
    return {"outcome": outcome, "pipeline_id": event.pipeline_id, "run_id": event.run_id}
```

`Depends(parse_event)` names the validation step before the handler receives its
event. The handler is deliberately short: the HTTP layer translates transport
details, while the shared store owns persistence semantics. A CLI submission and
an HTTP submission should not disagree about whether terminal evidence can change.

### Why the request is parsed manually before Pydantic

Once ordinary JSON parsing has discarded a duplicate key, a model validator cannot
recover that ambiguity. The byte/strict-JSON stage must come first. The body limit
is checked against actual streamed bytes rather than relying only on a client
header. The UTF-8 check catches escaped lone surrogates that can parse as Python
text but cannot be emitted as valid UTF-8.

Because the body parser is a custom dependency, `openapi` explicitly registers
the `ExecutionEvent` request schema so `/docs` still describes the correct body.
This is documentation about the HTTP contract, not a business dashboard.

`QualityMetric` and `ExecutionEvent` forbid extra fields and use strict numeric
types where needed. `Submission` describes the write receipt; `RunPage` describes
list results. The API reuses contract semantics instead of keeping a divergent
copy of lifecycle/denominator rules.

### What the other handlers actually prove

`ready` calls the store's table checks. `list_runs` validates filters and bounded
pagination before delegating. `get_run` looks up an exact pipeline/run UUID and
returns 404 when absent. Exception handlers translate conflicts to 409, PostgreSQL
representation errors to 422 and database availability/schema errors to 503.

Wrong content type is 415, too-large body 413, malformed JSON 400 and invalid event
content 422. Those distinctions help a caller decide whether to fix its payload,
resolve an identity conflict or retry after a service problem. Errors do not expose
the raw database connection details.

If Workflow B already stored the same event, submitting it here should return
200/unchanged. It should not create a new pipeline UUID or rerun the source. This
is an easy live demonstration of the boundary you should be able to explain.

**Interview explanation:** “The API is a transport adapter over the same contract
and store as the CLI. I validate raw-message ambiguity before semantic validation,
bound requests, return meaningful conflict/error statuses, and keep heavy Spark
processing outside the request path.”

## 13. Airflow: processing success and reporting success

Before orchestration, the individual operations already work. Airflow's role is
to coordinate them and expose failures/retries. Open
[retail_pipeline.py](../orchestration/dags/retail_pipeline.py) and
[worker.py](../orchestration/worker.py).

### The dependency that prevents a false success

Actual task construction and graph:

<!-- excerpt: orchestration/dags/retail_pipeline.py -->
```python
process_batch = command("process_batch", "process", retries=1, retry_delay=timedelta(seconds=5))
publish_events = command("publish_events", "publish", trigger_rule="all_done", retries=2,
                         retry_delay=timedelta(seconds=5))
verify_outcome = command("verify_outcome", "verify")
process_batch >> publish_events >> verify_outcome
process_batch >> verify_outcome
```

Publishing must run after processing is done, even when processing failed: a failed
job is exactly something we need to observe. That is why it uses `all_done`. But
successful delivery of a failed event must not make the overall workflow successful.
The final verification directly depends on processing as well as publication,
with the normal success requirement.

If you removed the direct process → verify dependency, you would weaken that
relationship: a successful failure-reporting task could allow final verification
to run without a successful processing prerequisite. The worker also checks the
latest receipt, but the DAG structure should express the intended dependency rather
than rely solely on downstream custom checks.

One processing retry means up to two tries; two publication retries mean up to
three tries. These are independent retry budgets. Each task has a 20-minute timeout.
The DAG is manually triggered (`schedule=None`), with catchup disabled and maximum
one active DAG run. We have not implemented automatic daily input discovery or
date-to-source backfill mapping.

### Why the DAG launches a worker instead of containing Spark logic

The `command` helper creates a `BashOperator` with a fixed shell action and passes
parameters through environment values. Source strings are not injected directly
into executable shell text. The DAG parser imports Airflow but does not launch
Spark or open a monitoring connection during parsing.

The worker runs in `.venv`; Airflow is installed in a separate environment using
pinned constraints. That keeps its dependency requirements from forcing changes
into the existing Spark/API environment. Airflow's SQLite metadata records DAG
task state; PostgreSQL records PipelineIQ monitoring events. They are different stores.

### Follow `process` through a failure and retry

`scope_path` hashes the orchestration run key into a stable directory. Each task
attempt has a padded attempt number so its evidence can be ordered. `process`
locks that attempt directory and checks for an existing receipt.

If the same source path, batch and pipeline root already have a receipt for this
attempt, it returns the recorded exit code. This is receipt reuse, not a fresh
content validation of the source file. New work should have an appropriate new
batch/run identity. A genuine retry uses the next attempt number.

For a new attempt, the worker allocates a pipeline UUID before Spark starts and
passes it to `run_pipeline`. It can then locate that exact report if processing
raises. It stops Spark in cleanup and adapts the actual report when available.

If startup fails before any report exists, it builds a generic failed event with
unknown row counts and `failure_stage=worker_startup`. The fallback duration includes
startup work, while a normal report retains the runner's narrower timing scope.
This distinction matters if someone later tries to compare durations indiscriminately.

The worker adds orchestration run/attempt properties, saves `event.json`, then
`receipt.json`, and returns a nonzero code for failure. The next attempt can succeed
without deleting the earlier failed event. A Spark shutdown warning is reported
separately from already committed processing results.

### Why delivery can be retried without Spark

`publish` finds all `attempt-*/event.json` files for the orchestration scope and
submits them to `EventStore`. After each accepted submission it saves `published.json`
with the UUID and outcome. This includes failed attempts before the final success.

Suppose PostgreSQL commits, then the worker dies before writing the acknowledgement.
The next publication retry sends the same event. The store returns unchanged, and
the worker can save the missing acknowledgement. This is why receiver idempotency
was needed before reliable orchestration delivery.

`verify` requires a successful latest processing receipt and matching acknowledgement
for every retained event. It checks local evidence; it is not a fresh database
integrity audit. The `save` helper atomically replaces receipt/event JSON, and
`main` dispatches the three actions from environment configuration.

### What the demonstration establishes

The real DAG checks cover healthy success, published-batch reuse, permanent source
failure and a source arriving after the first failure. They inspect DAG state,
saved events and data attempts. `dags test` runs actual task work locally; the
demonstration is not a continuously deployed scheduler/executor installation.
The setup configures LocalExecutor, but these commands use default local testing
without `--use-executor`.

All tasks share one host/filesystem. Hard kills can prevent event/receipt creation.
Automatic crash reconciliation, retention and multi-host operation remain outside
the implemented guarantee. Those limits should accompany any interview claim
about reliable retries.

**Interview explanation:** “I separated processing, event delivery and final outcome.
The DAG can report a failure even when the data task fails, while still refusing
to label the workflow successful unless processing and delivery both succeeded.
Saved attempt events plus idempotent submission allow delivery retries without
re-running the expensive data job.”

## 14. History: comparisons that do not mislead

Now executions are stored. An easy next step would be to sum all their counts
and compare every adjacent row. That would be wrong for reused, failed or
semantically incompatible runs. Open [monitoring/history.py](../monitoring/history.py)
and ask which populations each number actually describes.

### Why fetching and comparing are separate functions

`history(dsn, pipeline_id, limit)` retrieves the latest bounded execution window
in one query. It asks for `limit + 1` rows, returns at most `limit`, and uses the
extra row to report whether the window was truncated. The default is 20 and the
maximum 1000. This avoids quietly presenting a small slice as all-time history.

`compare(events, pipeline_id)` can then be tested without a database. It validates
every event, rejects mixed pipeline IDs and duplicate execution identities, and
sorts by actual start time/UUID before calculating comparisons. The SQL lookup
and arithmetic have separate tests because they can fail for different reasons.

### The two dictionaries inside `compare`

`previous` maps each version group to its latest eligible processing event.
`groups` collects the eligible events for group totals. The version key contains
contract version, producer schema version and policy version. This prevents a
change in definitions from silently becoming a comparison of supposedly identical
metrics. Missing version information forms a null-version group; it does not prove
semantic compatibility.

Only completed and completed-with-warnings events enter those dictionaries.
All statuses still appear in output rows and status counts. A failed execution
can have partial counts; a reused execution describes earlier data effects. Neither
should advance the baseline for the next completed processing comparison.

Consider this invented history:

```text
run 1: completed, input 100
run 2: reused from run 1, input 100
run 3: failed, partial input 80
run 4: completed, input 90
```

There are four recorded executions, two eligible processing runs, and 190 input
rows in successful-processing totals. Run 4 compares with run 1: -10 rows. The
report does not claim that only 190 rows were ever read across all attempts; failed
partial I/O is outside that completed-work total.

“Previous” is bounded by the fetched window and version group. If the true earlier
eligible execution is outside that window, a comparison may be absent. The tool
does not query the whole database to fill an unlimited baseline history.

### Why unknown coverage accompanies totals

For each named count, the report sums known values and records known/unknown run
counts. If every value is unknown, the total is null. Otherwise a subtotal of
known measurements is explicitly not a total over all runs.

For a quality rate it sums counts and denominators from runs where both were known.
It then divides. With 1 defect in 10 rows and 9 in 900, the correct combined rate
is 10/910, not the average of 10% and 1%. A zero combined denominator remains null.
Metrics with overlapping categories are still not added as distinct bad rows.

Duration and count deltas are arithmetic differences. A rate change of 0.25 means
25 percentage points. None of these automatically constitutes an alert, a threshold
violation or a root-cause conclusion. B5 is the observation step that later rules
can build on.

`markdown` renders the same structured result produced for JSON output. `_cell`
escapes table delimiters, line breaks and HTML-sensitive text so an unusual identifier
does not become misleading rendered markup. `main` selects output format and reports
query errors. Arbitrary producer properties such as revenue are not summed because
the generic contract does not define compatible monetary units for them.

**Interview explanation:** “I distinguish execution count from newly processed data.
My history report exposes its query window, compares only eligible runs within
compatible versions, and reports unknown coverage instead of treating missing values
as zero. It computes changes; it does not yet decide which changes are anomalies.”

## 15. C1: creating evaluation evidence without giving away the answer

Before building a detector, we need examples whose intended conditions are known
and whose observed measurements are real. Open
[evaluation/corpus.py](../evaluation/corpus.py). C1 automates repeated calls to
the existing pipeline rather than generating pretend report rows from scenario names.

### Why the recipe describes observations, not just CSV rows

One observation is one original completed pipeline execution. It can contain
around 100 transactions or none. `specifications` creates the ordered observation
recipe with batch/observation ID, sequence, synthetic date, source seed, split,
scenario and exact generation parameters.

The full recipe has 24 healthy baseline observations, 12 validation observations
and 12 test observations. Each held-out split has six healthy and six incident
observations. Incident families are duplicate spike, missing-customer spike,
invalid-amount spike, volume drop, mixed quality and empty batch.

Requested full-profile volume varies from 90 to 110 before reductions, with
seeded choices and floor-divided injection counts. Each source gets a distinct
seed and synthetic date. This makes the recipe reproducible while avoiding 48
identical source files. Runtime execution timestamps remain real; the synthetic
dates order input scenarios, not claims that jobs were run over 48 actual days.

### Why preparation independently measures the generated CSV

`_prepare` calls the existing generator, counts source properties using Python's
CSV reader, records hashes and writes `plan.json`. It verifies expected input,
duplicate, missing-customer and invalid-amount counts independently of the Spark
report. This reduces the chance that we merely repeat the pipeline's mistake in
the expected values. Those independent counters are tailored to this controlled
fixture format, not a general replacement for all retail validation rules.

The plan records recipe/profile/seed and Python/PySpark/Delta runtime versions.
Existing configuration/runtime changes are rejected at that root. `prepare` wraps
this in a corpus lock so competing builders cannot interleave the same plan's
creation. `encoded` makes deterministic finite JSON; `immutable_write` accepts
identical content but does not replace conflicting artifacts.

### Why completed observations are read instead of re-invoked

Actual build branch:

<!-- excerpt: evaluation/corpus.py -->
```python
if not manifest_path.exists():
    if max_new_runs is not None and new_runs >= max_new_runs:
        return {"status": "incomplete", "completed": len(index), "planned": len(plan["observations"])}
    if spark is None:
        spark = create_local_spark("pipelineiq-c1-corpus")
    run_pipeline(spark, source, observation_id, root / "pipeline")
    new_runs += 1
report, report_path = _published_report(root, spec, POLICY_VERSION)
```

Without a completion manifest, this observation needs processing, subject to the
optional new-run budget. Spark starts lazily once and is shared for missing work.
With a completion manifest, processing is skipped and the original report is checked.
Calling the runner again would produce a reused invocation with different timing
and UUID; that is not another independent observation for detector evaluation.

`_published_report` verifies that evidence stays under this corpus root, checks
source/policy/output hashes, compares report against manifest, requires an original
successful status and compares measured counts to planned source counts. Existing
files are not accepted merely because their names look plausible.

If export fails after a batch commits, a resume can recover the original report
and finish the event/feature export. It does not have to rerun expensive processing
or manufacture replacement measurements. Failed attempts remain diagnostic data
and are not silently included as labeled completed observations.

### Why features, labels and provenance are different artifacts

`features.jsonl` contains the observation join key, six actual counts and four
actual rates. `labels.jsonl` contains split/scenario/truth and synthetic ordering.
`index.jsonl` connects observations to original reports/events, UUID, source hash,
status and duration. The report still holds the remaining original evidence.

The detector's eventual input should contain information available at decision
time, not the answer we injected. `is_incident`, scenario and generation parameters
would leak truth. Even the observation ID sequence reveals split/order, so the
final manifest explicitly lists permitted `feature_columns`. A join key is not
automatically a safe predictor just because it is stored next to measurements.

Duration stays in provenance but out of the numeric feature allowlist. It is a
real measurement affected by JVM warmup and load, not a controlled quality signal
for this particular corpus. We preserve it without pretending it is reproducible.

Only after all observations are available does the builder publish the JSONL
tables and finally `dataset.json`. The latter is the complete-dataset marker
with totals and hashes. An intentionally paused build returns incomplete rather
than quietly publishing a smaller dataset under the full recipe name.

### Why these splits are useful but limited

Baseline provides healthy reference data. Validation is where future settings can
be chosen. Test is for evaluating frozen choices. Future preprocessing and model
fitting must follow those boundaries too; separate files alone cannot prevent
someone later fitting on all rows.

Both validation and test contain the same incident families with different draws.
They do not establish performance on entirely unseen incident types. Healthy fixtures
have no injected background defects and the anomalies are deliberately clear.
The corpus does not simulate seasonality, schema drift, late arrival or production
noise. A good score on it would not alone prove production detection quality.

The last full corpus checkpoint, 2026-12-03, had 48 original observations: 36
healthy and 12 incidents. Actual measured totals were 4,453 input rows, 4,194 valid
and 259 quarantined. The corpus had 40 completed and eight completed-with-warnings
statuses. Volume-drop and empty incidents can be technically completed. These
are processing facts, not a precision/recall result.

**Interview explanation:** “I built reproducible evaluation inputs but obtained
features by executing the real pipeline. Labels, splits and provenance remain
separate from the allowed numeric features. Resume keeps one original observation
per batch. This prepares an honest evaluation boundary before selecting a detector.”

## 16. Tests as evidence for engineering claims

An interviewer can reasonably ask, “How do you know that works?” Answer with the
behavior you tested, not only the number of tests or the library you used.

| Claim | Relevant evidence in this repository |
| --- | --- |
| Source incidents are reproducible | `tests/unit/test_generate.py` checks repeated values, exact defects and configuration/file conflicts |
| We preserve source rows before quality decisions | `tests/integration/test_bronze.py` checks real stored rows, schema and malformed inputs |
| Bad numbers do not quietly become valid | `test_bad_numbers_do_not_crash_or_round_into_valid_data` exercises the actual Spark expressions |
| Duplicate selection has a stable preference | `test_duplicate_survivors_are_stable_and_prefer_valid_rows` checks which business row survives |
| Outputs account for all input rows | `test_saved_outputs_reconcile_and_retain_evidence` verifies actual Delta outputs and reasons |
| Retry after partial output is safe | `test_partial_write_retry_reuse_and_conflict` injects a meaningful write failure and follows recovery |
| Unknown failure measurements stay unknown | `test_failure_report_keeps_unknown_counts_null` checks failure evidence |
| Database submission is atomic | `test_metric_failure_rolls_back_execution_and_children` forces metric failure and checks rollback |
| Concurrent submissions honor identity | The concurrent submission/terminal-update tests use actual PostgreSQL |
| HTTP validates before storage | `tests/integration/test_api.py` exercises invalid bodies, lifecycle conflicts and database-backed responses |
| Delivery retry does not mean processing retry | `test_delivery_retry_and_missing_acknowledgement` checks retained event/acknowledgement behavior |
| Workflow failure stays visible | `tests/airflow/check_workflow.py` checks actual DAG states and saved events across four scenarios |
| Corpus resume preserves original observations | `test_smoke_corpus_resume_publication_and_integrity` interrupts export after a batch commit and resumes |

The full regular suite last recorded **170 passing tests, one existing
Starlette/HTTPX deprecation warning and no skips on 2026-12-03**, with real Spark
and PostgreSQL enabled. The four separate real Airflow scenarios passed at the
2026-11-24 checkpoint. The 48-run C1 build and no-JVM repeat verification were
additional checks. Those dates and conditions matter: this guide rewrite is not
a fresh runtime benchmark.

For this rewrite, the focused six-row teaching example was checked using the actual
Spark transformations, and all 13 quoted Python excerpts plus the SQL excerpt
were checked against source. Links/anchors and shell syntax were also verified.
These documentation checks are separate from the historical 170-test suite.

Some tests inject failure using monkeypatching, but still exercise the relevant
real boundaries. For example, a controlled exception after a write can prove
recovery behavior that repeated happy-path execution would never exercise. Other
tests are narrow pure-value checks because starting Spark is unnecessary to verify
JSON field validation. The test design follows the failure being examined.

The PostgreSQL fixtures require an explicitly selected database ending in `_test`
and use isolated random pipeline IDs. Tests can skip without the database variable;
therefore “pytest passed” alone does not establish that real storage was checked.
Airflow also needs its separate environment/check commands.

To rerun the regular integration coverage after relevant code changes:

```bash
bash scripts/postgres.sh start
export PIPELINEIQ_TEST_DATABASE_URL="host=$PWD/.cache/postgres-socket port=55432 dbname=pipelineiq_test"
bash scripts/test.sh
```

**Interview explanation:** “I test invariants and failure recovery at the layer
where they are enforced. Pure contract checks are fast unit tests; persistence,
SQL concurrency and orchestration claims need the real engines. I distinguish
those results from mocked cases and from tests skipped for missing services.”

## 17. How to explain the whole project in an interview

An effective explanation connects a problem to an implementation choice and its
evidence. Tool names alone do not show ownership. Use the following examples as
practice, then describe the design in your own words while pointing to the code.

### A 30-second introduction

> PipelineIQ is a local data-pipeline observability project. It processes synthetic
> retail transactions through raw, validated, quarantined and aggregated Delta
> tables, then records actual execution and quality measurements. I focused on
> retaining bad-row evidence and making reruns, failures and repeated event delivery
> understandable. The monitoring layer stores a generic event contract in PostgreSQL,
> exposes it through FastAPI, and supports Airflow orchestration and history
> comparisons. The current endpoint is a reproducible evaluation corpus; automatic
> anomaly detection and AI investigation are planned next.

This gives the problem, current scope and an engineering focus before listing
every dependency. It does not imply a production deployment or a trained detector.

### A two-minute walkthrough

Start with the source: “I use deterministic fixtures with explicit defect counts
so I know what I supplied.” Explain the pipeline: “Bronze preserves values; the
quality module adds reasons and selects duplicate survivors; Silver contains typed
accepted rows; quarantine retains rejected originals; Gold groups accepted sales.”

Then explain correctness: “I reconcile counts between stages, measure overlapping
quality categories separately, and keep unknown values distinct from zero.” Use
the six-row example: six in, two accepted, four rejected, 32.00 revenue. Make clear
that this is your teaching example, not a production performance statistic.

Next explain reliability: “Every invocation has its own report and attempt directory.
A completion manifest identifies published output. Identical batch content/policy
can reuse verified output; conflicts are rejected. Failed attempts remain inspectable.”

Then monitoring: “The retail adapter converts the report into a shared event.
PostgreSQL submission uses stable identity and transactions. The API exposes those
same operations. Airflow coordinates processing and delivery separately so failure
reporting cannot hide a failed job.”

Finish with current evaluation: “The full C1 corpus has 48 real pipeline observations
with separate labels and held-out splits. I have not selected an anomaly model yet;
the next step is a transparent baseline so later ML claims can be compared fairly.”

### What to draw on a whiteboard

Draw the transaction path first, with quarantine branching from validation. Add
the run report beside it, then an adapter leading to monitoring storage. Place
API and CLI as access paths to the same store. Place Airflow above the pipeline
and publication steps, not in place of storage. Add the C1 recipe as a caller of
the same pipeline and its labels beside, not inside, numeric features.

Mark three important boundaries on the drawing:

1. **Processing versus observation:** a CSV operation is different from storing
   a report about that operation.
2. **Attempt versus published batch:** partial output is not a completed result.
3. **Observed metric versus evaluation truth:** an incident label does not mean
   the system predicted an incident.

Then ask the interviewer which boundary they want to explore. You should be able
to open the corresponding function and follow it, rather than expanding into an
unconnected overview of every technology.

### Three engineering challenges you can explain with evidence

**Challenge: retry after a partial write.** The problem was that Silver and
quarantine are separate table transactions. The design uses fresh attempt roots
and publishes a manifest only after successful completion. Point to
`execute_attempt`, `run_pipeline`, `verify_manifest` and the failure-injection
test. The result you can claim is verified local recovery/reuse behavior, not
universal exactly-once processing or measured uptime improvement.

**Challenge: conflicting duplicate records.** The problem was that repeated
transaction keys could carry different quality/time values. The design ranks
otherwise-valid rows first, then time and source payload, and quarantines excess
occurrences. Point to `classify_transactions` and the stable-survivor test. Discuss
the tradeoff: batch-scoped sorting/grouping and no global deduplication across history.

**Challenge: a lost delivery acknowledgement.** The event may already be committed
when a worker loses its acknowledgement. The design combines retained events,
database idempotency and publication receipts. Point to `EventStore.submit`,
`worker.publish`, and the missing-acknowledgement test. The result is safe redelivery
of identical evidence; it is not a claim that the network never duplicates messages.

For any challenge, keep the structure **problem → code decision → test → remaining
limit**. If you cannot explain the test or limit, return to that chapter before
memorizing a polished interview answer.

### Claims that are supported and claims to avoid

| Supported by this implementation | Not established by this implementation |
| --- | --- |
| Local real Spark/Delta processing with reconciliation checks | Large-scale distributed performance or a production throughput figure |
| Explicit within-batch duplicate survivor policy | Deduplication across all historical batches |
| Isolated attempts and verified published-output reuse | One distributed transaction across every subsystem |
| Transactional, idempotent event submission with conflict rules | Universal exactly-once network delivery |
| Manual Airflow DAG and tested retry/failure scenarios | Continuously deployed scheduling, automated backfill mapping or multi-host recovery |
| Generic event storage separate from retail policy | No adapter work needed for every possible future producer |
| A 48-observation measured evaluation corpus | A trained model, detection accuracy or production anomaly performance |
| A local query/submission API | An authenticated public service with rate limiting and availability guarantees |

If asked about scale, report the actual corpus/workload and explain what would
need changing. If asked about AI, state the implemented boundary and the planned
next step. Specific limits show that you understand the system's behavior.

## 18. Follow-up questions and the reasoning behind the answers

### Why not use pandas for these small files?

For this data size, pandas or Python could work. Spark is used to build and test
data engineering patterns such as typed transformations, windows, shuffles and
Delta persistence. The project does not claim that Spark is faster on these tiny
fixtures. A practical production choice would depend on measured workload, cost,
latency and operational requirements.

Code to discuss: `create_local_spark`, `classify_transactions`, `aggregate_daily`.
The important ownership point is separating the chosen learning architecture from
an unsupported performance justification.

### Why use both Delta and PostgreSQL?

Delta holds transaction datasets at processing stages and their table commit
history. PostgreSQL stores small searchable execution snapshots and measurements.
The API should not scan a transaction table just to list recent job statuses, and
the pipeline should not put every raw transaction into the monitoring event store.
They serve different access patterns. This adds operational complexity, which is
why the standalone pipeline works without requiring the database.

### Is Bronze completely raw?

It preserves parsed source field values as strings with metadata. It does not
preserve CSV quoting or file bytes inside the table. `execute_attempt` saves the
exact source bytes separately. Invalid structure can fail preflight before Bronze;
business-invalid values in a structurally valid record reach quality classification.
That is a more precise answer than “Bronze is always an exact copy.”

### Why keep rejected records instead of simply dropping them?

Dropping them would lose the explanation for a changed population and make replay
or investigation harder. Quarantine preserves originals and all applicable reasons.
The cost is retained data and eventual need for explicit retention/access policy.
The present project uses synthetic data and has no automatic cleanup.

### What happens if two valid duplicate records disagree on amount?

The current policy does not merge them or infer which amount is correct. It selects
by earliest parsed time, then source-payload ordering. The loser is quarantined
as a duplicate. This is deterministic and documented, but business stakeholders
could require another policy, such as a trusted source revision. That would be
a deliberate policy change with updated tests and version handling.

### What happens if all duplicates are invalid?

One still ranks first within the key group, but it retains its base validation
reasons and remains quarantined. Later ranks have their base reasons plus duplicate.
Duplicate ranking does not make an invalid row acceptable.

### What does idempotency mean in your project?

It depends on the operation. The generator accepts identical source bytes. A6
reuses verified published data but still records a new invocation. Event export
uses a stable pipeline/run path. Database submission returns unchanged for identical
normalized snapshots. Airflow receipt/publication behavior builds on these mechanisms.
Each has a different identity and side effect; one word does not make their
guarantees interchangeable.

### Are all four Delta tables committed together?

No. Each is separate. The batch manifest is our completion boundary across the
sequence, and failed attempts remain isolated. A reader must follow published
manifest paths. A hard crash can leave partial evidence, which is why the system
does not claim a cross-table or cross-service transaction.

### Why use a report plus a manifest?

The report describes an invocation, including failure or reuse. The manifest
selects the published result for a batch and carries artifact hashes. A report
can exist without publication; a reused invocation has a report but does not
replace the original batch's completion identity. Their responsibilities differ.

### Why not use the source filename as execution identity?

The same file/batch can be attempted several times. A UUID gives each invocation
its own timing/outcome while the batch identifier groups the logical work. Content
hashes identify bytes, not invocations. Stage and orchestration identities add
their own scopes. Choosing the correct identity is essential to avoiding incorrect
reuse or lost failure history.

### Why can an empty input be successful?

The pipeline can read a valid header-only file and produce valid empty outputs.
Execution success describes completion of that defined computation. Expected
volume is a separate decision. C1 labels intentionally include empty incidents
to demonstrate why status alone cannot detect all undesirable data conditions.

### Why does unknown differ from zero?

A failed job before ingestion has not measured input count. A successfully read
empty file has measured zero. Both may have a null quality rate, for different
reasons: missing measurement versus zero denominator. Counts, status and timing
together give the context. Forcing null to zero would hide failures or false health.

### Why is event validation repeated at several entrypoints?

Each entrypoint may be called independently. A CLI, API or worker can reach the
store without going through the retail adapter. The shared validator makes those
boundaries agree. SQL constraints add storage-level defenses and concurrency rules.
The code reuses validation logic rather than implementing inconsistent copies.

### Why reject updates to a terminal event?

A changed terminal snapshot at the same identity would silently rewrite what that
execution claimed. The current contract accepts identical redelivery or one
running-to-terminal transition with stable identity context. Corrections/audit
revisions would need an explicit future policy, not an unrestricted overwrite.

### What if the database goes down after data processing succeeds?

Standalone data outputs/report can remain published. In the DAG, the worker retains
an event locally, publication retries, and the DAG cannot report final success
while delivery fails. Retrying publication can submit the saved event without
rerunning Spark. A hard kill before event creation is a different recovery gap.

### Why not send Spark work through FastAPI?

HTTP submission here is an evidence operation, intended to be small and bounded.
Heavy processing has different resource, timeout and retry behavior. Keeping it
in the runner/worker lets the API expose consistent storage semantics and keeps
pipeline processing independently runnable. A future job-submission API would
need a separate contract and execution mechanism.

### Why not make Airflow do all the business logic?

The same retail functions must work from the CLI, C1 builder and tests. Putting
them inside DAG definitions would couple business rules to orchestration and
make import/runtime boundaries harder to control. The DAG coordinates; the worker
calls the existing application code.

### How would you add a second kind of pipeline?

Create that producer's own processing/report logic and an adapter that produces
contract-1 events with meaningful named metrics/properties. The generic store,
API and history support the common shape. Do not put the new domain's validation
rules into `monitoring.events`. Version and denominator semantics still need to
be explicit; generic structure does not guarantee comparable meanings.

### How would you add another retail quality rule?

Decide its source/type semantics and add its classification condition/reason.
Check that Silver/quarantine and duplicate preference behave as intended. Add
boundary/overlap tests. If exposing a new measurement, update runner extraction
and the adapter's retail metric definitions and tests. Review policy versioning,
existing manifest reuse and any C1 recipe/feature changes rather than silently
reinterpreting old evidence. Adding a check to `checks` is only part of the change.

### How do you know your test data is not leaking into evaluation?

C1 gives disjoint observation IDs/seeds/dates and separate label files, with an
explicit numeric-feature allowlist. Later fitting/preprocessing must use the
baseline and tuning must stay within validation, leaving test for frozen evaluation.
The current fixture construction supports those rules but does not enforce every
possible future modeling mistake. Also, shared incident families make this a test
of new draws, not unseen-family generalization.

### What is your detector's precision or recall?

There is no detector yet. Current numbers describe processing and corpus contents.
C2 will add interpretable checks, and later evaluation can compare model decisions
against held-out truth. Giving a detection score now would claim functionality
that the code does not contain.

## 19. What you would change next and how to prove you understand it

Knowing where the code is deliberately limited is part of understanding why it
was written this way. The following are design discussions, not implemented work.

### If asked to scale beyond the local project

Start from actual bottlenecks rather than naming cloud products. The generator
creates all source rows in a Python list; the full runner reads snapshot bytes
into driver memory; preflight scans input in Python; output verification hashes
all relevant files. These are simple for the current workload but need revisiting
for large inputs. Spark transformations alone do not remove those driver/local-I/O
limits.

Paths and locks assume one shared local filesystem. More workers or object storage
would require a deliberate input/publication and coordination design, not only
changing `local[2]` to a cluster address. Artifact retention, catalog/location
management, schema evolution and incremental processing would also need policy.

Public service deployment would require authentication/authorization, appropriate
database credentials, secret handling, network controls and operational monitoring.
Airflow would need a supported persistent deployment, input-arrival mapping and
multi-host evidence access. None is established by the existing local tests.

Before choosing optimizations, measure the real workload and bottlenecks. Avoid
claiming an optimization speedup without a repeatable comparison. The current
project demonstrates correctness/recovery patterns, not a throughput benchmark.

### What C2 should answer before C3 introduces a model

Given a completed execution's features and earlier reference history, when should
we flag a quality or volume change? What is the false-positive behavior? How should
an empty batch or unknown metric be handled? What happens as normal behavior drifts?
Transparent rules provide a baseline that a model would have to justify improving
upon. C1 supplies controlled evaluation observations; it does not choose those rules.

### A practical ownership exercise

Use the runnable commands in [README](../README.md).
For each exercise, make a prediction, inspect the result, and explain the relevant
function without reading its docstring aloud.

1. **Generate a healthy and a missing-customer batch.** Predict counts before
   processing. Trace `GenerationConfig.validate → generate_transactions → write_batch`.
2. **Find one quarantined record.** Explain the original field, parsed/normalized
   decision and reason code. Follow the batch manifest to the correct table.
3. **Explain our six-row example.** Name the accepted rows, duplicate losers,
   overlapping defect populations and Gold totals. Explain why F beats earlier E.
4. **Repeat an unchanged batch.** Identify the new invocation UUID and the original
   published UUID. Explain why the output paths remain the same.
5. **Submit the same event twice.** Predict created then unchanged, and explain
   which database key and branch produce those outcomes.
6. **Trace a controlled failed attempt in the tests.** State exactly what evidence
   should exist before retry and what must not yet be called published.
7. **Explain the Airflow graph without looking at it.** Include why publishing
   uses all_done and why final verification depends directly on processing.
8. **Inspect a C1 empty-batch observation.** Explain how incident=true, completed
   status, zero input and null rates can all be correct together.
9. **Explain one future change.** Choose a quality rule, identify every affected
   module/test/version boundary, and describe a failure case your change must handle.

### The code-reading order to use when you get stuck

For transaction processing, read `run_pipeline` and then follow only its new-attempt
branch: `execute_attempt → ingest_csv → process_bronze → classify_transactions →
split_classified → aggregate_daily`. Return to the reuse/failure branches after
you can explain the successful path.

For monitoring, follow `adapt_report → validate_event → EventStore.submit`.
Then put `parse_event` before the store to understand HTTP. Put `worker.process`,
`publish` and `verify` around these existing operations to understand orchestration.
Finally read `history`/`compare` and C1 `specifications`/`build` as consumers of
the evidence already produced.

A useful standard for readiness is this: you can point to a line of code, explain
what failure or requirement caused it to exist, predict an edge case, identify
the test that checks the claim, and state one limitation. That is deeper ownership
than memorizing a project description, and it is what this guide is designed to build.
