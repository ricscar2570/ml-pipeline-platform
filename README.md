# HealthSolver Data Engineering

[![Tests and benchmark](https://github.com/ricscar2570/ml-pipeline-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/ricscar2570/ml-pipeline-platform/actions/workflows/ci.yml)
[![CMS reconciliation](https://github.com/ricscar2570/ml-pipeline-platform/actions/workflows/cms.yml/badge.svg)](https://github.com/ricscar2570/ml-pipeline-platform/actions/workflows/cms.yml)

**Can every input row be accounted for?** This standalone Python pipeline turns synthetic Medicare claims into a cohort report. It tracks source files, separates exclusions from accepted events and verifies group totals against an independent SQLite query. The original [HealthSolver application](https://github.com/ricscar2570/HealthSolver) has no dependency on this project.

**Scope** · CMS DE-SynPUF Sample 1 and generated fixtures only. No patient data, clinical recommendations or model serving.

## Spark and Iceberg implementation

[![Lakehouse checks](https://github.com/ricscar2570/ml-pipeline-platform/actions/workflows/lakehouse.yml/badge.svg)](https://github.com/ricscar2570/ml-pipeline-platform/actions/workflows/lakehouse.yml)

The [second architecture](lakehouse/README.md) reconciles Spark output against Python before committing aggregate Parquet data to Apache Iceberg. It includes a real local Spark integration test, an Airflow DAG and Terraform for Amazon S3 and AWS Glue. Cloud service calls in orchestration tests are simulated. The original CLI below still needs only the Python standard library.

## CMS run · 6,409,984 event rows accounted for

[Verified GitHub Actions run](https://github.com/ricscar2570/ml-pipeline-platform/actions/runs/52078265521/job/161028669828) · [Frozen source digests and counts](evidence/cms.json) · [Verification code](verify.py)

| Synthetic feed | Read | Before 2008 | Missing or invalid date | Included |
| --- | ---: | ---: | ---: | ---: |
| Inpatient | 66,773 | 224 | 68 | 66,481 |
| Outpatient | 790,790 | 312 | 11,253 | 779,225 |
| Drug events | 5,552,421 | 0 | 0 | 5,552,421 |
| **Total** | **6,409,984** | **536** | **11,321** | **6,398,127** |

All three event feeds were available. The optional 2010 beneficiary summary returned HTTP 404. The cohort uses 116,352 unique keys from 2008. The 66 cells compare two groups for eleven flags and three event types. Counts include events in the baseline year. Use the separate follow-up mode for subsequent years only.

## Run locally

Python 3.11–3.13, standard library only. Start in the repository root with a fresh input directory.

```sh
python -m unittest discover -s tests -v
python -m pipeline.demo build/input
python -m pipeline build/input build/demo.json --strict
python -m pipeline build/input build/followup.json --strict --followup
```

The small demo produces 89 events, 12 baseline members and 66 aggregate cells. Compare the two reports to see how excluding events from the baseline year changes event counts. Membership stays fixed.

## From input to report

```mermaid
flowchart TD
    A[Generated ZIPs] --> C[Validate CSV contracts]
    B[CMS synthetic ZIPs] --> C
    C --> D[Build 2008 cohort]
    D --> E[Stream three event tables]
    E --> F[Count by exclusion reason]
    E --> G[Aggregate by member]
    F --> H[Reconcile row counts]
    G --> H
    H --> I[Publish aggregate JSON atomically]
```

The [input contract](docs/contracts.md) defines row grain, flag codes, required files and recovery. The [validation notes](docs/validation.md) explain the frozen reference and independent SQL tests.

## Reproduce the scale test

```sh
python benchmark.py
```

The benchmark generates narrow synthetic CSVs, validates the pipeline and prints a JSON receipt. It stops on a volume mismatch or an unbalanced group. Generation time is excluded. All three local runs produced the same report SHA-256.

| Generated workload | Event rows | Cohort | Elapsed | Evidence |
| --- | ---: | ---: | ---: | --- |
| Python 3.12.16 | 6,409,984 | 116,352 | 10.995 s | [Receipt](evidence/benchmark.json) |
| Python 3.13.5 | 6,409,984 | 116,352 | 16.185 s | [Receipt](evidence/benchmark-313.json) |
| Python 3.12.16 replay | 6,409,984 | 116,352 | 16.241 s | [Receipt](evidence/replay.json) |

These runs measure the generated workload on one host. Use the workflow artifacts to compare a run on your own hardware. The [SQL check](tests/test_sql_oracle.py) runs on small randomized fixtures, separately from this benchmark.

## Reproduce the CMS check

Download only the public [CMS synthetic sample](https://www.cms.gov/data-research/statistics-trends-and-reports/medicare-claims-synthetic-public-use-files/cms-2008-2010-data-entrepreneurs-synthetic-public-use-file-de-synpuf/de10-sample-1). This check needs network access and a fresh destination. The historical URLs are in [sources.json](pipeline/sources.json).

```sh
python -m pipeline.acquire build/cms
python -m pipeline build/cms build/cms.json --audit-dates
python verify.py build/cms.json
```

The [CMS workflow](.github/workflows/cms.yml) runs manually or on changes to its manifest or workflow on main. The [offline workflow](.github/workflows/ci.yml) runs the tests and replay checks on every push and pull request. Only aggregate JSON artifacts are uploaded.

## Review path

1. Inspect [streaming aggregation](pipeline/engine.py) and [input validation](pipeline/inputs.py).
2. Compare the [historical fixture](tests/legacy.json) against the default window and inspect [failure tests](tests/test_pipeline.py).
3. Review the [original CMS workflow](https://github.com/ricscar2570/HealthSolver/blob/1ccc548c89696467f9bc1a89a298b87f4286cc3c/.github/workflows/hs038-cms-synpuf-v2.yml) for provenance. This project has its own output contract.
