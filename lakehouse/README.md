# Synthetic claims lakehouse

**One batch, two independent computations.** The original Python engine produces a control report. Spark groups the underlying records independently and compares every cell and every exclusion counter before replacing the current Iceberg table. Only aggregates enter Iceberg. This is a batch verification design with a single writer.

[Workflow](../.github/workflows/lakehouse.yml) · [Spark job](job.py) · [Airflow DAG](dags/hs_claims.py) · [Terraform](infra/main.tf) · [Source contracts](../docs/contracts.md)

```mermaid
flowchart TD
    A[Synthetic CMS ZIPs] --> B[Python control totals]
    A --> C[Project required columns]
    B --> D[Manifest and digests]
    C --> D
    D --> E[S3 landing batch]
    E --> F[Airflow preflight]
    F --> G[Glue Spark job]
    G --> H{Do counts and groups match?}
    H -->|No| I[Fail before commit]
    H -->|Yes| J[Iceberg on S3]
    J --> K[Verify snapshot and log receipt]
```

## Validation scope

| Boundary | Executed check |
| --- | --- |
| Python | Existing tests, staging replay, manifest integrity, recovery from partial uploads using simulated S3 |
| Spark 3.5.4 and Iceberg 1.7.1 | JVM with local Hadoop catalog, Parquet, snapshot history, replay, rejected mismatch, full CMS input on push |
| Airflow 2.11.0 | DAG parsing, real task execution with mocked S3 and Glue, failed state handling |
| Terraform 1.10.5 | Formatting, provider validation and mock plan tests for storage, concurrency, naming and worker limits |
| AWS account | Deployment requires a separate authorized environment. The test workflows have no AWS credentials. |

### Reproduce locally

Start at the repository root with Python 3.12 and Java 17. Use an isolated environment for Spark. Download the matching runtime from Maven Central and check its digest before starting Java.

```bash
python -m pip install pyspark==3.5.4
export ICEBERG_JAR="$PWD/build/iceberg.jar"
mkdir -p build
curl -fsSL --retry 3 https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.7.1/iceberg-spark-runtime-3.5_2.12-1.7.1.jar -o "$ICEBERG_JAR"
echo "cdf7357865d8d91764e0f147a2d76bc3e1e2b8792ddc0d3be329b3d34aaf218c  $ICEBERG_JAR" | sha256sum -c
python -m unittest discover -s tests -v
python -m unittest discover -s lakehouse/tests -v
python -m lakehouse.check
```

To run the larger check, acquire a fresh copy. The ZIPs and temporary CSV staging files stay local. The check creates a disposable warehouse and prints aggregate receipts.

```bash
python -m pipeline.acquire build/cms
python -m pipeline build/cms build/ref.json --audit-dates
python verify.py build/ref.json
python -m lakehouse.check build/cms
```

The [reference receipt](../evidence/cms.json) covers 6,409,984 source rows. The quality policy excludes 536 dates before 2008 and 11,321 invalid or missing dates. The remaining 6,398,127 events feed 66 grouped cells for 116,352 baseline members. The 2010 optional summary was unavailable. The test stops if the pinned CMS receipt changes. Synthetic demo runs remain available offline after dependency installation.

### Grain and publication

Staging validates four projected feeds and identifies a batch by the SHA-256 of its canonical manifest. The same source bytes and window reproduce the same prefix. The manifest contains the version, source archive digests, hashes of the CSV projections and expected aggregates. Row identifiers appear only in the synthetic inputs. Use only the bundled generator or the specified public synthetic sample. The code cannot detect whether arbitrary user-provided data are synthetic.

Spark counts events per member and type before joining flags. This avoids multiplying events by the eleven flags in the initial shuffle. Zero-event members remain in the denominator. The driver receives only grouped counts, cell results and a small audit summary. Digest verification reads each file once before Spark reads it. This deliberate extra I/O and the serial Python control pass trade throughput for a second implementation to check results.

Tables are named `claims_2008` or `claims_2009` by start year. Each row has a batch ID plus feature, group, target, membership, event count, mean and prevalence. Each successful replay creates a new snapshot with the same logical rows. The small aggregate tables are unpartitioned. Catching up an older batch would replace that window's current snapshot, so choose the batch explicitly. Keep one writer. Never mix demo and CMS batches in the same live database.

### Orchestration tests

Run in a separate Python 3.12 virtual environment with a disposable Airflow home. The DAG runs only on explicit triggers and uses a rescheduling sensor. The harness executes the three tasks and mocks only the service calls.

```bash
export AIRFLOW_HOME=$(mktemp -d)
export AIRFLOW__CORE__LOAD_EXAMPLES=False AWS_EC2_METADATA_DISABLED=true
python -m pip install apache-airflow==2.11.0 boto3 --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.11.0/constraints-3.12.txt
airflow db migrate
python -m lakehouse.airflow_check
```

### Infrastructure checks

```bash
terraform -chdir=lakehouse/infra fmt -check
terraform -chdir=lakehouse/infra init -backend=false -lockfile=readonly
terraform -chdir=lakehouse/infra validate
terraform -chdir=lakehouse/infra test
```

## AWS deployment and operations

The Terraform module targets a standard AWS commercial region. It creates a private, versioned S3 bucket, script object, IAM execution role, Glue database and Glue 5.0 job. It uses [Glue's bundled Iceberg runtime](https://docs.aws.amazon.com/glue/latest/dg/aws-glue-programming-etl-format-iceberg.html). Airflow is an external scheduler. No MWAA environment, network, automatic deployment or credentials are provisioned.

1. Choose a dedicated sandbox and region. Configure protected Terraform state, review the plan with the account owner and verify Lake Formation permissions if active. Real resources incur charges. The default job has two G.1X workers, a 30-minute timeout, one concurrent run and zero automatic retries. These are execution limits, not a spending cap.
2. After an approved deployment, export HS_BUCKET, HS_JOB and AWS_REGION from the Terraform outputs bucket, job and region. Give the uploader PutObject and GetObject on landing only. Use a separate Airflow role with GetObject for the manifests and StartJobRun and GetJobRun on the job. Keep write access to the landing prefix restricted to the trusted publisher.
3. Stage and upload a verified synthetic batch with boto3 1.37.3 or compatible. Conditional writes reject replacement. Each pre-existing object must have the expected checksum. Only the last upload publishes the manifest.
4. Install the DAG file in the existing Airflow DAG directory and expose the same environment variables to workers. Trigger with the returned batch key. Confirm the snapshot receipt in the job logs.

```bash
BATCH_DIR=$(python -m lakehouse.stage build/cms build/landing)
BATCH=$(python -m lakehouse.upload "$HS_BUCKET" "$BATCH_DIR")
airflow dags trigger healthsolver_claims --conf "{\"batch\":\"$BATCH\"}"
```

### Failure handling

- Missing or changed source files fail before publication. Compare the manifest against its original receipt and investigate any upstream change. Never replace the reference to silence a failing check.
- Before a retry after an ambiguous submission, inspect the Glue run ID and current Iceberg history. A sensor timeout does not stop a running Glue job. Manually clearing the submission task can start a second run.
- A mismatch before commit leaves the old snapshot intact. A read-back failure is **after commit**. Pause consumers, inspect the table history and select a known good snapshot before an authorized rollback. The job does not automatically undo a committed write.
- CloudWatch receives Glue metrics and job logs. Review failed runs, source exclusions, batch ID and snapshot ID together. Plan snapshot expiration, noncurrent S3 version retention and cost alarms for any long-lived environment. Bucket deletion is deliberately blocked while nonempty.

### Boundaries

The original CLI, CMS source list, evidence files, tests and application remain independent. This extension reuses the Python reference in staging. Glue runs only the standalone job script. It does not expose a clinical interface. Local Iceberg tests exercise the storage format, while the actual Glue catalog, IAM, region quotas and cloud billing remain deployment checks.

## Recorded integration evidence

The [complete GitHub Actions run](https://github.com/ricscar2570/ml-pipeline-platform/actions/runs/52079435788) verified Spark against the CMS reference, executed the Airflow harness and passed three Terraform mock plans. The [aggregate receipt](cms-run.json) records the source commit and ephemeral Iceberg snapshot ID as a string to preserve integer precision. The warehouse was temporary. A replay generates a different snapshot ID by design.
