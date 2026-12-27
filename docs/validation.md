# Reproduction and change control

## Where the reference came from

[Original transformation at 1ccc548](https://github.com/ricscar2570/HealthSolver/blob/1ccc548c89696467f9bc1a89a298b87f4286cc3c/.github/workflows/hs038-cms-synpuf-v2.yml) ran in isolation on the same small generated input as this project. The [frozen fixture](../tests/legacy.json) contains aggregate output only. To reconstruct it, generate the demo under src in a clean working directory, create out, and run just the second Python block of that pinned workflow there. Keep unique_beneficiaries_2008, event_count_distribution and association_cube. Project event_tables to a rows mapping from table name to row count.

The regression test compares every original cell ignoring ordering and the newly added events field. It compares all three distributions, input volumes and baseline membership. A separate [SQLite test](../tests/test_sql_oracle.py) computes expected results by aggregating before a left join across ten seeded event streams and two windows. It checks the prescription event groups for SP_DIABETES. Negative tests cover malformed feeds, partial downloads and failed publication.

The schema is intentionally separate. The application, UI, model code, diagnosis rankings, additional data providers and deployments remain in HealthSolver. No original application calls the new package. Switching an existing consumer to this JSON would require an adapter.

## Two different workloads

[Historical CMS job](https://github.com/ricscar2570/HealthSolver/actions/runs/37762754077/job/113262924791) recorded 66,773 inpatient rows, 790,790 outpatient rows and 5,552,421 drug events. Its 2010 beneficiary summary returned HTTP 404. The three event files were processed. These are counts of synthetic rows.

[benchmark.py](../benchmark.py) generates narrow, three-column event records at the same row volumes. Its three annual summary files each contain the same 116,352 generated keys. Timing starts after fixture creation and ends after JSON publication. It includes input hashing and aggregation. The fixture has regular dates and little skew. This is a local capacity check, not a production throughput guarantee. The two saved runs use different Python versions on the same host. Compare logical counts across environments. Compare byte hashes only for byte-identical input archives.

## Acceptance checklist

1. Run the full test suite without credentials.
2. Repeat a demo and compare report bytes.
3. Confirm each table balances and all 66 populated cells reconcile in the large benchmark.
4. Review the separate CMS workflow and any missing sources. Keep benchmark and CMS evidence separate.
5. For a changed reference, inspect the source diff and explain the semantic change before updating the fixture.
