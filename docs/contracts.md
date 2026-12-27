# Data contract and recovery guide

## Row grain

Only synthetic records are supported. Each input ZIP contains one UTF-8 CSV with a header. Extra columns are ignored, including clinical details. Every column name must be unique. Records must match header width. Blank identifiers, duplicate annual members and invalid codes stop publication. Each file must have at least one row.

| Snapshot name | Grain | Fields consumed |
| --- | --- | --- |
| beneficiary_2008.zip | One baseline member | DESYNPUF_ID and all eleven SP flags in [inputs.py](../pipeline/inputs.py) |
| beneficiary_2009.zip, beneficiary_2010.zip | One member per annual file | DESYNPUF_ID for coverage only |
| inpatient.zip, outpatient.zip | One claim row | DESYNPUF_ID, CLM_FROM_DT |
| pde.zip | One prescription event row | DESYNPUF_ID, SRVC_DT |

The baseline and the three event files are mandatory. Later summaries are optional because neither membership nor features are computed from them. Use `--strict` on both acquisition and transformation to require all six. These rules replace the previous minimum-file-count check, which could accept a missing event feed. Carrier claims are outside the contract.

## Semantics

Dates are calendar dates in YYYYMMDD format. The default counts 2008–2010 to reproduce historical aggregate semantics. Use `--followup` to count only events starting in 2009–2010, relative to the 2008 baseline. An event spanning two years belongs to its start year. Neither mode corrects for loss of observation. Never interpret these outputs as clinical estimates.

Flag 1 means condition and 2 means no condition. For each of 11 flags, each nonempty group and each event type, the report gives membership, event count, proportion with any event and mean number of events. All baseline members contribute, including those with zero events. The same member contributes to multiple flags. Never sum counts across flags. Distribution quantiles use the sorted value at round(p × (n − 1)), with ties to even.

Every event row is counted once. Multiple claims on the same day are valid. Reprocessing a snapshot replaces the report without accumulating events. The program does not infer a deduplication key within a feed. It is a full batch rebuild.

## Accounting and failure policy

For each table, input rows equal included rows plus excluded rows. Apply the time boundary first, then test cohort membership. A 2008 event for an unknown member in follow-up mode counts only against the time boundary. Source SHA-256 values cover the compressed bytes. Changes in ZIP packaging alone can change the report digest.

Snapshots are acquired in a temporary directory, with three attempts for transient HTTP errors, then renamed. Optional HTTP 404 responses are reported explicitly. A non-ZIP response or any other permanent error aborts acquisition. Use a fresh directory per run. Do not mix samples. Treat the URL manifest as trusted configuration. Only the aggregate JSON is uploaded by CI.

If a run fails, keep the prior report, inspect the failing source and retry into a new snapshot. Never treat a pre-existing report as evidence of success. Validate exit status and compare input digests before promotion. Source changes require reviewing the new counts against the [historical run](https://github.com/ricscar2570/HealthSolver/actions/runs/37762754077). The CMS workflow checks the reference totals before uploading. Local runs enforce the schema without hard-coding the size of the sample.

## Design limits

The process streams events and stores membership, group indexes and counters in memory. Memory grows with cohort size and flag count. Exact distribution quantiles require sorting one vector per event type. This design targets a single worker. Run one writer per output destination. Atomic replacement protects readers from incomplete files, but concurrent successful writers would still compete. For much larger cohorts partition by member, aggregate member counts first, then recompute global quantiles over those counts.

## Date audit

By default a date error fails the job. The CMS check opts into `--audit-dates`. It partitions malformed dates, dates before 2008 and dates after 2010 into separate counters before the window and membership checks. Excluded rows never contribute to a group. The raw input total remains comparable to the source even when the number of eligible events differs. This policy changes the scope of the historical aggregation for out-of-period rows. It never silently moves an event into a different year.
