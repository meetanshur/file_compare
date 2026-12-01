# Dynamic File Comparison

Dynamic File Comparison is a read-only comparison tool with a Streamlit UI.
It compares local files or S3 objects using deterministic comparison tools;
an optional OpenAI integration can provide a clearly labelled, AI-generated
explanation of findings.

## Supported formats

The comparison agent can parse XML, JSON, CSV, TSV, XLSX, PDF, YAML, and plain
text. A fixed-width parser is available in the parser library but is not
currently wired into the comparison agent. Binary or unrecognized files can
still be compared at the raw-byte and metadata levels. PDF parsing extracts
text and does not perform OCR.

The current UI accepts host-local paths and `s3://` URIs. It does not upload
files through the browser. The connector library has additional adapters; see
[docs/CONNECTORS.md](docs/CONNECTORS.md).

## Comparison levels

Select one or more levels in the UI:

| Level | What it compares |
| --- | --- |
| Raw bytes | Exact byte content, including encoding and line-ending changes. |
| Metadata | Available source metadata such as file size and modification time. |
| XML structure | XML elements, attributes, and structure; requires XML inputs. |
| Records | Inserted, deleted, updated, or duplicate keyed records; configure record-key fields. |
| Fields | Parsed field-level differences for keyed records. |
| Financial | Configured row-level currency and amount checks. |
| Reconciliation | Aggregate monetary totals by currency using configured fields. |

Financial and reconciliation levels require the corresponding field names.
Record and field comparisons require a record key.

## Read-only and large-file behavior

Source files are opened for reading and are never modified. Raw-diff staging,
the DuckDB job database, and DuckDB spill files use one work directory,
separate from the inputs. It defaults to `~/.file_compare/jobs` and can be set
with the comparison config's `work_directory`, the UI's advanced field, or
`FILE_COMPARE_WORK_DIR`. An explicitly configured work directory takes
precedence over the environment variable; otherwise the environment variable
sets the default. Before ingestion, the runner checks that the directory's
drive has free space for at least 3x the combined input sizes. If not, the job
is rejected before ingestion with the available and required space and a
suggestion to select a directory on another drive.
This estimate is a preflight minimum, not a guarantee of peak disk usage.

Parsers and raw comparison process bounded chunks or records rather than
loading both complete files into memory. DuckDB performs record joins under a
configured memory limit and can spill intermediate data to disk. Raw staging
and DuckDB spill files are removed after success, failure, or cancellation.
Successful job databases are retained for results paging and export for 24
hours by default, then automatically removed at app startup and before a new
job. Set `result_retention_hours` in the comparison config or
`FILE_COMPARE_RESULT_RETENTION_HOURS` in the environment to change this;
`0` keeps results forever. The UI also provides a confirmed **Clear old
results** action that keeps running jobs and results currently displayed in
any UI session.

The default per-job `max_memory_mb` budget is 1,536 MiB; the job runner assigns
60% of that budget to DuckDB. This is an application budget, not a hard
operating-system process-memory limit. The current UI loads findings 50 at a
time for display. This page size is a preview limit, not a cap on comparison
results. `max_total_differences` defaults to 1,000,000 persisted findings;
setting it to `0` removes that cap. Reaching a nonzero cap marks the result as
truncated.

XML inputs of **100 MB and 1 GiB have passed through the Streamlit UI**. The
**2 GB case is pending validation**. These are tested input sizes, not
performance or peak-memory claims; actual capacity also depends on the
configured job budget, record sizes, concurrency, and available disk space.

## Benchmarks

| Scope | Format | Size per file | Result | Elapsed | Peak process memory |
| --- | --- | ---: | --- | ---: | ---: |
| Ingestion-only local benchmark | CSV | 100 MB | Measured | 3.97 s for the pair | 334 MiB |
| Ingestion-only local benchmark | XML | 100 MB | Measured | 7.44 s for the pair | 306 MiB |
| Streamlit UI validation | XML | 100 MB | Passed | Not recorded | Not recorded |
| Streamlit UI validation | XML | 1 GiB | Passed | Not recorded | Not recorded |
| Full 2 GB XML/CSV comparison | XML and CSV | 2 GB | Pending | Pending | Pending |

The ingestion measurements are from the existing machine-specific
100 MB-per-file benchmark documented in
[TEST_DATA_GENERATOR.md](docs/TEST_DATA_GENERATOR.md); they are not end-to-end
comparison timings. UI validation rows have no recorded timing or memory
measurement. The 2 GB row stays pending until measured results are supplied.

## Run locally

On Windows, follow [the setup guide](docs/WINDOWS_SETUP.md) for Python,
virtual-environment, installation, UI, and test commands. Configuration
examples and presets are in the [configuration guide](docs/CONFIGURATION.md).

```powershell
streamlit run src/ui/app.py
```

For Docker setup and the required input/job volume mounts, see
[docs/DOCKER.md](docs/DOCKER.md). Security handling is described in
[docs/SECURITY.md](docs/SECURITY.md).

For 2 GB UI and headless benchmark commands, see
[TEST_DATA_GENERATOR.md](docs/TEST_DATA_GENERATOR.md).

## Development docs

- [Architecture and resource limits](docs/ARCHITECTURE.md)
- [Format detection and parsers](docs/FORMAT_DETECTION.md)
- [Source connectors](docs/CONNECTORS.md)
- [Synthetic large-file test data](docs/TEST_DATA_GENERATOR.md)
