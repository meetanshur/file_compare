# Configuration

## Comparison rules

`config/comparison.example.yaml` is the YAML example for
`ComparisonConfig`. JSON is also supported by `load_comparison_config()`.
These files are loaded by the Python configuration API; the current Streamlit
UI collects its comparison settings from the form rather than loading this
file directly.

The example shows the comparison levels, key fields, ignored fields, numeric
tolerance, and strictness. `max_memory_mb` defaults to 1,536 MiB per job,
`duckdb_threads` defaults to 4, and `max_total_differences` defaults to
1,000,000. A value of `0` for `max_total_differences` means no persisted
finding cap. The job runner configures DuckDB with 60% of the job memory
budget. The UI displays findings in pages of 50; this page size is not a
configurable `max_differences` result cap.

`work_directory` optionally selects the directory for raw-comparison staging,
each job's DuckDB database, and DuckDB spill files. If unset, the default is
`~/.file_compare/jobs`. The UI exposes the same setting under **Advanced
settings**. The `FILE_COMPARE_WORK_DIR` environment variable overrides both
the config-file value and the UI value. Before starting ingestion, the runner
requires free space equal to at least 3x the combined input sizes on the
selected directory's drive; otherwise it rejects the job and reports the
available and required bytes. Set the work directory to a writable location
on another drive when necessary. This is a conservative preflight estimate,
not a hard upper bound on disk use.

`result_retention_hours` controls automatic deletion of completed result
databases and leftover job temp folders. It defaults to 24 hours; `0` keeps
results forever. `FILE_COMPARE_RESULT_RETENTION_HOURS` overrides the config
value and must be a non-negative integer. Expired results are removed at app
startup and before each new job, based on the newest artifact modification
time. Running jobs and results currently displayed in any UI session are
protected. The UI's confirmed **Clear old results** action removes all other
finished results immediately and reports the space freed.

Raw staging and spill data are removed after every terminal outcome. Failed
and cancelled job databases are removed; successful databases remain available
for UI paging and export until retention cleanup or explicit user cleanup.

The available rule presets are:

- **strict** (default): preserve parsed values, compare text case-sensitively,
  preserve whitespace, and use zero numeric tolerance unless configured.
- **lenient**: defaults to trimmed whitespace, case-insensitive text,
  null-equals-empty, ignored XML sibling order, equal supported dates, and a
  numeric tolerance of `0.01`. Explicit settings override preset defaults.

Raw-byte comparison remains exact under both presets. See
[ARCHITECTURE.md](ARCHITECTURE.md) for how individual rules are applied.

## Agent settings and API key

`config/agent.example.yaml` documents the separately validated
`AgentConfig`; the configuration API also accepts JSON. API keys are never
accepted inline in config files. The default key environment variable is
`OPENAI_API_KEY`.

The Streamlit UI uses the built-in agent defaults and checks
`OPENAI_API_KEY`. The key is optional:

- Without it, deterministic comparison results still run; the AI explanation
  is unavailable.
- With it, the optional OpenAI explanation is labelled **AI-generated**.
  Deterministic results are produced locally and are not selected or changed
  by the model.

## Environment variables and `.env.example`

[`.env.example`](../.env.example) contains `OPENAI_API_KEY`,
`FILE_COMPARE_WORK_DIR`, and `FILE_COMPARE_RESULT_RETENTION_HOURS` templates.
The application does not automatically load `.env` files. Set variables in
the process environment or your deployment's secret manager. For PowerShell,
set them only for the current session:

```powershell
$env:OPENAI_API_KEY = "<your-key>"
$env:FILE_COMPARE_WORK_DIR = "E:\file-compare-jobs"
$env:FILE_COMPARE_RESULT_RETENTION_HOURS = "24"
streamlit run src/ui/app.py
```

Do not paste a real key into source control or an example file. The
`.env` file is gitignored. Leave the key unset to run without AI features.
Leave `FILE_COMPARE_WORK_DIR` unset to use the default directory.
Leave `FILE_COMPARE_RESULT_RETENTION_HOURS` unset to retain results for 24
hours; set it to `0` to keep them forever.
