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

[`.env.example`](../.env.example) contains a blank `OPENAI_API_KEY` entry as a
template. The application does not automatically load `.env` files. Set the
variable in the process environment or your deployment's secret manager. For
PowerShell, set it only for the current session:

```powershell
$env:OPENAI_API_KEY = "<your-key>"
streamlit run src/ui/app.py
```

Do not paste a real key into source control or an example file. The
`.env` file is gitignored. Leave the key unset to run without AI features.
