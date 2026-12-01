# Docker

The Docker image runs the Streamlit UI as a non-root user. The UI reads local
input paths from `/data/input`; DuckDB job databases are stored under
`/home/app/.file_compare/jobs`.

Build from the repository root when Docker is available:

```powershell
docker build -t dynamic-file-comparison .
```

Create host directories, then run with a read-only input mount and a separate
writable job mount:

```powershell
New-Item -ItemType Directory -Force D:\compare-input, D:\compare-jobs | Out-Null
docker run --rm -p 8501:8501 `
  --mount "type=bind,source=D:\compare-input,target=/data/input,readonly" `
  --mount "type=bind,source=D:\compare-jobs,target=/home/app/.file_compare/jobs" `
  dynamic-file-comparison
```

Open `http://localhost:8501` and enter container paths such as
`/data/input/file_a.xml` and `/data/input/file_b.xml`. The host input directory
is mounted read-only; the job directory must be writable by the container
user (UID 10001). Docker Desktop host-file permissions can vary by setup.

For optional explanations, supply the key without embedding it in the image:

```powershell
docker run --rm -p 8501:8501 `
  --env OPENAI_API_KEY `
  --mount "type=bind,source=D:\compare-input,target=/data/input,readonly" `
  --mount "type=bind,source=D:\compare-jobs,target=/home/app/.file_compare/jobs" `
  dynamic-file-comparison
```

The `--env OPENAI_API_KEY` form forwards a variable already set in the
PowerShell session. Without it, deterministic comparisons remain available.
Treat the job directory as sensitive because it contains comparison results.
