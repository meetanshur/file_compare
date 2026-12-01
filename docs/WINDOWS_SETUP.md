# Windows setup

## Requirements

- Windows 10 or later.
- Python 3.11 or newer, available as `py` or `python`.
- Git, if cloning the repository.

## Create an environment and install

From PowerShell, in the repository root:

```powershell
Set-Location D:\file_compare
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -e ".[dev]"
```

If the Python launcher is unavailable, create the environment with
`python -m venv .venv` instead. If PowerShell blocks environment activation,
use the Python executable directly: `.venv\Scripts\python.exe`.

The editable development install includes the application dependencies,
pytest, pytest-cov, and Ruff. No API key is required for deterministic
comparisons.

## Choose a work directory

Raw-comparison staging, DuckDB job databases, and DuckDB spill files use
`%USERPROFILE%\.file_compare\jobs` by default. To place them on a drive with
more free space, set `FILE_COMPARE_WORK_DIR` before starting the UI:

```powershell
$env:FILE_COMPARE_WORK_DIR = "E:\file-compare-jobs"
streamlit run src/ui/app.py
```

The UI also has an optional **Advanced settings** work-directory field. The
environment variable takes precedence over that field and over the
`work_directory` value in a comparison config file. Before ingestion, the
application checks for at least 3x the combined source sizes free on the
selected drive and rejects the job if there is not enough space. Raw staging
and spill files are cleaned up after every outcome; successful result
databases stay available for paging and export.

## Start the Streamlit UI

```powershell
streamlit run src/ui/app.py
```

Open the local URL printed by Streamlit. Enter paths visible to the machine
running Streamlit, or an S3 URI. The UI does not upload browser-local files.

## Run checks

```powershell
python -m pytest -q
ruff check .
```

To report source coverage:

```powershell
python -m pytest --cov=src --cov-report=term-missing -q
```

Coverage support is declared in the `dev` extra. Install that extra with the
command above; do not install dependencies separately just to run coverage.

For optional synthetic large-file fixtures and their ignored output location,
see [TEST_DATA_GENERATOR.md](TEST_DATA_GENERATOR.md).
