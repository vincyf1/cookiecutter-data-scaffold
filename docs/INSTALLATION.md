# Installation Guide

This guide covers everything needed to go from a clean machine to a running, generated data-engineering project using `cookiecutter-data-scaffold`.

## 1. Prerequisites

| Requirement | Version | Why |
| --- | --- | --- |
| Python | 3.12+ | Required by the template and by every generated project (`requires-python = ">=3.12"`) |
| [`uv`](https://docs.astral.sh/uv/) | latest | Dependency management for both this template's dev environment and generated projects |
| `git` | any recent | Cloning the template / generated project repos |
| Docker (optional) | any recent | Only needed if you enable the **Batch** or **Streaming** Patterns and want to run their demo services (Airflow standalone, Kafka) |

Verify your Python and `uv` versions before continuing:

```bash
python3 --version   # should print 3.12.x or higher
uv --version
```

If `uv` isn't installed, follow the [official install instructions](https://docs.astral.sh/uv/getting-started/installation/) — on macOS/Linux:

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```

## 2. Installing `cookiecutter`

You don't need to clone this repository to use the template — `cookiecutter` can pull it directly from GitHub. You just need `cookiecutter` itself available somewhere.

**Recommended — isolated `uv` environment:**

```bash
uv venv
source .venv/bin/activate   # on Windows (PowerShell): .venv\Scripts\Activate.ps1
uv pip install cookiecutter
```

**Alternative — `pipx` (no environment to manage):**

```bash
pipx install cookiecutter
```

**Alternative — plain `pip`:**

```bash
pip install --user cookiecutter
```

Any of these gives you a working `cookiecutter` command for the next step.

## 3. Generating a project

### Interactive

```bash
cookiecutter gh:vincyf1/cookiecutter-data-scaffold
```

You'll be prompted for each variable in [`cookiecutter.json`](../cookiecutter.json) in turn. Press Enter to accept the default shown in brackets.

### Non-interactive

Skip all prompts and accept the defaults. Batch, Streaming, Lakehouse, and Transformation are enabled by default.

```bash
cookiecutter gh:vincyf1/cookiecutter-data-scaffold --no-input
```

Override specific values with `extra_context` key=value pairs after `--no-input`:

```bash
cookiecutter gh:vincyf1/cookiecutter-data-scaffold --no-input \
  project_name="Orders Pipeline" \
  author_name="Jane Doe" \
  include_streaming=false \
  include_dbt=false
```

### Available variables

| Variable | Default | Description |
| --- | --- | --- |
| `project_name` | `My Data Project` | Human-readable project name; also derives `project_slug` (lowercased, spaces/dashes → underscores) |
| `author_name` | `Your Name` | Used in generated metadata |
| `include_batch` | `true` | Scaffold a scheduled/triggered Airflow batch DAG |
| `include_streaming` | `true` | Scaffold a streaming consumer + sinks |
| `include_lakehouse` | `true` | Scaffold a DuckDB-native lakehouse storage layer |
| `include_dbt` | `true` | Scaffold a dbt OSS v2 Transformation project |
| `dbt_version` | `2.0.1` | Minimum `dbt-oss` version within the 2.x series |
| `sqlfluff_version` | `3.1.0` | Pinned `sqlfluff` version in the generated project |
| `airflow_version` | `3.2.0` | Pinned `apache-airflow` version (also used as the Docker image tag for the Batch demo service) |
| `include_agentic` | `false` | Scaffold the agentic self-healing loop (requires `include_batch`; opt-in because it calls a hosted model) |
| `agentic_model` | `claude-haiku-4-5` | Model used for diagnosis |
| `agentic_grader_model` | `claude-haiku-4-5` | Model used by the eval grader |

Patterns are independent and combinable — disabling one never requires or excludes another. See the README's [Patterns](../README.md#patterns) section for what each one scaffolds.

## 4. Setting up the generated project

```bash
cd my_data_project      # or whatever project_slug resolved to
uv sync
uv run pytest
```

`uv sync` installs dependencies using the version constraints selected in step 3. `uv run pytest` runs the example Python tests for the enabled Patterns. Transformation uses `dbt build` and `dbt test` for its SQL models and data tests.

Generated projects also ship a `.pre-commit-config.yaml`. If you use `pre-commit`, install the hooks once:

```bash
uvx pre-commit install
```

### Transformation

With `include_dbt=true`, `uv sync` installs `dbt-oss>=2.0.1,<3` by default. dbt OSS v2 is the Apache 2.0 distribution and includes DuckDB support. Its executable is `dbt`.

From the generated project root, enter `transformation/` to use its `dbt_project.yml` and `profiles.yml`:

```bash
cd transformation
uv run dbt --version
uv run dbt deps
uv run dbt build
uv run dbt test
```

`dbt build` runs the staging model and its data tests. The version check prints `dbt-oss 2.x` with the installed version. The generated CI runs the same dependency, build, and test commands.

| Lakehouse | Database path from the project root | Input to `stg_events` |
| --- | --- | --- |
| Enabled | `lakehouse.duckdb` | The shared `main.events` table. A dbt startup hook creates it if needed. |
| Disabled | `transformation/dev.duckdb` | The bundled `events_seed.csv` seed. |

From the generated project root, run `uvx pre-commit run sqlfluff-lint --all-files` in a Git checkout to lint tracked models. SQLFluff uses the DuckDB dialect and the Jinja templater with dbt built-ins such as `ref()` and `source()`.

#### Upgrade an existing generated project

1. In the generated project's `pyproject.toml`, replace its `dbt-duckdb` or `dbt` dependency with `dbt-oss>=2.0.1,<3`.
2. If the SQLFluff hook lists `sqlfluff-templater-dbt` and `dbt-duckdb` as `additional_dependencies`, remove that entry. Use `templater = jinja` under `[sqlfluff]` in `.sqlfluff` and `apply_dbt_builtins = True` under `[sqlfluff:templater:jinja]`. Remove the old `[sqlfluff:templater:dbt]` section.
3. Run `uv sync` from the generated project root, then run the commands above from `transformation/`.

When generating new projects, use `dbt_version` for the minimum version of `dbt-oss`. Older recipes used `dbt_duckdb_version` for the separate v1 adapter.

## 5. Optional: running the Docker demo services

If you enabled **Batch** and/or **Streaming**, the generated project includes a `docker-compose.yml` with demo infrastructure:

- **Batch** → `airflow-standalone` (image `apache/airflow:<airflow_version>`), exposing the Airflow UI on `http://localhost:8080`, with your `src/` mounted so the example DAG is picked up automatically.
- **Streaming** → `kafka` (image `confluentinc/cp-kafka:7.6.0`), a single-broker KRaft cluster exposed on `localhost:9092`.

Start them from inside the generated project:

```bash
docker compose up
```

If neither Pattern is enabled, `docker-compose.yml` still exists but declares no services.

### Agentic Pattern

The Agentic Pattern requires the Batch Pattern. Generating with
`include_agentic=true include_batch=false` is rejected at generation time —
there is no DAG to heal.

```bash
cookiecutter gh:vincyf1/cookiecutter-data-scaffold --no-input \
  project_name="Orders Pipeline" \
  agentic_model=claude-haiku-4-5
```

**No API key is needed to generate, install, or test the project.** The
generated test suite runs entirely against a fake agent runner and recorded
replays, so `uv run pytest` works offline.

An `ANTHROPIC_API_KEY` is needed only to run the agent for real:

```bash
export ANTHROPIC_API_KEY=sk-ant-...
docker compose up -d airflow-standalone
```

Then trigger `example_events_dag` from the Airflow UI with the config
`{"failure_mode": "schema_drift"}`. The `load` task fails, `heal_on_failure`
runs, and the results land in the generated project:

| Path | Contents |
| --- | --- |
| `artifacts/<trace_id>.patch` | Unified diff, ready for `git apply` |
| `artifacts/<trace_id>.json` | Proposed PR title, body, confidence, and edits |
| `artifacts/traces/<trace_id>.json` | The full agent run as a JSON array (when Lakehouse is off) |
| `agent_traces` table | The same JSON array, in DuckDB (when Lakehouse is on) |

**Troubleshooting**

| Symptom | Cause |
| --- | --- |
| `heal_on_failure` is skipped | `load` succeeded. The heal task uses `trigger_rule=ALL_FAILED`. |
| Healing task fails with an auth error | `ANTHROPIC_API_KEY` is not visible to the Airflow worker. Export it before `docker compose up`. |
| Trace missing but the patch exists | Trace writes are non-blocking by design; check the task log for a `failed to persist agent trace` warning. |
| `uv run pytest` tries to call the API | Marker filtering was bypassed. The `live` and `graded` tiers are deselected by `addopts` in `pyproject.toml`. |

## 6. Developing the template itself

If you're contributing to `cookiecutter-data-scaffold` rather than generating a project from it, clone the repo directly:

```bash
git clone git@github.com:vincyf1/cookiecutter-data-scaffold.git
cd cookiecutter-data-scaffold
uv sync
uv run pytest
```

The test suite includes `slow` tests that perform a real `uv sync` and execute a generated project's dependencies. For a fast local loop, deselect them:

```bash
uv run pytest -m "not slow"
```

Also run lint checks before opening a PR:

```bash
uv run ruff check .
```

## 7. Troubleshooting

- **`cookiecutter: command not found`** — the environment where you installed it (step 2) isn't active. Re-run `source .venv/bin/activate`, or reinstall with `pipx`/`pip --user` and ensure that install location is on your `PATH`.
- **Python version errors during `uv sync`** — check `python3 --version`; both this template and generated projects require 3.12+. `uv` can install a matching interpreter for you with `uv python install 3.12`.
- **Port already in use (`8080` or `9092`)** — another process (often a previous `docker compose up`) is still bound to that port. Run `docker compose down` in the generated project, or stop the conflicting process, before retrying.
- **Stale or broken `.venv`** — delete it and resync: `rm -rf .venv && uv sync`.
- **Pattern's files missing or unexpected extras present** — double-check the flags you baked with (`include_batch`, `include_streaming`, `include_lakehouse`, `include_dbt`, `include_agentic`); each Pattern only scaffolds files declared for it in [`hooks/post_gen_project.py`](../hooks/post_gen_project.py).
