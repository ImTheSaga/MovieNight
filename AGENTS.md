# Repository Guidelines

## Project Structure & Module Organization

The maintained Python implementation is under `src/movienight/`: shared MongoDB modules at the package root, M1–M8 queries in `queries/`, Silver preparation and S1–S6 jobs in `spark/`, and dashboard code in `dashboard/`. The top-level `mongo/`, `spark/`, and `dashboard/` folders contain runnable launchers; keep them thin. `data/` holds downloaded MovieLens input and locally generated Silver/model artifacts. Put reproducible logs and screenshots in `docs/evidence/`.

## Build, Test, and Development Commands

- `uv sync` installs dependencies from `pyproject.toml` and `uv.lock`.
- `docker compose up -d` starts the local MongoDB service.
- Copy `.env.example` to `.env`, download MovieLens 32M to `data/ml-32m/`, then run `uv run --env-file .env python -m movienight.bootstrap` for the full pipeline. Add `--skip-spark` to run only the MongoDB steps.
- Run a focused job with `uv run --env-file .env python mongo/run.py m1 --title matrix` or `uv run --env-file .env python spark/run.py s1`.
- Start the dashboard with `uv run --env-file .env streamlit run dashboard/streamlit_app.py --server.address 127.0.0.1`.

## Coding Style & Naming Conventions

Use Python with four-space indentation and PEP 8 conventions. Name modules, functions, and variables in `snake_case`; use `PascalCase` for classes. Keep shared logic in `src/movienight/` and have top-level launchers delegate to it. No formatter or linter is configured, so keep changes consistent with nearby code.

## Testing Guidelines

There is no `tests/` directory, configured test framework, or coverage threshold at present. For new automated tests, use `tests/test_*.py` and document the runner command in the change description. For data-pipeline changes, exercise the relevant launcher against a configured MongoDB and the downloaded dataset; Spark jobs also require a working Java/Spark setup.

## Commit & Pull Request Guidelines

Git history is unavailable in this checkout, so no existing commit subject convention could be confirmed. Use concise imperative subjects, such as `Add Spark genre analysis`. Pull requests should explain the change and setup, list validation commands and results, link a related issue when applicable, and include screenshots for dashboard changes or evidence paths for data jobs.

## Configuration & Local Data

Use `.env.example` as the settings template and keep credentials in local `.env`; never commit secrets, downloaded MovieLens files, or generated model/data artifacts. Document new environment variables and required input files in the relevant README.
