# Movie Night

Movie Night is an end-to-end big-data project for **CSC610**. It loads the
MovieLens 32M dataset into MongoDB, cleans it into a Parquet Silver layer with
Apache Spark, runs MongoDB and Spark analyses, and presents the results in a
local dashboard. Gold results are written back to MongoDB for the dashboard and
the ALS recommender.

## Work split and status

Student 1 owns the data architecture, MongoDB scenarios M1/M3/M6/M8, and Spark
questions S1/S4/S5. Student 2 owns MongoDB scenarios M2/M4/M5/M7 and Spark
questions S2/S3/S6. Gold storage, the dashboard, evidence and final packaging
are shared responsibilities.

| Area | Student 1 | Student 2 | Current status |
| --- | --- | --- | --- |
| MongoDB scenarios | M1, M3, M6, M8 | M2, M4, M5, M7 | Sample output for all eight scenarios, including a populated M8 list and write transcript, is captured. |
| Database design | Collections, validators, indexes, explain study, clean-rebuild counts | Review and use | The isolated before/after index study and clean-rebuild collection counts are captured. |
| Spark analyses | S1, S4, S5 | S2, S3, S6 | The clean rebuild ran S1-S6 and captured their output. S1/S2 use Spark SQL; S3-S6 use the DataFrame API. |
| Silver and connector | Review | Silver preparation and cleaning improvements, duplicate-tag handling, rejection counts, MongoDB Spark Connector setup | The clean rebuild used Connector 11.1.0 and captured Silver counts by rejection reason. |
| Gold and recommendations | MongoDB Gold collections; recommendations collection and dashboard link | Spark analytics write Gold results; train/evaluate ALS and generate recommendation lists | The previous clean run populated recommendations for all 200,948 users, but one list had six items. M7 and the dashboard now fill short or missing ALS lists with unseen, popularity-ranked movies; rerun S6 to refresh and verify persisted results. |
| Dashboard | Streamlit page, MongoDB connection, charts and genre filter | ALS panel and recommendation integration; admin job controls, query tables, job output and live checks | Live charts, genre filters and stored recommendations were checked before the fallback change. The new fallback display still needs a live check. The admin console can retain empty-chart messages after refresh; reloading the page clears them. |
| Documentation and packaging | README, top-level entry points, sections 1–4 | Sections 5–7; clean-rebuild and evidence capture | Required folders, download instructions, `requirements.txt` and a five-command rebuild path are present. Report, slides and demo remain shared work. |

The latest audit and remaining acceptance criteria are in
[docs/COMPLETION_CHECKLIST.md](docs/COMPLETION_CHECKLIST.md). Evidence capture
instructions are in [docs/evidence/README.md](docs/evidence/README.md).

## Requirements

- Python 3.14 or newer and [uv](https://docs.astral.sh/uv/)
- Docker with Docker Compose, or an accessible MongoDB server
- Java 17 or later and a working local Spark setup
- Streamlit and Plotly (installed by `uv sync`)
- Internet access to download the dataset, Python packages and the MongoDB
  Spark connector

The MovieLens CSVs and generated data are **not** in the repository. Download
them as described in [data/README.md](data/README.md), which also records the
GroupLens terms of use and citation.

The local MovieLens 32M `ratings.csv` has 32,000,204 data rows and is about
837 MiB. Processing all of it exceeds the brief's 1,000,000-record and 300 MB
Spark thresholds. Loading the full dataset into MongoDB also exceeds its
100,000-document minimum; retain the fresh database counts as rebuild evidence.

### Windows Hadoop setup

Spark on Windows needs compatible Hadoop Windows utilities, including
`bin\winutils.exe` and `bin\hadoop.dll`, for the Hadoop version bundled with
PySpark. Install them separately; they are not included in this project.
The `.env.example` template sets `MOVIENIGHT_HADOOP_HOME` to
`C:\hadoop-3.5.0`. After copying it to `.env`, change that path if your
installation is elsewhere. Java 17 or later is also required.

Spark jobs automatically set `HADOOP_HOME` and prepend its `bin` folder to
`PATH` from `MOVIENIGHT_HADOOP_HOME`, overriding an incorrect system
`HADOOP_HOME`. If the project setting is unset, Spark uses the existing
`HADOOP_HOME` instead. No extra PowerShell setup commands are needed. An
already exported `MOVIENIGHT_HADOOP_HOME` takes precedence over `.env`.

## Quick start (five commands)

After downloading and extracting MovieLens 32M to `data/ml-32m/` as described
in [data/README.md](data/README.md), run these five commands. On Windows,
install the Hadoop utilities described below first:

```bash
docker compose up -d
uv sync
cp .env.example .env
uv run --env-file .env python -m movienight.bootstrap
uv run --env-file .env python -m movienight.dashboard
```

Then open http://127.0.0.1:8765

`bootstrap` creates collections and validators, loads the CSVs, builds derived
fields and users, creates indexes, prepares Silver Parquet, runs S1-S6, then
loads the saved ALS model and writes recommendation lists for known users. For
a clean run without deleting a database volume, point `MONGO_DB` in `.env` at a
new database name. Use `--skip-spark` to run only the MongoDB steps.
The full bootstrap overwrites the local Silver datasets, quarantine data and
saved ALS model even when using a different MongoDB database.

`requirements.txt` retains the last pinned export of the core packages and lists
the new Streamlit/Plotly requirements. After the next online lock refresh, update
it with `uv export --format requirements-txt --no-hashes --no-emit-project`.
`uv sync` remains the recommended setup.

Bootstrap prepares `data\silver` automatically. To prepare only Silver, run
`uv run --env-file .env python spark\run.py silver` or use **Prepare Silver**
in the admin dashboard. Preparing Silver overwrites existing Silver and
quarantine datasets. Preparation output includes quarantined row counts by
reason; a row with multiple validation issues is counted under each reason.
Tags are deduplicated by user, movie, and case-insensitive trimmed tag. Duplicate
tag rows are quarantined and reported as `duplicate_user_movie_tag`.

## Running individual jobs

MongoDB scenarios (M1, M3, M6 and M8 are Student 1; M2, M4, M5 and M7 are
Student 2):

```bash
uv run --env-file .env python mongo/run.py m1 --title matrix --facets
uv run --env-file .env python mongo/run.py m3 --min-ratings 1000
uv run --env-file .env python mongo/run.py m6 1 --sort rating
uv run --env-file .env python mongo/run.py m8 add 1 260 --priority 5
```

`--facets` returns the result page and genre/decade counts from one `$facet`
aggregation. The same filter builder is shared with `explain.py`.

Query-plan evidence:

```bash
uv run --env-file .env python mongo/run.py explain
uv run --env-file .env python mongo/run.py explain --raw > docs/evidence/explain-raw.txt
```

Spark jobs:

```bash
uv run --env-file .env python spark/run.py silver          # build Silver Parquet
uv run --env-file .env python spark/run.py all             # S1-S6
uv run --env-file .env python spark/run.py s1 --min-ratings 500
uv run --env-file .env python spark/run.py s6 --load-model --recommend-all-users
uv run --env-file .env python spark/run.py performance      # compare S2 join plans
```

S1 and S2 use Spark SQL with temporary Silver views; S3-S6 use the DataFrame
API. The analyses include joins, window functions and the approximate
`percentile_approx` aggregate. Spark defaults to `local[*]` and a 4 GB driver
heap. Override them with
`SPARK_MASTER` and `SPARK_DRIVER_MEMORY` in `.env`. The MongoDB reader uses
8 MB partitions instead of the 64 MB default so the 32M-row ratings collection
does not exhaust the driver heap.

Spark reads and writes through the MongoDB Spark Connector 11.1.0. The project
uses the connector directly and does not use a `mongoexport` fallback.

S6 compares ALS RMSE with a global-average baseline and uses Spark's
`coldStartStrategy="drop"`: validation rows whose user or movie has no factor
in the training model are excluded from the RMSE calculation. Users without a
trained ALS factor receive popularity-ranked fallback recommendations from
the Gold catalogue. M7 and the dashboard also fill missing slots dynamically
for users with no stored list or a short ALS list. Fallback items are labeled
separately and show average rating rather than an ALS-predicted rating. Rerun
S6 to refresh persisted recommendations and verify unseen-item coverage.

Use `uv run --env-file .env` to load project settings, including the Windows
Hadoop location described above.

## Dashboard

The course dashboard is a custom **Streamlit** page with Plotly charts. Streamlit
is one of the dashboard tools explicitly named in the brief. The page reads the
Gold collections directly from MongoDB and includes four charts, a genre filter,
the S4 table, ALS evaluation metrics and a per-user recommendation list. Run it with:

```bash
uv run --env-file .env streamlit run dashboard/streamlit_app.py --server.address 127.0.0.1
```

The existing local HTTP admin console remains available with
`uv run --env-file .env python dashboard/serve_admin.py`. It includes the same
analytics plus allowlisted query and Spark-job runners.

The charts use finding-based titles, labelled numeric value axes, visible tick
labels and value scales. The genre filter narrows the decade chart and S4 table.
The Streamlit page does not read the CSV files.

The admin console also includes:

- catalogue, ratings, tags, users, watchlists and recommendation counts
- four Plotly charts (S2 genres, S3 decades, S1 most-rated movies, S5 tags)
- the S4 top-movies table and the S6 ALS evaluation panel
- a genre filter for the decade chart
- a light/dark theme toggle that remembers the selection in the browser
- an allowlisted runner for MongoDB queries, Spark jobs and Silver preparation;
  preparing Silver overwrites the existing Silver and quarantine datasets
- table-formatted query results in Job activity; Spark jobs show their output
  with startup messages, progress and warnings hidden, and report records written
  per output on success. Known Spark temporary-directory cleanup errors are hidden
  from successful jobs. Gold analyses replace collections, so counts are written
  records, not separate inserted or updated totals. Failed jobs show an error
  summary with full details

## Project layout

The brief's required top-level folders are present. They contain runnable
entry-point shims; the maintained implementation is under `src/movienight/`.

```text
README.md                  setup, commands and project status
requirements.txt           pip dependency export
data/README.md             MovieLens download, licence and citation
mongo/                     MongoDB launcher and README
spark/                     Spark launcher and README
dashboard/                 Streamlit and admin-console entry points
src/movienight/            maintained Python package
docs/evidence/              run logs, query plans and screenshots
```

## Evidence

Raw scenario outputs, validator rejection, query plans, cleaning counts, Spark
runs, performance measurements and collection counts belong in
[docs/evidence/](docs/evidence/). The 6 December clean-database run used
MongoDB Spark Connector 11.1.0; its
[log](docs/evidence/cold-start-20261206.txt) includes Silver and S1-S6 output.
[Collection counts and recommendation coverage](docs/evidence/cold-start-counts-20261206.txt)
were captured separately. The [index study](docs/evidence/index-study.txt) and
[raw plans](docs/evidence/index-study-raw.json) contain the unhinted
before/after measurements. The latest S2 performance run and M3 Drama explain
results are in
[report-measurements-20261212.txt](docs/evidence/report-measurements-20261212.txt)
(baseline 3.532 s vs. broadcast 1.480 s). The dataset row-count and checksum check is in
[docs/evidence/dataset-size.txt](docs/evidence/dataset-size.txt).

## Data, licence and citation

The dataset is MovieLens 32M from GroupLens Research. See
[data/README.md](data/README.md) for the download, licence and citation details.
