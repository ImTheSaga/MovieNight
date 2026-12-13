# Evidence log

Save the raw command output used in the report here. Do not edit the outputs by
hand; re-run the command if something changes. Choose new filenames when
rerunning commands so existing evidence is not overwritten.

The 6 December clean-database run is in
[cold-start-20261206.txt](cold-start-20261206.txt); it includes Silver,
S1–S6 and all-user recommendation output. Its database counts and list-size
distribution are in [cold-start-counts-20261206.txt](cold-start-counts-20261206.txt).
The isolated before/after index study is in [index-study.txt](index-study.txt)
and [index-study-raw.json](index-study-raw.json). Scenario outputs and
[performance.txt](performance.txt) are older measurements.

The clean run used `MONGO_DB=movienight_coldstart_20261206_1809`. Commands
below use the database selected by the environment and `.env`; set the
intended database explicitly before reproducing results.

Student 1 owns M1/M3/M6/M8, S1/S4/S5, the database design and query-plan study,
and leads the dashboard integration. Student 2 owns M2/M4/M5/M7, S2/S3/S6,
Silver preparation and ALS. Gold integration, evidence, report and presentation
work are shared.

## 1. MongoDB scenario outputs

```bash
mkdir -p docs/evidence
uv run --env-file .env python mongo/run.py m1 --title matrix --facets \
  > docs/evidence/m1-search.txt
uv run --env-file .env python mongo/run.py m2 --limit 20 \
  > docs/evidence/m2-most-popular.txt
uv run --env-file .env python mongo/run.py m3 --min-ratings 1000 \
  > docs/evidence/m3-top-rated.txt
uv run --env-file .env python mongo/run.py m4 1 \
  > docs/evidence/m4-movie-stats.txt
uv run --env-file .env python mongo/run.py m5 \
  > docs/evidence/m5-genre-averages.txt
uv run --env-file .env python mongo/run.py m6 1 --sort rating \
  > docs/evidence/m6-user-ratings.txt
uv run --env-file .env python mongo/run.py m7 1 \
  > docs/evidence/m7-recommendations.txt
```

Capture M8's populated list separately while the demo item exists, then remove
it so the database is clean:

```bash
uv run --env-file .env python mongo/run.py m8 add 1 260 --priority 5 --note demo
uv run --env-file .env python mongo/run.py m8 list 1 > docs/evidence/m8-watchlist.txt
uv run --env-file .env python mongo/run.py m8 remove 1 260
```

For the write scenario, capture an add, update and remove in one transcript:

```bash
{ uv run --env-file .env python mongo/run.py m8 add 1 260 --priority 5 --note demo
  uv run --env-file .env python mongo/run.py m8 update 1 260 --status watched
  uv run --env-file .env python mongo/run.py m8 list 1
  uv run --env-file .env python mongo/run.py m8 remove 1 260; } \
  > docs/evidence/m8-write-scenario.txt
```

## 2. Validator rejection

Insert a document that breaks a required field or a range, and keep the exact
error message:

```bash
uv run --env-file .env python - > docs/evidence/validator-reject.txt <<'PY'
from movienight.db import get_db
try:
    get_db().users.insert_one({"_id": 999_999_999})
except Exception as exc:
    print(type(exc).__name__)
    print(exc)
PY
```

## 3. Indexing study

Pause writes to the source database while copying it, and ensure the MongoDB
server has space for copies of `movies` and `ratings` and their indexes. The
study creates a uniquely named database and retains it for inspection; it does
not modify or drop indexes from the source database. The source must have
nonempty movies, ratings and users collections.

Run once in PowerShell, choosing new filenames for each study:

```powershell
uv run --env-file .env python mongo\run.py explain --study --study-raw-output docs\evidence\index-study-raw.json > docs\evidence\index-study.txt
```

The script copies all movies and ratings, checks copied counts, runs unhinted
M1, M3 and M6 queries with only `_id` indexes present, creates `genres_year`,
`avg_count` and `user_movie_unique`, then reruns the identical queries without
hints. The summary and raw plans are from the same run. Compare
`keysExamined`, `docsExamined`, `executionTimeMs` and winning plans, noting
that elapsed times vary and that the planner may choose any available index.
The isolated database name is printed in the output; after reviewing the study,
remove that specific database manually if it is no longer needed.
The raw-output path must not already exist. Choose a new path when rerunning
so previous raw evidence is preserved.

The earlier `explain.txt` and `explain-raw.txt` are forced-scan comparisons,
not before/after evidence. The original `explain` and `explain --raw` commands
remain available for those comparisons.

## 4. Silver cleaning counts

```cmd
uv run --env-file .env python spark/run.py silver > docs/evidence/silver.txt 2>&1
```

Each dataset prints `source=..., silver=..., quarantined=...` and rejection
counts by reason. Counts by reason may overlap. Tags with the same user, movie
and case-insensitive trimmed tag are deduplicated; extra rows are quarantined
as `duplicate_user_movie_tag`.

## 5. Spark analytics and performance study (Student 2)

```cmd
uv run --env-file .env python spark/run.py all > docs/evidence/spark-run.txt 2>&1
```

S1 and S2 run in Spark SQL; S3-S6 use the DataFrame API. The `all` log contains
the printed result tables and ALS evaluation used to answer all six questions.
For the before/after comparison, run the reproducible S2 join study:

```cmd
uv run --env-file .env python spark/run.py performance > docs/evidence/performance.txt 2>&1
```

It records the baseline and broadcast-join physical plans, result rows, and
wall-clock times. Explain whether the broadcast reduced shuffle work and
whether it improved elapsed time on the machine used.

## 6. ALS evaluation (Student 2)

```cmd
uv run --env-file .env python spark/run.py s6 > docs/evidence/als-eval.txt 2>&1
uv run --env-file .env python spark/run.py s6 --load-model --recommend-all-users > docs/evidence/als-recommendations.txt 2>&1
```

Capture the ALS RMSE, the global-average baseline RMSE, the cold-start
explanation, and one user's top-10 list. `coldStartStrategy="drop"` excludes
validation rows with unseen user/movie factors from RMSE; at serving time a user
without a trained factor has no personalized list. The dashboard reports when
the selected user has no stored list; this project has no popularity fallback.

Check stored coverage and list sizes after all-user generation:

```cmd
uv run --env-file .env python -c "from movienight.db import get_db; db=get_db(); missing=list(db.users.aggregate([{'$lookup':{'from':'recommendations','localField':'_id','foreignField':'_id','as':'rec'}},{'$match':{'rec.0':{'$exists': False}}},{'$count':'count'}])); underfilled=db.recommendations.count_documents({'$expr':{'$lt':[{'$size':'$items'},10]}}); print(f'known users: {db.users.estimated_document_count():,}'); print(f'recommendation documents: {db.recommendations.estimated_document_count():,}'); print(f\"users without a document: {missing[0]['count'] if missing else 0:,}\"); print(f'lists with fewer than 10 items: {underfilled:,}')" > docs/evidence/recommendation-coverage.txt 2>&1
```

## 7. Pipeline state

```cmd
uv run --env-file .env python -c "from movienight.db import get_db; [print(f'{name}: {get_db()[name].estimated_document_count()}') for name in sorted(get_db().list_collection_names())]" > docs/evidence/collection-counts.txt 2>&1
```

## 8. Dashboard screenshot

Run the dashboard and capture the overview, the four Plotly charts and the ALS
panel. For the Streamlit dashboard:

```bash
uv run --env-file .env streamlit run dashboard/streamlit_app.py --server.address 127.0.0.1
```

Save screenshots as `docs/evidence/dashboard-*.png`.

Record the filter selection used and verify the decade chart and S4 table both
change. The Streamlit + Plotly dashboard is explicitly one of the tools listed
in the course brief.
