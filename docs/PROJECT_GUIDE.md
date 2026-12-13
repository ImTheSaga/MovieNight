# Movie Night — Simple Project Guide

## 0. The 60-second version

Movie Night is a movie analytics and recommendation project.

It does five things:

1. Reads the MovieLens 32M data files (movies, ratings, tags).
2. Stores the data in MongoDB.
3. Uses Apache Spark to clean the data and compute six analyses.
4. Writes the analysis results back to MongoDB as "Gold" tables.
5. Shows the results in a Streamlit dashboard and an ALS recommender.

Simple picture:

```text
CSV files
   |
   |  load_data.py
   v
MongoDB  (movies, ratings, tags, users, watchlists)
   |
   |  Spark connector
   v
Silver Parquet files
   |
   |  S1 ... S6
   v
Gold collections  --->  Streamlit dashboard (Plotly)
   |
   +------------------>  ALS recommendations
```

### The one sentence to say

> "We store 32 million ratings in MongoDB, use Spark to clean them and compute
> six analytics, write the results back as Gold tables, and show them in a
> Streamlit dashboard with Plotly charts and an ALS recommender."

### The analogy

> "MongoDB is the library catalogue. Spark is the team that reads all the
> borrowing records and writes summary reports. Gold is the report shelf. The
> dashboard is the front desk. ALS is the recommendation engine."

---

## 1. Words you must know

Read this table before the file list.

| Word                | Easy meaning                                                          |
| ------------------- | --------------------------------------------------------------------- |
| **Database**        | A place to store data.                                                |
| **Collection**      | A group of documents. Like a table in SQL.                            |
| **Document**        | One record. It looks like JSON.                                       |
| **Field**           | One key in a document, like `title` or `rating`.                      |
| **Index**           | A shortcut so MongoDB can find data without reading everything.       |
| **Aggregation**     | A set of steps that changes or summarizes data.                       |
| **Pipeline**        | The list of steps in an aggregation.                                  |
| **`$match`**        | Keep only some documents. Like a filter.                              |
| **`$group`**        | Group documents and compute totals or averages.                       |
| **`$lookup`**       | Join another collection. Like a SQL JOIN.                             |
| **`$unwind`**       | Turn one array into many documents, one per item.                     |
| **`$facet`**        | Run several small pipelines on the same input and return all results. |
| **`$merge`**        | Write aggregation results into another collection.                    |
| **Projection**      | Choose which fields to return.                                        |
| **Validator**       | A rule that says which documents are allowed.                         |
| **Schema**          | The shape of a document: fields and types.                            |
| **ETL**             | Extract, transform, load. Move and clean data.                        |
| **Silver**          | Cleaned data, stored as Parquet.                                      |
| **Gold**            | Final, small, dashboard-ready data.                                   |
| **Parquet**         | A compressed column-based file format. Good for Spark.                |
| **Partition**       | A small piece of a big dataset.                                       |
| **Join**            | Combine two datasets by a shared key.                                 |
| **Broadcast join**  | Send a small table to every worker. Avoids a big shuffle.             |
| **Window function** | Compute a rank or running value inside a group.                       |
| **ALS**             | A recommender algorithm. It learns user and movie factors.            |
| **RMSE**            | Average prediction error. Lower is better.                            |
| **Cold start**      | A new user or movie with no history.                                  |
| **Dashboard**       | A web page with charts and tables.                                    |

---

## 2. The file map

```text
MovieNight/
├── compose.yml                  MongoDB Docker service
├── pyproject.toml               Python project and dependencies
├── requirements.txt             packages for pip users
├── .env.example                 example settings
├── mongo/                       runnable MongoDB entry point
├── spark/                       runnable Spark entry point
├── dashboard/                   Streamlit and admin-console entry points
├── README.md                    setup and status
├── data/
│   ├── README.md                data download, licence, citation
│   └── silver/                  generated Parquet data
├── docs/
│   ├── PROJECT_GUIDE.md         this file
│   └── evidence/                proof for the report
└── src/movienight/
    ├── config.py                read settings
    ├── db.py                    MongoDB connection
    ├── schemas.py               document rules
    ├── setup_db.py              create collections
    ├── load_data.py             CSV -> MongoDB
    ├── build_derived.py         build movie stats and users
    ├── indexes.py               create indexes
    ├── explain.py               query plan evidence
    ├── bootstrap.py             pipeline runner
    ├── utils.py                 small table printer
    ├── queries/                 M1 ... M8
    ├── spark/                   Silver + S1 ... S6
    └── dashboard/               web dashboard
```

---

## 3. Setup files

### `compose.yml`

**What it does:** Starts MongoDB 8 in Docker.

Important lines:

```yaml
ports:
  - "27018:27017"
```

This means: port **27018 on your computer** goes to port **27017 inside the
container**. The app connects to `localhost:27018`.

```yaml
volumes:
  - mongo_data:/data/db
```

This keeps the database after the container stops. Without this, all data is
lost when the container is removed.

**Say this:** "Docker gives us a repeatable MongoDB server. The volume keeps the
32 million ratings between runs."

---

### `.env.example` and `src/movienight/config.py`

**What they do:** Store and read settings.

`.env.example` is a template. Copy it to `.env`:

```bash
cp .env.example .env
```

`config.py` reads the values:

```python
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27018")
DB_NAME = os.getenv("MONGO_DB", "movienight")
DATA_DIR = Path(os.getenv("DATA_DIR", "data/ml-32m"))
```

`os.getenv("NAME", default)` means: "Use the environment value. If it is not
set, use the default."

Important settings:

| Setting               | Meaning                              |
| --------------------- | ------------------------------------ |
| `MONGO_URI`           | Where MongoDB is.                    |
| `MONGO_DB`            | Database name.                       |
| `DATA_DIR`            | Where the CSV files are.             |
| `SPARK_MASTER`        | `local[*]` means use all CPU cores.  |
| `SPARK_DRIVER_MEMORY` | Memory for the Spark driver.         |
| `MONGO_SPARK_PACKAGE` | The MongoDB Spark connector version. |

**Tricky line:**

```python
SPARK_MONGO_URI = os.getenv("SPARK_MONGO_URI", MONGO_URI)
```

Why? Spark may run in a different place than Python. Inside Docker, MongoDB is
`mongo:27017`. On the host, it is `localhost:27018`. This setting lets you give
Spark a different address.

---

### `pyproject.toml` and `requirements.txt`

**What they do:** List the Python packages.

`pyproject.toml` is the main file. It says Python 3.14+ and needs:

- `numpy` and `pandas` for data work.
- `pymongo` for MongoDB.
- `pyspark` for Spark.
- `streamlit` and `plotly` for the course dashboard.

`requirements.txt` contains the last pinned core export and the direct dashboard
requirements. Refresh the lock and export after the dashboard dependencies have
been resolved:

```bash
uv export --format requirements-txt --no-hashes --no-emit-project -o requirements.txt
```

**Why two files?** `uv` uses `pyproject.toml` and `uv.lock`. Some graders do not
use `uv`, so `requirements.txt` gives them a normal `pip install -r` path.

---

### `src/movienight/bootstrap.py`

**What it does:** Runs the whole pipeline in the correct order.

```python
STEPS = (
    ("Create collections and validators", "movienight.setup_db", ()),
    ("Load MovieLens CSVs into MongoDB", "movienight.load_data", ()),
    ("Build derived fields and users", "movienight.build_derived", ()),
    ("Create indexes", "movienight.indexes", ()),
    ("Prepare Silver Parquet", "movienight.spark.silver", ()),
    ("Run Spark analytics S1-S6", "movienight.spark.run_all", ()),
    ("Generate recommendations for all known users", "movienight.spark.s6_als_model_evaluation", ("--load-model", "--recommend-all-users")),
)
```

**Hard part:** It starts each step as a separate Python process:

```python
subprocess.run([sys.executable, "-m", module, *module_args], check=True)
```

- `sys.executable` is the same Python that is running `bootstrap`. This keeps
  the same virtual environment.
- `check=True` stops if a step fails. You do not continue with broken data.

**Tricky line:**

```python
steps = [step for step in STEPS if not (a.skip_spark and step[1].startswith("movienight.spark"))]
```

This removes the Spark steps when you use `--skip-spark`. It is a list
comprehension: "keep only the steps that are not Spark steps."

**Say this:** "One command rebuilds everything. It is safe to re-run because
each step is idempotent."

---

## 4. Database files

### `src/movienight/db.py`

**What it does:** Gives one shared MongoDB connection.

```python
@lru_cache(maxsize=1)
def get_client() -> MongoClient:
    return MongoClient(MONGO_URI, appname="movienight")
```

**Hard part:** `@lru_cache(maxsize=1)`.

Without it, every call creates a new client and a new connection pool. That is
slow and can exhaust connections. With it, the first call creates the client.
Later calls return the same client.

**Tricky line:**

```python
return get_client()[DB_NAME]
```

`MongoClient[DB_NAME]` selects the database. It does not connect yet. PyMongo
connects when the first command runs.

---

### `src/movienight/schemas.py`

**What it does:** Defines the document rules.

It uses MongoDB `$jsonSchema`.

```python
def _schema(required, properties):
    return {
        "$jsonSchema": {
            "bsonType": "object",
            "required": required,
            "properties": properties,
        }
    }
```

`_schema` is a helper. It saves repeated code.

Example: the `ratings` rule:

```python
RATINGS = _schema(
    ["userId", "movieId", "rating", "timestamp"],
    {
        "userId": {"bsonType": INT},
        "movieId": {"bsonType": INT},
        "rating": {"bsonType": "double", "minimum": 0.5, "maximum": 5, "multipleOf": 0.5},
        "timestamp": {"bsonType": "date"},
    },
)
```

This says:

- These four fields are required.
- Ratings must be a decimal number.
- Ratings must be between 0.5 and 5.
- Ratings must be a multiple of 0.5 (no 3.7).

**Tricky lines:**

```python
INT = ["int", "long"]
```

A list of types means "either one is allowed." MongoDB uses `int` for small
numbers and `long` for big numbers.

```python
"status": {"enum": WATCHLIST_STATUSES}
```

`enum` means only these values are allowed: `planned`, `watching`, `watched`.

**Design idea to explain:**

- `movies` **embeds** `links` and `stats`.
  - `links` is 1-to-1 and always shown with the movie.
  - `stats` is pre-computed so "top rated" does not scan 32M ratings.
- `ratings` and `tags` **reference** movies by `movieId`. They are huge and
  unbounded, so embedding is wrong.
- `users` is separate and small.
- `watchlists` is one document per `(userId, movieId)`. It is unbounded and
  updated often.
- `recommendations` is one document per user with at most 10 items. It is
  bounded and always read together.

**Say this:** "Embed what is bounded and always read together. Reference what is
huge or updated often."

---

### `src/movienight/setup_db.py`

**What it does:** Creates collections and attaches validators.

```python
opts = {"validator": validator, "validationLevel": "strict", "validationAction": "error"}
```

- `validationLevel: strict` means the rule applies to inserts and updates.
- `validationAction: error` means bad writes fail. They are not just warned.

**Hard part:** It is idempotent.

```python
if name in db.list_collection_names():
    if validator:
        db.command("collMod", name, **opts)
        return "validator updated"
    return "exists"
db.create_collection(name, **opts)
```

If the collection exists, `collMod` updates the rule. It does not delete the
data. If it does not exist, `create_collection` makes it.

**Say this:** "We can run setup many times. It never drops data."

---

### `src/movienight/load_data.py`

**What it does:** Reads CSV files with pandas and inserts them into MongoDB.

Main steps:

1. Read `links.csv`, `movies.csv`, `ratings.csv`, `tags.csv`.
2. Split the movie title into title and year.
3. Insert documents into `movies`, `ratings`, `tags`.

**Hard part 1: finding files**

```python
def find_csv(stem):
    wanted = {f"{stem}.csv", f"{stem}s.csv"}
    for p in DATA_DIR.iterdir():
        if p.name.lower() in wanted:
            return p
```

This accepts `movie.csv`, `movies.csv`, `Movie.csv`, and so on.

**Hard part 2: title and year**

```python
YEAR_RE = re.compile(r"\s*\((\d{4})\)\s*$")
```

This regex finds a year in parentheses at the end of a title.

`Toy Story (1995)` becomes:

- title: `Toy Story`
- year: `1995`

**Tricky line:**

```python
return (title or raw), int(m.group(1))
```

If removing the year makes the title empty (for example, the movie is literally
called `(2020)`), keep the raw title. Never store an empty title.

**Hard part 3: parallel insert**

```python
with ThreadPoolExecutor(WORKERS) as ex:
```

Four threads insert batches at the same time. This is much faster for 32M rows.

```python
coll.insert_many(docs, ordered=False, bypass_document_validation=True)
```

- `ordered=False` lets MongoDB insert in parallel.
- `bypass_document_validation=True` skips validation for this bulk load.

**Why is skipping validation safe?** Because the loader builds correct documents
itself. The validator is still active for every later write.

**Hard part 4: skipping loaded collections**

```python
if db[name].estimated_document_count() > 0:
    print(f"[{name}] not empty, skipping (use --drop to reload)")
    return False
```

This makes the loader safe to re-run. It does not duplicate data.

**Tricky line:**

```python
ch = ch.dropna(subset=["tag"])
ch = ch[ch.tag.str.strip() != ""]
```

Tags can be empty or null. We remove them before insert.

---

### `src/movienight/build_derived.py`

**What it does:** Builds two derived datasets:

1. `movies.stats`: rating count and average rating for each movie.
2. `users`: one document per user, with count, average, first and last rating.

**Hard part: movie stats pipeline**

```python
pipeline = [
    {"$group": {"_id": "$movieId", "ratingCount": {"$sum": 1}, "avgRating": {"$avg": "$rating"}}},
    {"$project": {"stats": {...}}},
    {"$merge": {"into": "movies", "on": "_id", "whenMatched": "merge", "whenNotMatched": "discard"}},
]
```

- `$group` reads all 32M ratings and groups by movie.
- `$project` puts the result inside a `stats` object.
- `$merge` writes it into `movies`.

`whenMatched: "merge"` updates only the `stats` field. It does not replace the
whole movie document. `whenNotMatched: "discard"` ignores movies that do not
exist.

**Tricky line:**

```python
"updatedAt": "$$NOW"
```

`$$NOW` is a MongoDB system variable. It gives the current date/time.

**Tricky line:**

```python
list(db.ratings.aggregate(pipeline, allowDiskUse=True))
```

`allowDiskUse=True` lets MongoDB use disk if the grouping is too big for memory.
This is important for 32M ratings.

**Hard part: users pipeline**

```python
{"$merge": {"into": "users", "on": "_id", "whenMatched": "replace", "whenNotMatched": "insert"}}
```

- If the user exists, replace the document.
- If the user is new, insert it.

**Why build `movies.stats`?** So "most popular" and "top rated" are fast. They
read one small `stats` object instead of scanning 32M ratings.

**Say this:** "This is the computed pattern. We pay the cost once, then every
query is cheap."

---

### `src/movienight/indexes.py`

**What it does:** Creates all indexes.

**Hard part: the index list**

Each `IndexModel` has fields and a name.

```python
IndexModel([("stats.avgRating", DESC), ("stats.ratingCount", DESC)], name="avg_count")
```

This index supports M3: sort by average rating, with a filter on rating count.

**Tricky line:**

```python
IndexModel([("title", "text")], name="title_text", default_language="none")
```

`default_language="none"` turns off stemming and stop words. Without it, a search
for "The Who" or "It" can behave strangely. With it, the words are matched as-is.

**Tricky line:**

```python
IndexModel([("userId", ASC), ("movieId", ASC)], name="user_movie_unique", unique=True)
```

This does two jobs:

1. It speeds up M6, because M6 starts with `userId`.
2. It stops the same user from rating the same movie twice.

**Tricky line:**

```python
IndexModel([("ratingRank", ASC)], name="ratingRank", sparse=True)
```

`sparse=True` means: do not index documents where the field is missing. Many
movies have no rating rank, so the index stays small.

**ESR rule to say:**

- **E**quality first.
- **S**ort second.
- **R**ange last.

That is the order of fields in a good compound index.

---

### `src/movienight/explain.py`

**What it does:** Shows how MongoDB runs a query. We use it as proof for the
report.

**Hard part: run explain**

```python
def explain_find(db, coll, flt, sort=None, projection=None, limit=0, hint=None):
    cmd = {"find": coll, "filter": flt}
    ...
    return db.command({"explain": cmd, "verbosity": "executionStats"})
```

`executionStats` gives real numbers:

- `nReturned`: how many documents came back.
- `keysExamined`: how many index keys were read.
- `docsExamined`: how many full documents were read.
- `executionTimeMs`: how long it took.

**Hard part: force a collection scan**

```python
hint={"$natural": 1}
```

`$natural` means "read the collection in storage order." It forces MongoDB to
ignore indexes. We compare this with the indexed plan.

**Tricky line:**

```python
print("  plan stages     :", " > ".join(_stages(plan, [])) or "n/a")
```

`_stages` walks the nested explain JSON and collects stage names like `IXSCAN`
or `COLLSCAN`. This makes the output short and readable.

**Say this:** "M3 with the index reads about 3,000 keys. Without the index it
reads all 87,585 movies. The index is about 10 times less work here."

---

## 5. MongoDB queries: M1 to M8

Each query has its own file. Student 1 owns M1, M3, M6, M8. Student 2 owns M2,
M4, M5, M7.

### M1 — `queries/m1_search.py`

**What it does:** Search movies by title, genre, year, and minimum rating count.

**Hard part 1: build the filter**

```python
flt, projection = {}, {"title": 1, "year": 1, "genres": 1, "stats": 1}
```

The filter starts empty. Each option adds a condition. If you give no options,
you get all movies.

**Tricky line: text search vs prefix search**

```python
if prefix:
    flt["titleLower"] = {"$regex": "^" + re.escape(title.strip().lower())}
else:
    flt["$text"] = {"$search": title}
```

- `--prefix` means "title starts with this text." It uses a regex.
- Without `--prefix`, it uses the text index. The text index understands words.
- `re.escape` stops special characters from breaking the regex.

**Tricky line: all genres vs any genre**

```python
flt["genres"] = {"$in": g} if any_genre else {"$all": g}
```

- `$all` means the movie must have **all** listed genres.
- `$in` means the movie must have **at least one** listed genre.

**Hard part 2: `$facet`**

```python
{"$facet": {
    "results": [...],
    "genres": [...],
    "decades": [...],
}}
```

`$facet` runs three small pipelines on the same filtered data:

1. `results`: the requested page of movies.
2. `genres`: genre counts.
3. `decades`: decade counts.

One query gives the page and the summaries. This satisfies the brief's
`$facet`/`$bucket` requirement.

**Tricky line: remove the text score**

```python
display = {key: value for key, value in projection.items() if key != "score"}
```

`score` only exists when `$text` is used. If we always project it, the
aggregation can fail for prefix searches. So we remove it from the facet output.

**Tricky line: decade calculation**

```python
"$toInt": {
    "$multiply": [
        {"$floor": {"$divide": ["$year", 10]}},
        10,
    ]
}
```

Example: `1999 / 10 = 199.9`, floor gives `199`, multiply by 10 gives `1990`.
That is the decade.

**Say this:** "M1 uses `$facet` to return the page, genre counts, and decade
counts in one pass."

---

### M2 — `queries/m2_most_popular_movies.py`

**What it does:** Lists movies with the most ratings.

**Hard part:**

```python
query = {"stats.ratingCount": {"$gt": 0}}
...
.sort("stats.ratingCount", -1)
```

- `$gt: 0` removes movies with no ratings.
- `-1` means descending: biggest first.

**Tricky line:**

```python
for rank, row in enumerate(rows, start=args.skip + 1):
    row["rank"] = rank
```

MongoDB does not return a rank. We add it in Python. `start=skip + 1` makes the
rank correct on page 2 and later.

---

### M3 — `queries/m3_top_rated.py`

**What it does:** Lists the highest-rated movies, but only movies with enough
ratings.

**Why the minimum matters:** A movie with one 5-star rating would be "the best
movie ever." The minimum stops that.

**Hard part:**

```python
flt = {"stats.ratingCount": {"$gte": min_ratings}}
...
return flt, [("stats.avgRating", -1), ("stats.ratingCount", -1)]
```

- Keep movies with at least `min_ratings`.
- Sort by average rating.
- If two movies have the same average, the one with more ratings wins.

**Tricky line:**

```python
flt["genres"] = normalize_genres([genre])[0]
```

`normalize_genres` returns a list. `[0]` takes the first item. This also checks
that the genre name is valid.

---

### M4 — `queries/m4_movie_rating_statistics.py`

**What it does:** Shows average rating and total ratings for one movie.

**Pipeline:**

```text
$match movieId -> $group -> $lookup movies -> $unwind -> $project
```

**Hard part:**

```python
{"$group": {
    "_id": "$movieId",
    "ratingCount": {"$sum": 1},
    "avgRating": {"$avg": "$rating"},
}}
```

This reads only one movie's ratings, then computes count and average.

**Tricky line:**

```python
{"$unwind": {"path": "$movie", "preserveNullAndEmptyArrays": True}}
```

If the movie document is missing, `$unwind` would normally delete the row. With
`preserveNullAndEmptyArrays: True`, we keep the rating stats anyway. The title is
just empty.

**Why `$lookup` after `$group`?** There is only one row after grouping, so the
join is tiny.

---

### M5 — `queries/m5_average_ratings_by_genre.py`

**What it does:** Average rating for each genre.

**Hard part: weighted average**

```python
"weightedRatingTotal": {
    "$sum": {"$multiply": ["$stats.avgRating", "$stats.ratingCount"]}
},
"totalRatings": {"$sum": "$stats.ratingCount"},
```

Then:

```python
"avgRating": {"$divide": ["$weightedRatingTotal", "$totalRatings"]}
```

Why not a simple average of movie averages? Because a movie with 100,000 ratings
should count more than a movie with 5 ratings.

**Tricky line:**

```python
{"$unwind": "$genres"}
```

One movie can have many genres. `$unwind` makes one row per genre, so the movie
counts in each genre.

**Tricky line:**

```python
{"$match": {"genres": {"$ne": "(no genres listed)"}}}
```

We skip the fake "no genres listed" genre.

---

### M6 — `queries/m6_user_ratings.py`

**What it does:** Shows one user's ratings, with movie titles.

**Hard part: order of stages**

```python
{"$match": ...},
{"$sort": ...},
{"$skip": skip},
{"$limit": limit},
{"$lookup": ...},
{"$unwind": "$movie"},
```

The `$lookup` is **after** `$skip` and `$limit`. This is important. It joins only
the page you asked for, not all 32M ratings.

**Tricky line:**

```python
"total": db.ratings.count_documents(match),
```

We count all matching ratings separately, so the user sees "20 of 141" even
though we only joined 20.

**Tricky line:**

```python
"ratedAt": "$timestamp",
```

We rename the field in the output. The database keeps `timestamp`.

---

### M7 — `queries/m7_personalized_recommendations.py`

**What it does:** Shows a user's unseen ALS recommendations and fills any
remaining slots with popularity-ranked movies from the Gold catalogue.

**Hard part:**

```python
recommendation, items = user_recommendations(user_id, limit)
```

The helper reads a stored list when available, removes movies that user has
already rated, and fills missing slots from `gold_popularity_vs_rating`. It
also produces a fallback list for a user with no ALS document. Each result is
labeled as ALS or popularity fallback; fallback rows show average rating, not
an ALS-predicted score.

**Tricky line:**

```python
recommendation, rows = user_recommendations(user_id, limit)
```

The helper keeps unseen ALS items first, then fills the list with unseen
popular movies up to the requested limit.

**Tricky line:**

```python
movie = movies.get(movie_id, {})
```

If the movie is missing, use an empty dictionary. Then the title falls back to
`Movie {id}`. This avoids a crash.

---

### M8 — `queries/m8_watchlist.py`

**What it does:** Add, update, remove, and list watchlist items. This is the
write scenario required by the brief.

**Hard part 1: idempotent add**

```python
res = db.watchlists.update_one(
    {"userId": user_id, "movieId": movie_id},
    {"$setOnInsert": on_insert},
    upsert=True,
)
```

- `upsert=True` means "insert if not found."
- `$setOnInsert` means "only set these fields when inserting."

So if the item already exists, nothing changes. The function returns
`already_in_watchlist`.

**Hard part 2: partial update**

```python
update = {"$set": changes}
if unset:
    update["$unset"] = unset
```

- `$set` changes only the given fields.
- `$unset` removes a field.

`note=""` removes the note. This is a small but useful API design.

**Hard part 3: list with join**

```python
{"$match": match},
{"$sort": {"addedAt": -1}},
{"$skip": skip},
{"$limit": limit},
{"$lookup": {"from": "movies", ...}},
{"$unwind": "$movie"},
```

Again, the join happens after pagination. Only one page is joined.

**Tricky line:**

```python
return res.upserted_id is not None
```

`upserted_id` is set only when a new document was inserted. If it is `None`, the
document already existed.

---

## 6. Spark shared files

### `src/movienight/spark/common.py`

**What it does:** Shared Spark setup and helpers.

**Hard part 1: create Spark**

```python
spark = (
    SparkSession.builder.appName(app_name)
    .master(SPARK_MASTER)
    .config("spark.jars.packages", MONGO_SPARK_PACKAGE)
    .config("spark.driver.memory", SPARK_DRIVER_MEMORY)
    .config("spark.sql.shuffle.partitions", "24")
    .config("spark.mongodb.read.partitioner.options.chunkSize", 8)
    .config("spark.memory.fraction", "0.6")
    ...
)
```

- `master("local[*]")`: use all CPU cores on one machine.
- `spark.jars.packages`: download the MongoDB connector.
- `spark.sql.shuffle.partitions = 24`: 24 shuffle partitions. The machine has 22
  cores, so this is a good small number.
- `chunkSize = 8`: read MongoDB in 8 MB chunks.

**Tricky line — the OOM fix:**

```python
.config("spark.mongodb.read.partitioner.options.chunkSize", 8)
```

The connector's default is 64 MB. For the 32M-row ratings collection, 64 MB
chunks created too many big BSON decodes at once. The driver ran out of memory.
8 MB chunks are smaller and safer.

**Tricky line:**

```python
.config("spark.memory.fraction", "0.6")
```

This gives Spark more room for execution and less for cached objects. It helps
avoid memory pressure.

**Hard part 2: write Gold safely**

```python
def write_gold(df, collection):
    get_db()[collection].delete_many({})
    df.withColumn("computedAt", F.current_timestamp()).write.format("mongodb").mode("append")...
```

Why `delete_many` and `append`? Spark's `mode("overwrite")` drops the collection.
Dropping removes the validator and the indexes. We want to keep them, so we
delete the documents and append new ones.

**Hard part 3: small helpers**

- `read_collection`: read a MongoDB collection.
- `read_silver_dataset`: read a Parquet dataset and check it exists.
- `movie_stats`: group ratings by movie, count and average.
- `movies_df`, `ratings_df`, `tags_df`: select only the needed columns.

**Say this:** "All Spark jobs share one setup. The Gold writer keeps validators
and indexes alive."

---

### `src/movienight/spark/silver.py`

**What it does:** Reads raw MongoDB data, cleans it, and writes Parquet.

**Hard part 1: source schemas**

```python
MOVIES_SOURCE_SCHEMA = StructType([...])
```

Spark needs to know the field types before reading. These schemas tell Spark
what to expect.

**Hard part 2: reject reasons**

```python
def _reason_column(conditions):
    return F.concat_ws("|", *[F.when(condition, F.lit(reason)) for condition, reason in conditions])
```

Each check adds a reason string. If a row fails several checks, the reasons are
joined with `|`. If it passes all checks, the result is an empty string.

**Hard part 3: clean ratings**

```python
rating_is_off_half_star = (
    F.abs(F.col("rating") * 2.0 - F.round(F.col("rating") * 2.0)) > 1e-8
)
```

This detects ratings like 3.7. Multiply by 2: 7.4. Round: 7. Difference: 0.4.
That is bigger than `1e-8`, so it is rejected.

**Hard part 4: duplicates**

```python
F.count("*").over(Window.partitionBy("userId", "movieId"))
```

This counts how many times a user rated the same movie. If the count is more
than 1, the row is rejected as a duplicate.

**Hard part 5: unknown movies**

```python
known_movies = F.broadcast(movie_ids.select("movieId").distinct().withColumn("_movieExists", F.lit(True)))
return source.join(known_movies, "movieId", "left")
```

`broadcast` sends the small movie ID list to every worker. Then a left join marks
rows whose `movieId` does not exist. Those rows are rejected as
`unknown_movie_id`.

**Hard part 6: write and verify**

```python
cached = classified.persist(StorageLevel.DISK_ONLY)
```

`DISK_ONLY` stores the data on disk, not in RAM. This is important because the
ratings data is too big for memory.

```python
valid_writer.parquet(str(silver_path))
...
saved_count = saved.count()
if saved_count != silver_count:
    raise RuntimeError(...)
```

After writing, the job reads the file back and checks the row count. If the
count is wrong, it fails. That is a strong correctness check.

**Tricky line:**

```python
finally:
    cached.unpersist()
```

Always free the cached data, even if the job fails. Otherwise Spark keeps disk
space and memory.

**Why quarantine?** We do not throw bad rows away. We write them to
`data/silver/_quarantine`. The report can show exactly how many rows were bad and
why.

---

## 7. Spark jobs: S1 to S6

### S1 — `spark/s1_popularity_vs_rating.py`

**Question:** Are popular movies also highly rated?

**What it does:**

1. Compute rating count and average per movie.
2. Join with movie titles.
3. Rank movies by popularity.
4. Split into 10 popularity groups (deciles).
5. Rank by average rating, but only for movies with enough ratings.
6. Write `gold_popularity_vs_rating`.
7. Write summary documents: correlations, decile stats, top-K overlap.

**Hard part 1: Spark SQL over temporary Silver views**

```sql
WITH movie_stats AS (
    SELECT movieId, COUNT(*) AS ratingCount, ROUND(AVG(rating), 3) AS avgRating
    FROM s1_ratings
    GROUP BY movieId
)
SELECT ...
FROM movie_stats AS s
JOIN s1_movies AS m ON s.movieId = m.movieId
```

S1 registers narrow Silver DataFrames as temporary views, then uses a SQL CTE
to aggregate and join ratings to movies. Its `ROW_NUMBER()` and `NTILE(10)`
windows rank the results globally. The window input is about 87k movies after
grouping.

**Hard part 2: deciles**

```sql
NTILE(10) OVER (ORDER BY ratingCount DESC, movieId ASC) AS popularityDecile
```

`ntile(10)` puts movies into 10 equal-size groups. Group 1 is the most popular.

**Hard part 3: correlations**

```python
pearson = df.stat.corr("ratingCount", "avgRating")
spearman = float(Correlation.corr(vec, "f", "spearman").head()[0].toArray()[0][1])
```

- Pearson measures a straight-line relationship.
- Spearman measures a ranked relationship.
- We also compute Pearson on `log10(ratingCount)` because popularity is very
  skewed.

**Tricky line:**

```python
F.expr("percentile_approx(avgRating, 0.5)")
```

`percentile_approx` finds the median without sorting all rows exactly. It is
faster and uses less memory.

**Say this:** "S1 answers whether popularity equals quality, using ranks,
deciles, correlations, and overlap between top lists."

---

### S2 — `spark/s2_genre_analysis.py`

**Question:** Which genres have the most ratings, and which are rated best?

**What it does:**

1. Read Silver ratings and movies.
2. Join them.
3. Explode the `genres` array.
4. Group by genre.
5. Rank by rating volume and by average rating.
6. Write `gold_genre_stats`.

**Tricky line:**

```python
.join(F.broadcast(movies), "movieId")
```

The movies table is small. `broadcast` sends it to every worker. This avoids a
big shuffle of the ratings data.

**Tricky line:**

```python
.withColumn("genre", F.explode("genres"))
```

One movie with three genres becomes three rows. Then it can be counted in each
genre.

---

### S3 — `spark/s3_ratings_and_popularity_trend.py`

**Question:** How do rating volume and quality change by genre and decade?

**What it does:**

1. Group ratings by movie: count and sum.
2. Join with movies.
3. Drop movies with no year.
4. Compute the decade.
5. Explode genres.
6. Group by genre and decade.
7. Compute weighted average and ratings per movie.
8. Rank inside each genre.
9. Write `gold_decade_trends`.

**Tricky line: decade**

```python
.withColumn("decade", (F.floor(F.col("year") / 10) * 10).cast("int"))
```

1999 / 10 = 199.9. Floor = 199. Multiply by 10 = 1990. Cast to int.

**Tricky line: weighted average**

```python
F.sum("ratingSum") / F.sum("ratingCount")
```

We do not average movie averages. We divide total stars by total ratings. That is
the correct weighted average.

**Tricky line: window inside a genre**

```python
Window.partitionBy("genre").orderBy(F.desc("totalRatings"), ...)
```

`partitionBy("genre")` means the rank restarts for each genre. So we get the
most popular decade inside Drama, inside Comedy, and so on.

---

### S4 — `spark/s4_top10_by_genre.py`

**Question:** What are the top 10 movies in each genre?

**What it does:**

1. Compute movie stats from Silver ratings.
2. Keep movies with at least `min_ratings`.
3. Join with titles.
4. Explode genres.
5. Rank inside each genre.
6. Keep rank 1 to 10.
7. Write `gold_top10_by_genre`.

**Hard part:**

```python
w = Window.partitionBy("genre").orderBy(F.desc("avgRating"), F.desc("ratingCount"), "movieId")
top10 = exploded.withColumn("rank", F.row_number().over(w)).filter(F.col("rank") <= 10)
```

- `partitionBy("genre")`: one ranking per genre.
- `row_number()`: gives 1, 2, 3, ...
- Tie-breakers: more ratings first, then smaller movie ID.

**Tricky line:**

```python
short = top10.groupBy("genre").count().filter(F.col("count") < 10).collect()
```

Some genres may not have 10 movies with enough ratings. The job prints a warning
instead of failing silently.

---

### S5 — `spark/s5_tags.py`

**Question:** What tags do people use most, and which tags are special for each
genre?

**What it does:**

1. Clean tags: lowercase, trim, remove empty.
2. Remove duplicates by user, movie, and tag.
3. Count overall tag use.
4. Keep the top 200 tags.
5. Join tags with movie genres.
6. Compute tag share inside each genre.
7. Compute "lift" to find distinctive tags.
8. Write `gold_tag_frequency` and `gold_tag_by_genre`.

**Tricky line: lift**

```python
.withColumn("lift", F.col("share") / (F.col("tagTotal") / F.lit(grand)))
```

- `share` = how common the tag is inside this genre.
- `tagTotal / grand` = how common the tag is overall.
- `lift > 1` means the tag is more common in this genre than overall. It is
  distinctive.
- `lift = 1` means no difference.
- `lift < 1` means the tag is less common in this genre.

**Tricky line:**

```python
F.lit(float(total_uses))
```

`total_uses` is a Python number. `F.lit` turns it into a Spark column so it can
be used in a division.

---

### S6 — `spark/s6_als_model_evaluation.py`

**Question:** Can ALS predict ratings better than a simple average?

**What it does:**

1. Load Silver ratings.
2. Split 80% train, 20% test.
3. Compute the global average rating on the training set.
4. Train ALS.
5. Predict the test ratings.
6. Compute RMSE for ALS and for the global-average baseline.
7. Write `gold_als_evaluation`.
8. Save the model.
9. Optionally write recommendations for one user or all users.

**Hard part 1: ALS settings**

```python
RANK = 10
MAX_ITER = 5
REG_PARAM = 0.1
SEED = 42
```

- `rank`: how many hidden factors per user and movie.
- `maxIter`: how many training rounds.
- `regParam`: regularization. It stops the model from memorizing.
- `seed`: makes the random split repeatable.

**Hard part 2: cold start**

```python
coldStartStrategy="drop"
```

If ALS has never seen a user or movie, it cannot predict. Instead of returning
NaN, it drops those rows from the RMSE calculation. For recommendations, users
without ALS factors receive a popularity fallback, and short ALS lists are
filled from unseen Gold candidates. The UI clearly labels those fallback items.

**Hard part 3: RMSE**

```python
F.sqrt(F.avg(F.pow(F.col("rating") - F.col("prediction"), 2)))
```

This is the square root of the average squared error. Lower is better.

**Hard part 4: remove movies the user already rated**

```python
recommended.join(seen, "movieId", "left_anti")
```

`left_anti` keeps rows from `recommended` that have **no match** in `seen`. In
simple words: keep only movies the user has not rated.

**Hard part 5: build one document per user**

```python
F.sort_array(
    F.collect_list(
        F.struct(
            F.col("rank").alias("rank"),
            F.struct(...).alias("item"),
        )
    )
).alias("rankedItems")
```

This is a common Spark pattern:

1. `F.struct` makes a small object.
2. `collect_list` puts all objects for one user into a list.
3. `sort_array` sorts the list.
4. `transform` removes the temporary rank wrapper.

The result is exactly the `items[]` array the MongoDB validator expects.

**Hard part 6: streaming write**

```python
for row in docs.toLocalIterator():
```

`toLocalIterator()` sends one row at a time to the driver. `collect()` would send
everything at once and could run out of memory. This is important for about
200,000 users.

**Hard part 7: bulk write**

```python
operations.append(ReplaceOne({"_id": doc["_id"]}, doc, upsert=True))
if len(operations) == 500:
    collection.bulk_write(operations, ordered=False)
```

We write in batches of 500. This is much faster than one write per user.

**Say this:** "S6 checks ALS against a simple baseline. It saves the model and
writes top-10 unseen movies for each user."

---

## 8. Dashboard files

### `src/movienight/dashboard/streamlit_app.py` (course dashboard)

Run the Streamlit page with:

```bash
uv run --env-file .env streamlit run dashboard/streamlit_app.py --server.address 127.0.0.1
```

It reads Spark Gold collections from MongoDB and displays four Plotly charts,
a genre filter, the S4 top-movies table, S6 RMSE metrics, and a selected user's
recommendation list. The chart titles describe the leading result in the loaded
data, and their value axes show numeric tick labels. `st.cache_data(ttl=60)`
reduces repeated MongoDB reads; the sidebar refresh button clears that cache.

### `src/movienight/dashboard/server.py` (local admin console)

**What it does:** A small local web server. It serves the page and an API.

**Hard part 1: allowlists**

```python
SPARK_MODULES = {...}
QUERY_MODULES = {...}
```

Only these modules can run. The browser cannot ask the server to run arbitrary
commands. This is a security feature.

**Hard part 2: safe subprocess**

```python
subprocess.Popen(command, ..., shell=False)
```

- `command` is a list, not a shell string.
- `shell=False` stops shell injection.

**Hard part 3: input validation**

```python
def _read_int(params, name, *, default=None, minimum=0, maximum=2_147_483_647):
```

Every number is checked. For example, a year must be between 1870 and 2100. A
limit cannot be negative. Bad input returns an error, not a crash.

**Hard part 4: one job at a time**

```python
if self._active_id is not None:
    active = self._jobs.get(self._active_id)
    if active and active.status in {"queued", "running"}:
        raise RuntimeError(f"{active.label} is already running.")
```

Spark jobs are heavy. Running two at once can use too much memory. The server
allows only one active job.

**Hard part 5: stream logs**

```python
for line in process.stdout:
    with self._lock:
        self._jobs[job_id].logs.append(line.rstrip("\r\n"))
```

The server reads the child process output line by line. The browser polls and
shows the log live.

**Hard part 6: same-origin check**

```python
def _same_origin(self):
    ...
    return (
        parsed.scheme == "http"
        and parsed.hostname in {"127.0.0.1", "localhost"}
        and port == self.server.server_port
    )
```

This blocks another website from sending POST requests to your local dashboard.
It is a simple CSRF protection.

**Hard part 7: JSON safety**

```python
def _json_safe(value):
```

MongoDB returns `ObjectId` and `datetime` objects. JSON cannot store them. This
function converts them to strings and handles NaN.

**Say this:** "The dashboard is local-only. It uses allowlists, input validation,
and `shell=False`, so the browser cannot run arbitrary commands."

---

### `dashboard/static/index.html`

**What it does:** The page structure.

Sections:

- Overview
- Analytics
- Spark jobs
- Mongo queries
- Job activity

**Tricky line:**

```html
<script src="https://cdn.plot.ly/plotly-2.35.2.min.js"></script>
<script src="/static/app.js" defer></script>
```

Plotly is loaded first, then `app.js`. `defer` means `app.js` runs after the HTML
is ready. If the CDN is not available, the JavaScript falls back to plain bars.

---

### `dashboard/static/app.js`

**What it does:** The dashboard logic. No framework, just plain JavaScript.

**Hard part 1: form definitions**

```javascript
const QUERY_INFO = { m1: { fields: [...] }, ... };
```

Each query describes its form fields. `renderQueryForm()` builds the HTML from
this object. This avoids writing a separate form for every query.

**Hard part 2: fetch JSON**

```javascript
async function fetchJson(path, options = {}) {
  const response = await fetch(path, options);
  const payload = await response.json();
  if (!response.ok)
    throw new Error(payload.error || `Request failed (${response.status}).`);
  return payload;
}
```

This wraps `fetch`. It turns a bad HTTP status into a JavaScript error. The UI
can show the error message.

**Hard part 3: Plotly chart**

```javascript
Plotly.newPlot(container, [trace], layout, {
  displayModeBar: false,
  responsive: true,
});
```

- `trace` is the bar data.
- `layout` controls colors, height, and axes.
- `displayModeBar: false` hides the Plotly toolbar.
- `responsive: true` resizes with the page.

**Tricky line:**

```javascript
yaxis: {
  autorange: "reversed";
}
```

For horizontal bars, the first item should be at the top. Reversing the y-axis
does that.

**Tricky line: fallback**

```javascript
if (!window.Plotly) {
  renderBarFallback(...);
  return;
}
```

If Plotly did not load, draw simple CSS bars instead. The dashboard still works
offline.

**Hard part 4: job polling**

```javascript
window.setTimeout(() => pollJob(jobId), 1000);
```

The browser asks the server for the job status every second. This is polling.
It is simple and good enough for a local dashboard.

**Tricky line:**

```javascript
if (currentJobId !== jobId) return;
```

If the user starts a new job, stop polling the old one. This prevents old
responses from overwriting the new job view.

---

### `dashboard/static/styles.css`

**What it does:** The visual design.

- CSS variables define the dark theme colors.
- CSS Grid makes the metric cards and chart panels.
- `.bar-chart` is the old chart style. It is still used by the fallback.
- Plotly draws inside the same containers.

You do not need to explain every CSS line. Just say: "The CSS gives a dark admin
console layout. It is responsive and uses CSS Grid."

---

## 9. Tricky lines cheat sheet

Use this table when your friend asks "what does this line do?"

| Line                                               | What it does                                  | Why it matters                                |
| -------------------------------------------------- | --------------------------------------------- | --------------------------------------------- |
| `@lru_cache(maxsize=1)`                            | Keeps one MongoDB client.                     | Avoids many connections.                      |
| `bypass_document_validation=True`                  | Skips validation during bulk load.            | Much faster for 32M rows.                     |
| `{"$merge": ...}`                                  | Writes aggregation results into a collection. | Builds `movies.stats` and `users`.            |
| `{"$setOnInsert": ...}`                            | Sets fields only when inserting.              | Makes M8 add idempotent.                      |
| `hint={"$natural": 1}`                             | Forces a collection scan.                     | Shows the "before index" plan.                |
| `default_language="none"`                          | Disables stemming and stop words.             | "The Who" and "It" still match.               |
| `{"$meta": "textScore"}`                           | Exposes the text search score.                | Allows relevance sorting.                     |
| `{"$facet": ...}`                                  | Runs several pipelines on one input.          | M1 returns page + genre + decade counts.      |
| `dict(sort)`                                       | Converts sort tuples to a dict.               | Aggregation `$sort` needs a dict.             |
| `F.broadcast(...)`                                 | Sends a small table to every worker.          | Avoids a big shuffle.                         |
| `Window.partitionBy(...)`                          | Restarts a window per group.                  | Ranks inside each genre.                      |
| `Window.orderBy(...)` without `partitionBy`        | Global window.                                | Ranks all movies together.                    |
| `left_anti`                                        | Keeps rows with no match.                     | Removes movies the user already rated.        |
| `StorageLevel.DISK_ONLY`                           | Caches on disk.                               | Avoids RAM OOM.                               |
| `coldStartStrategy="drop"`                         | Drops NaN predictions.                        | Keeps RMSE clean.                             |
| `collect_list` + `sort_array` + `transform`        | Builds an ordered array per user.             | Matches the `items[]` schema.                 |
| `toLocalIterator()`                                | Streams rows to the driver.                   | Avoids collecting 200k users at once.         |
| `shell=False`                                      | Runs a command without a shell.               | Prevents command injection.                   |
| `_same_origin()`                                   | Checks the request origin.                    | Blocks cross-site POSTs.                      |
| `chunkSize = 8`                                    | Reads MongoDB in 8 MB chunks.                 | Fixes the 32M-row OOM.                        |
| `F.lit(float(total_uses))`                         | Turns a Python number into a Spark column.    | Needed for the share formula.                 |
| `percentile_approx`                                | Approximate median.                           | Faster and less memory than exact.            |
| `$toInt($multiply($floor($divide(year, 10)), 10))` | Computes the decade.                          | 1999 becomes 1990.                            |
| `preserveNullAndEmptyArrays`                       | Keeps rows when `$unwind` finds nothing.      | M4 still shows stats if the movie is missing. |
| `$in` vs `$all`                                    | Any genre vs all genres.                      | Two different search modes in M1.             |
| `multipleOf: 0.5`                                  | Only half-star ratings.                       | Rejects invalid ratings like 3.7.             |
| `unique=True`                                      | No duplicate key.                             | One rating per user per movie.                |
| `sparse=True`                                      | Do not index missing fields.                  | Keeps the rank index small.                   |

---

## 10. What to say in the demo

### Short opening

> "Movie Night is a MongoDB and Spark project on the MovieLens 32M dataset. We
> have 32 million ratings, 87,585 movies, 2 million tags, and about 200,000
> users. MongoDB stores the data. Spark cleans it and computes six analyses.
> The results go back to MongoDB as Gold tables. A Streamlit dashboard shows
> them with Plotly charts, and ALS generates recommendations."

### Mongo part

> "M1 searches movies with text, genre, year, and rating filters. It also uses
> `$facet` to return genre and decade counts in the same query. M3 adds a minimum
> rating count so one-rating movies do not win. M6 joins movies after pagination,
> so we only join one page. M8 is the write scenario: idempotent add, partial
> update, delete, and list."

### Index part

> "We compare indexed plans with forced collection scans. For M3, the index reads
> about 3,000 keys. The collection scan reads all 87,585 movies. This is the
> evidence that the index helps."

### Spark part

> "Silver reads MongoDB with the connector, validates rows, and writes Parquet.
> Bad rows go to quarantine, not the bin. S1 checks popularity vs rating. S2 and
> S3 compare genres and decades. S4 ranks the top 10 per genre. S5 finds popular
> and distinctive tags. S6 trains ALS and compares its RMSE with a global-average
> baseline."

### Dashboard part

> "The Streamlit dashboard reads Gold from MongoDB. Four Plotly charts show S1, S2, S3, and
> S5. S4 is a table and S6 is the ALS panel. The genre filter changes the decade
> chart and the S4 table. The separate local admin console can also run the
> allowlisted queries and Spark jobs."

### Reproducibility part

> "The whole pipeline runs with one `bootstrap` command after Docker and
> `uv sync`. The README gives five commands. `requirements.txt` supports pip, and
> `data/README.md` has the licence and citation."

---

## 11. Current status (6 December 2026)

The [completion checklist](COMPLETION_CHECKLIST.md) records the verified
clean-database run and remaining work. The dataset contains 32,000,204 ratings
rows (~837 MiB). The run completed Silver, S1–S6 and all-user recommendation
generation using MongoDB Spark Connector 11.1.0.

| Item | Current status |
| --- | --- |
| M1–M8 | Sample outputs are captured, including a populated M8 list and write scenario; these samples predate the clean rebuild. |
| Validators | Implemented; rejected-document evidence exists. |
| Indexes and explain | The isolated, unhinted M1/M3/M6 before/after study and raw plans are captured. |
| S1–S6 | The clean run captured outputs; S1/S2 use Spark SQL and S3–S6 use DataFrame. |
| S6 ALS | The previous clean run gave all 200,948 users a document; one list had six items. The code now filters rated movies and fills short or missing lists with popularity fallback; rerun to verify persisted results. |
| Dashboard | Live charts, filters and stored recommendations were checked before the fallback change. Verify the new fallback display. The admin console can retain empty-chart messages after refresh; reloading clears them. |
| Report, slides and rehearsal | Not yet verified as complete; no final report or slide deck was found in the workspace. |

The all-user recommendation step is now part of `movienight.bootstrap`. To run
it separately after training, use:

```bash
uv run --env-file .env python spark/run.py s6 --load-model --recommend-all-users
```

Use the [clean-run log](evidence/cold-start-20261206.txt) and
[collection counts](evidence/cold-start-counts-20261206.txt) when presenting
those results. Commands for collecting new evidence are in
[evidence/README.md](evidence/README.md).

---

## 12. Very short glossary for questions

| Question                        | Short answer                                                        |
| ------------------------------- | ------------------------------------------------------------------- |
| Why MongoDB?                    | Flexible documents, good aggregation, fast reads for the dashboard. |
| Why Spark?                      | Large-scale batch cleaning, analytics, and machine learning.        |
| Why both?                       | Each does what it is good at. Mongo serves, Spark computes.         |
| Why Parquet?                    | Small, compressed, column-based, fast for Spark.                    |
| Why Gold?                       | The dashboard should not scan 32M ratings.                          |
| Why validators?                 | Bad writes fail early. Data stays clean.                            |
| Why indexes?                    | Less work per query. We prove it with `explain`.                    |
| Why `$facet`?                   | Several summaries in one pass.                                      |
| Why `$lookup` after pagination? | Join only the page, not all 32M rows.                               |
| Why ALS?                        | It scales well for recommender systems.                             |
| Why a baseline?                 | To show ALS is better than a simple average.                        |
| What is cold start?             | A new user or movie with no history.                                |
| What is RMSE?                   | Average prediction error. Lower is better.                          |
| How is it reproducible?         | Docker, `uv sync`, `bootstrap`, pinned requirements, README.        |

---

## 13. Final advice for the presenter

1. Do not read the code line by line. Explain the **flow**: CSV → MongoDB →
   Silver → Spark → Gold → dashboard.
2. Use the diagram. Point to each box as you talk.
3. For every query, say **what question it answers**, not just what it does.
4. For every Spark job, say **the question** first, then the technique.
5. Show one indexed plan and one collection scan. The numbers tell the story.
6. Be honest about what is not run yet.
7. End with reproducibility: one bootstrap command and five README commands.

If you remember only one sentence:

> "MongoDB stores and serves the data, Spark cleans and analyzes it, and the
> dashboard turns the results into decisions."
