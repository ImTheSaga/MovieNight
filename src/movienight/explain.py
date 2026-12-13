"""
Query-plan evidence for the report: explain("executionStats") for M1/M3/M6/M8,
with a forced collection scan ($natural) next to the indexed plan for the movies queries.

  uv run python -m movienight.explain
  uv run python -m movienight.explain --raw      # dump full explain JSON
"""
import argparse
import json
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from bson import json_util
from movienight.db import get_db
from movienight.indexes import INDEXES
from movienight.queries import m1_search, m3_top_rated, m6_user_ratings, m8_watchlist


def _find(obj, key):
    if isinstance(obj, dict):
        if key in obj:
            return obj[key]
        for v in obj.values():
            r = _find(v, key)
            if r is not None:
                return r
    elif isinstance(obj, list):
        for v in obj:
            r = _find(v, key)
            if r is not None:
                return r
    return None


def _stages(node, acc):
    if isinstance(node, dict):
        if "stage" in node:
            acc.append(node["stage"] + (f"[{node['indexName']}]" if "indexName" in node else ""))
        for v in node.values():
            _stages(v, acc)
    elif isinstance(node, list):
        for v in node:
            _stages(v, acc)
    return acc


def summarize(label, result, raw=False):
    stats = _find(result, "executionStats") or {}
    plan = _find(result, "winningPlan") or {}
    print(f"\n=== {label}")
    print("  plan stages     :", " > ".join(_stages(plan, [])) or "n/a")
    print("  nReturned       :", stats.get("nReturned"))
    print("  keysExamined    :", stats.get("totalKeysExamined"))
    print("  docsExamined    :", stats.get("totalDocsExamined"))
    print("  executionTimeMs :", stats.get("executionTimeMillis"))
    if raw:
        print(json.dumps(result, indent=2, default=str))


def explain_find(db, coll, flt, sort=None, projection=None, limit=0, hint=None):
    cmd = {"find": coll, "filter": flt}
    if sort:
        cmd["sort"] = dict(sort)
    if projection:
        cmd["projection"] = projection
    if limit:
        cmd["limit"] = limit
    if hint:
        cmd["hint"] = hint
    return db.command({"explain": cmd, "verbosity": "executionStats"})


def explain_aggregate(db, coll, pipeline, hint=None):
    cmd = {"aggregate": coll, "pipeline": pipeline, "cursor": {}}
    if hint is not None:
        cmd["hint"] = hint
    return db.command({"explain": cmd, "verbosity": "executionStats"})


def run_index_study(source, raw_output=None):
    """Compare unhinted plans on a new, isolated copy of the source data."""
    if raw_output and Path(raw_output).exists():
        raise FileExistsError(f"Raw output already exists: {raw_output}")
    for collection in ("movies", "ratings"):
        if source[collection].estimated_document_count() == 0:
            raise ValueError(f"Source collection {collection} is empty or missing.")
    user = source.users.find_one(sort=[("_id", 1)])
    if user is None:
        raise ValueError("Source users collection is empty or missing.")

    name = f"movienight_index_study_{uuid4().hex}"
    target = source.client[name]
    if name in source.client.list_database_names():
        raise RuntimeError(f"Study database {name} already exists; refusing to overwrite it.")
    print(f"Source database: {source.name}")
    print(f"Isolated study database: {name}", flush=True)
    target.create_collection("movies")
    for collection in ("movies", "ratings"):
        print(f"Copying {collection} into isolated database...", flush=True)
        list(source[collection].aggregate([
            {"$out": {"db": name, "coll": collection}},
        ], allowDiskUse=True))
        source_count = source[collection].count_documents({})
        copied_count = target[collection].count_documents({})
        if source_count != copied_count:
            raise RuntimeError(
                f"{collection} copy has {copied_count} records, source has {source_count}; "
                f"study aborted. Inspect isolated database {name}."
            )
        print(f"Copied {collection}: {copied_count:,} records", flush=True)

    m1_filter, m1_projection, m1_sort = m1_search.build_search(
        genres=["Comedy", "Romance"], year=1995, min_ratings=100, sort="rating"
    )
    m3_filter, m3_sort = m3_top_rated.build_top_rated(min_ratings=1000)
    queries = [
        ("M1 genres + year + min ratings", {
            "find": "movies", "filter": m1_filter, "projection": m1_projection,
            "sort": dict(m1_sort), "limit": 20,
        }),
        ("M3 top rated, min 1000 ratings", {
            "find": "movies", "filter": m3_filter, "sort": dict(m3_sort), "limit": 20,
        }),
        (f"M6 ratings of user {user['_id']}", {
            "aggregate": "ratings", "pipeline": m6_user_ratings.build_pipeline(user["_id"]),
            "cursor": {},
        }),
    ]
    index_names = {
        "movies": {"genres_year", "avg_count"},
        "ratings": {"user_movie_unique"},
    }
    results = {
        "sourceDatabase": source.name,
        "studyDatabase": name,
        "createdAt": datetime.now(timezone.utc),
        "indexes": {
            collection: [
                model.document for model in INDEXES[collection]
                if model.document["name"] in names
            ]
            for collection, names in index_names.items()
        },
        "queries": [],
    }
    for collection in index_names:
        existing = list(target[collection].list_indexes())
        if any(index["name"] != "_id_" for index in existing):
            raise RuntimeError(f"Unexpected non-_id index in isolated {collection}; study aborted.")
    for label, command in queries:
        plan = target.command({"explain": command, "verbosity": "executionStats"})
        summarize(f"{label} (before indexes)", plan)
        results["queries"].append({"label": label, "command": command, "before": plan})

    for collection, names in index_names.items():
        models = [model for model in INDEXES[collection] if model.document["name"] in names]
        if {model.document["name"] for model in models} != names:
            raise RuntimeError(f"Missing index definitions for {collection}.")
        print(f"\nCreating {collection} indexes: {', '.join(sorted(names))}", flush=True)
        target[collection].create_indexes(models)
    for entry in results["queries"]:
        plan = target.command({"explain": entry["command"], "verbosity": "executionStats"})
        summarize(f"{entry['label']} (after indexes)", plan)
        entry["after"] = plan

    if raw_output:
        with open(raw_output, "x", encoding="utf-8") as file:
            file.write(json_util.dumps(results, indent=2))
        print(f"\nRaw plans saved to: {raw_output}")
    print(f"Study database retained: {name}")
    return results


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", action="store_true")
    ap.add_argument("--study", action="store_true", help="run an isolated before/after index study")
    ap.add_argument("--study-raw-output", help="write the study's raw plans to a new JSON file")
    args = ap.parse_args()
    if args.study_raw_output and not args.study:
        ap.error("--study-raw-output requires --study")
    if args.study and args.raw:
        ap.error("use --study-raw-output instead of --raw for the isolated study")
    raw = args.raw
    db = get_db()
    if args.study:
        run_index_study(db, args.study_raw_output)
        return

    # M1
    f, p, s = m1_search.build_search(title="matrix", genres=["Sci-Fi"], year_from=1990, year_to=2005)
    summarize("M1 text + genre + year range (indexed)", explain_find(db, "movies", f, s, p, 20), raw)

    f, p, s = m1_search.build_search(genres=["Comedy", "Romance"], year=1995, min_ratings=100, sort="rating")
    summarize("M1 genres + year + min ratings (indexed)", explain_find(db, "movies", f, s, p, 20), raw)
    summarize("M1 same query, forced COLLSCAN",
              explain_find(db, "movies", f, s, p, 20, hint={"$natural": 1}), raw)

    # M3
    f, s = m3_top_rated.build_top_rated(min_ratings=1000)
    summarize("M3 top rated, min 1000 ratings (indexed)", explain_find(db, "movies", f, s, None, 20), raw)
    summarize("M3 same query, forced COLLSCAN",
              explain_find(db, "movies", f, s, None, 20, hint={"$natural": 1}), raw)
    f, s = m3_top_rated.build_top_rated(min_ratings=500, genre="Drama")
    summarize("M3 top rated Drama (indexed)", explain_find(db, "movies", f, s, None, 20), raw)

    # M6 / M8 on a real user
    user = db.users.find_one(sort=[("_id", 1)])
    if user:
        uid = user["_id"]
        m6_pipeline = m6_user_ratings.build_pipeline(uid)
        summarize(
            f"M6 ratings of user {uid} (user_movie_unique index)",
            explain_aggregate(db, "ratings", m6_pipeline, hint="user_movie_unique"),
            raw,
        )
        summarize(
            "M6 same query, forced COLLSCAN",
            explain_aggregate(db, "ratings", m6_pipeline, hint={"$natural": 1}),
            raw,
        )
        summarize(f"M8 watchlist of user {uid}",
                  explain_aggregate(db, "watchlists", m8_watchlist.build_list_pipeline(uid)), raw)
    else:
        print("\n(users collection is empty - run build_derived first for M6/M8 plans)")


if __name__ == "__main__":
    main()
