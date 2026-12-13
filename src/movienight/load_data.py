"""
Load the MovieLens 32M CSVs into MongoDB.

  uv run python -m movienight.load_data                # movies (+links), ratings, tags
  uv run python -m movienight.load_data --only movies
  uv run python -m movienight.load_data --limit 100000 # small dev subset (first 100k ratings + 100k tags)
  uv run python -m movienight.load_data --drop         # reload from scratch

Documents are inserted with bypass_document_validation=True (the validator is still active
for every later write; we just skip re-checking 32M rows we build ourselves).
"""
import argparse
import re
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import datetime, timezone

import pandas as pd

from movienight.config import DATA_DIR
from movienight.db import get_db
from movienight.schemas import VALIDATORS
from movienight.setup_db import ensure_collection

YEAR_RE = re.compile(r"\s*\((\d{4})\)\s*$")
CHUNK = 200_000
WORKERS = 4


def find_csv(stem):
    """Finds movies.csv / Movies.csv / movie.csv ... case-insensitively."""
    wanted = {f"{stem}.csv", f"{stem}s.csv"}
    for p in DATA_DIR.iterdir():
        if p.name.lower() in wanted:
            return p
    raise FileNotFoundError(f"No {stem}(s).csv in {DATA_DIR.resolve()} (set DATA_DIR)")


def parse_title(raw):
    """'Toy Story (1995)' -> ('Toy Story', 1995). If nothing is left once the year is removed
    (e.g. a movie literally titled '(2020)'), keep the raw title so it is never empty."""
    raw = raw.strip()
    m = YEAR_RE.search(raw)
    if not m:
        return raw, None
    title = raw[: m.start()].strip()
    return (title or raw), int(m.group(1))


def insert_parallel(coll, batches, label):
    inserted, t0 = 0, time.perf_counter()
    pending = set()
    with ThreadPoolExecutor(WORKERS) as ex:
        for docs in batches:
            pending.add(ex.submit(coll.insert_many, docs, ordered=False, bypass_document_validation=True))
            inserted += len(docs)
            if len(pending) >= WORKERS * 2:
                done, pending = wait(pending, return_when=FIRST_COMPLETED)
                for f in done:
                    f.result()
            rate = inserted / (time.perf_counter() - t0)
            print(f"[{label}] submitted {inserted:,} docs ({rate:,.0f}/s)", end="\r", flush=True)
        for f in pending:
            f.result()
    print(f"\n[{label}] done: {inserted:,} docs in {time.perf_counter() - t0:.0f}s")


def prepare(db, name, drop):
    if drop:
        db.drop_collection(name)
    ensure_collection(db, name, VALIDATORS[name])
    if db[name].estimated_document_count() > 0:
        print(f"[{name}] not empty, skipping (use --drop to reload)")
        return False
    return True


def load_movies(db, drop):
    if not prepare(db, "movies", drop):
        return
    links = pd.read_csv(find_csv("link"), dtype={"movieId": "int64", "imdbId": "string", "tmdbId": "Int64"})
    link_map = {}
    for mid, imdb, tmdb in zip(links.movieId.tolist(), links.imdbId.tolist(), links.tmdbId.tolist()):
        d = {}
        if not pd.isna(imdb):
            d["imdbId"] = str(imdb)
        if not pd.isna(tmdb):
            d["tmdbId"] = int(tmdb)
        if d:
            link_map[mid] = d

    df = pd.read_csv(find_csv("movie"), dtype={"movieId": "int64", "title": "string", "genres": "string"})
    docs = []
    for mid, raw, genres in zip(df.movieId.tolist(), df.title.tolist(), df.genres.tolist()):
        title, year = parse_title(raw)
        doc = {
            "_id": mid,
            "title": title,
            "titleRaw": raw,
            "titleLower": title.lower(),
            "genres": genres.split("|"),
            "stats": {"ratingCount": 0, "avgRating": None},
        }
        if year:
            doc["year"] = year
        if mid in link_map:
            doc["links"] = link_map[mid]
        docs.append(doc)
    insert_parallel(db.movies, [docs], "movies")


def _to_dt(ts):
    return datetime.fromtimestamp(ts, timezone.utc)


def load_ratings(db, drop, limit=None):
    if not prepare(db, "ratings", drop):
        return
    dtypes = {"userId": "int64", "movieId": "int64", "rating": "float64", "timestamp": "int64"}

    def batches():
        for ch in pd.read_csv(find_csv("rating"), chunksize=CHUNK, dtype=dtypes, nrows=limit):
            yield [
                {"userId": u, "movieId": m, "rating": r, "timestamp": _to_dt(t)}
                for u, m, r, t in zip(ch.userId.tolist(), ch.movieId.tolist(), ch.rating.tolist(), ch.timestamp.tolist())
            ]

    insert_parallel(db.ratings, batches(), "ratings")


def load_tags(db, drop, limit=None):
    if not prepare(db, "tags", drop):
        return
    dtypes = {"userId": "int64", "movieId": "int64", "tag": "string", "timestamp": "int64"}

    def batches():
        for ch in pd.read_csv(find_csv("tag"), chunksize=CHUNK, dtype=dtypes, nrows=limit):
            ch = ch.dropna(subset=["tag"])
            ch = ch[ch.tag.str.strip() != ""]
            yield [
                {"userId": u, "movieId": m, "tag": g, "timestamp": _to_dt(t)}
                for u, m, g, t in zip(ch.userId.tolist(), ch.movieId.tolist(), ch.tag.tolist(), ch.timestamp.tolist())
            ]

    insert_parallel(db.tags, batches(), "tags")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", nargs="+", choices=["movies", "ratings", "tags"])
    ap.add_argument("--limit", type=int, help="only load the first N rows of ratings and of tags (e.g. 100000)")
    ap.add_argument("--drop", action="store_true", help="drop and reload the selected collections")
    args = ap.parse_args()
    db = get_db()
    for name in ("movies", "ratings", "tags"):
        if args.only and name not in args.only:
            continue
        if name == "movies":
            load_movies(db, args.drop)
        elif name == "ratings":
            load_ratings(db, args.drop, args.limit)
        else:
            load_tags(db, args.drop, args.limit)


if __name__ == "__main__":
    main()