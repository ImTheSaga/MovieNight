"""
M8 - Watchlist management (insert / update / delete / list).

  uv run python -m movienight.queries.m8_watchlist add 1 260 --priority 5 --note "classic"
  uv run python -m movienight.queries.m8_watchlist update 1 260 --status watched
  uv run python -m movienight.queries.m8_watchlist update 1 260 --note ""        # removes the note
  uv run python -m movienight.queries.m8_watchlist list 1 --status planned
  uv run python -m movienight.queries.m8_watchlist remove 1 260
"""
import argparse
from datetime import datetime, timezone

from movienight.db import get_db
from movienight.schemas import WATCHLIST_STATUSES
from movienight.utils import print_table


def _now():
    return datetime.now(timezone.utc)


def _check_status(status):
    if status not in WATCHLIST_STATUSES:
        raise ValueError(f"status must be one of {WATCHLIST_STATUSES}")


def add_to_watchlist(user_id, movie_id, status="planned", priority=None, note=None):
    """Idempotent insert. Returns 'added' or 'already_in_watchlist' (existing entry untouched)."""
    db = get_db()
    _check_status(status)
    if not db.users.count_documents({"_id": user_id}, limit=1):
        raise LookupError(f"user {user_id} does not exist")
    if not db.movies.count_documents({"_id": movie_id}, limit=1):
        raise LookupError(f"movie {movie_id} does not exist")
    now = _now()
    on_insert = {"status": status, "addedAt": now, "updatedAt": now}
    if priority is not None:
        on_insert["priority"] = priority
    if note:
        on_insert["note"] = note
    res = db.watchlists.update_one(
        {"userId": user_id, "movieId": movie_id}, {"$setOnInsert": on_insert}, upsert=True
    )
    return "added" if res.upserted_id is not None else "already_in_watchlist"


def update_watchlist_item(user_id, movie_id, status=None, priority=None, note=None):
    """Only the given fields change. note="" removes the note. Returns True if the entry exists."""
    changes, unset = {}, {}
    if status is not None:
        _check_status(status)
        changes["status"] = status
    if priority is not None:
        changes["priority"] = priority
    if note is not None:
        if note == "":
            unset["note"] = ""
        else:
            changes["note"] = note
    if not changes and not unset:
        raise ValueError("nothing to update")
    changes["updatedAt"] = _now()
    update = {"$set": changes}
    if unset:
        update["$unset"] = unset
    res = get_db().watchlists.update_one({"userId": user_id, "movieId": movie_id}, update)
    return res.matched_count == 1


def remove_from_watchlist(user_id, movie_id):
    return get_db().watchlists.delete_one({"userId": user_id, "movieId": movie_id}).deleted_count == 1


def build_list_pipeline(user_id, status=None, skip=0, limit=50):
    match = {"userId": user_id}
    if status:
        match["status"] = status
    return [
        {"$match": match},
        {"$sort": {"addedAt": -1}},
        {"$skip": skip},
        {"$limit": limit},
        {"$lookup": {"from": "movies", "localField": "movieId", "foreignField": "_id", "as": "movie"}},
        {"$unwind": "$movie"},
        {
            "$project": {
                "_id": 0, "movieId": 1, "status": 1, "priority": 1, "note": 1, "addedAt": 1,
                "title": "$movie.title", "year": "$movie.year", "genres": "$movie.genres",
                "avgRating": "$movie.stats.avgRating",
            }
        },
    ]


def get_watchlist(user_id, status=None, skip=0, limit=50):
    return list(get_db().watchlists.aggregate(build_list_pipeline(user_id, status, skip, limit)))


def main(argv=None):
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("add", "update", "remove"):
        p = sub.add_parser(name)
        p.add_argument("user_id", type=int)
        p.add_argument("movie_id", type=int)
        if name != "remove":
            p.add_argument("--status", choices=WATCHLIST_STATUSES)
            p.add_argument("--priority", type=int, choices=range(1, 6))
            p.add_argument("--note")
    p = sub.add_parser("list")
    p.add_argument("user_id", type=int)
    p.add_argument("--status", choices=WATCHLIST_STATUSES)
    a = ap.parse_args(argv)

    if a.cmd == "add":
        print(add_to_watchlist(a.user_id, a.movie_id, a.status or "planned", a.priority, a.note))
    elif a.cmd == "update":
        print("updated" if update_watchlist_item(a.user_id, a.movie_id, a.status, a.priority, a.note) else "not in watchlist")
    elif a.cmd == "remove":
        print("removed" if remove_from_watchlist(a.user_id, a.movie_id) else "not in watchlist")
    else:
        print_table(get_watchlist(a.user_id, a.status), [
            ("id", lambda r: r["movieId"]),
            ("title", lambda r: r["title"]),
            ("year", lambda r: r.get("year", "")),
            ("status", lambda r: r["status"]),
            ("prio", lambda r: r.get("priority", "")),
            ("note", lambda r: r.get("note", "")),
            ("avg", lambda r: r.get("avgRating")),
        ])


if __name__ == "__main__":
    main()
