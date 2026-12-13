"""Serve a local MovieNight admin dashboard and run allowlisted project jobs."""
import argparse
import json
import math
import os
import re
import subprocess
import sys
import threading
import traceback
from collections import deque
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit
from uuid import uuid4

from bson import ObjectId
from pymongo.errors import PyMongoError

from movienight.db import get_db
from movienight.queries.m1_search import GENRES, SORTS as SEARCH_SORTS
from movienight.queries.m6_user_ratings import SORTS as USER_RATING_SORTS
from movienight.schemas import WATCHLIST_STATUSES
from movienight.spark.common import SILVER_ROOT
from movienight.utils import (
    QUERY_TABLE_ENV,
    QUERY_TABLE_PREFIX,
    SPARK_WRITE_ENV,
    SPARK_WRITE_PREFIX,
)

PROJECT_ROOT = Path(__file__).resolve().parents[3]
STATIC_ROOT = Path(__file__).with_name("static")
MAX_REQUEST_BYTES = 32_768
MAX_JOB_HISTORY = 30
MAX_JOB_LOG_LINES = 1_500

SPARK_WARNING_LINE = re.compile(
    r"^\s*(?:(?:\d{2}/\d{2}/\d{2}\s+\d{2}:\d{2}:\d{2}\s+)?WARN(?:ING)?(?:\s|:)"
    r"|\[WARN(?:ING)?\](?:\s|:|$)"
    r"|.*:\d+:\s*(?:[A-Za-z_]\w*Warning|Warning):)",
    re.IGNORECASE,
)
SPARK_EXCEPTION_LINE = re.compile(
    r"^(?:Caused by:\s+.+|[A-Za-z_][\w.$]*(?:Error|Exception|Failure)(?::.*)?)$"
)
SPARK_ERROR_LINE = re.compile(
    r"^\s*(?:\d{2}/\d{2}/\d{2}\s+\d{2}:\d{2}:\d{2}\s+)?ERROR(?:\s|:)"
)
SPARK_PROGRESS_LINE = re.compile(r"^\s*(?:\[Stage \d+:[^\]]*\]\s*)+$")
SPARK_CLEANUP_ERROR = re.compile(
    r"^java\.io\.IOException: Failed to delete: .*"
    r"spark-[^\\/\s]+(?:[\\/].*)?\s*$"
)
SPARK_CLEANUP_LOG = re.compile(
    r"^(?:\d{2}/\d{2}/\d{2}\s+\d{2}:\d{2}:\d{2}\s+)?"
    r"ERROR ShutdownHookManager: Exception while deleting Spark temp dir:"
)
SPARK_BLAS_LOAD_WARNING = re.compile(
    r"^netlib-blas: JNI_OnLoad: dlopen\(libopenblas\.dll\) failed: LoadLibrary failed\s*$"
)
SPARK_CLEANUP_FRAME = re.compile(r"^\s+(?:at\s+.+|\.\.\. \d+ more)\s*$")
SPARK_TERMINATED_PROCESS = re.compile(
    r"^SUCCESS: The process with PID \d+ \(child process of PID \d+\) has been terminated\.$"
)

SPARK_MODULES = {
    "silver": ("Prepare Silver datasets", "movienight.spark.silver"),
    "all": ("All Spark analytics (S1-S6)", "movienight.spark.run_all"),
    "s1": ("S1 - Popularity vs. rating", "movienight.spark.s1_popularity_vs_rating"),
    "s2": ("S2 - Genre analysis", "movienight.spark.s2_genre_analysis"),
    "s3": ("S3 - Decade trends", "movienight.spark.s3_ratings_and_popularity_trend"),
    "s4": ("S4 - Top movies by genre", "movienight.spark.s4_top10_by_genre"),
    "s5": ("S5 - Tag analysis", "movienight.spark.s5_tags"),
    "s6": ("S6 - ALS evaluation", "movienight.spark.s6_als_model_evaluation"),
}
QUERY_MODULES = {
    "m1": ("M1 - Search movies", "movienight.queries.m1_search"),
    "m2": ("M2 - Most popular movies", "movienight.queries.m2_most_popular_movies"),
    "m3": ("M3 - Top rated movies", "movienight.queries.m3_top_rated"),
    "m4": ("M4 - Movie rating statistics", "movienight.queries.m4_movie_rating_statistics"),
    "m5": ("M5 - Average rating by genre", "movienight.queries.m5_average_ratings_by_genre"),
    "m6": ("M6 - User rating history", "movienight.queries.m6_user_ratings"),
    "m7": ("M7 - User recommendations", "movienight.queries.m7_personalized_recommendations"),
    "m8": ("M8 - Watchlist management", "movienight.queries.m8_watchlist"),
}


def _spark_display_logs(logs, *, hide_cleanup=True):
    output = []
    ivy_report = False
    cleanup_trace = False
    for line in logs:
        text = line.strip()
        if cleanup_trace:
            if SPARK_CLEANUP_FRAME.match(line):
                continue
            cleanup_trace = False
        if hide_cleanup:
            if SPARK_CLEANUP_ERROR.match(text):
                cleanup_trace = True
                continue
            if SPARK_CLEANUP_LOG.match(text):
                continue
        if text.startswith(":: resolution report ::"):
            ivy_report = True
            continue
        if text.startswith(":: retrieving ::"):
            ivy_report = False
            continue
        if (
            SPARK_WARNING_LINE.match(line)
            or SPARK_BLAS_LOAD_WARNING.match(text)
            or SPARK_PROGRESS_LINE.match(line)
            or SPARK_TERMINATED_PROCESS.match(text)
            or text.startswith((
                ":: loading settings ::",
                "Ivy Default Cache set to:",
                "The jars for the packages stored in:",
                ":: resolving dependencies ::",
                "Using Spark's default log4j profile:",
                'Setting default log level to "',
                "To adjust logging level use ",
            ))
            or text == "require_minimum_pandas_version()"
            or re.match(r"^org\.[^\s]+ added as a dependency$", text)
            or re.match(r"^(?:confs: \[|found org\.|\[\d[^]]*\] org\.|org\.[^ ]+ from .+ in \[)", text)
            or re.match(r"^\d+ artifacts copied, \d+ already retrieved ", text)
            or (ivy_report and (
                text == ":: modules in use:"
                or re.fullmatch(r"-+", text)
                or re.match(r"^\|\s*(?:conf\b|default\b|\||\s+modules\b)", text)
            ))
        ):
            continue
        if text or (output and output[-1].strip()):
            output.append(line)
    while output and not output[-1].strip():
        output.pop()
    return output


def _spark_error_summary(logs, return_code):
    for line in reversed(logs):
        text = line.strip()
        if (SPARK_EXCEPTION_LINE.match(text) or SPARK_ERROR_LINE.match(text)
                or text.startswith("Invalid Spark write count:")):
            return text
    if return_code == -1:
        for line in reversed(logs):
            if line.startswith("Could not start job:"):
                return line
    return f"Spark job failed (exit code {return_code}). See full details below."


def _json_safe(value):
    if isinstance(value, ObjectId):
        return str(value)
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc).isoformat()
        return value.astimezone(timezone.utc).isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


def _mongo_db():
    try:
        db = get_db()
        db.command("ping")
        return db
    except PyMongoError as exc:
        raise ConnectionError(
            "MongoDB is unavailable. Check that the database is running and MONGO_URI is correct."
        ) from exc


def _overview_data():
    db = _mongo_db()
    collections = ("movies", "ratings", "tags", "users", "watchlists", "recommendations")
    return {
        "counts": {
            name: db[name].estimated_document_count()
            for name in collections
        },
        "silver": {
            name: (SILVER_ROOT / name).is_dir()
            for name in ("movies", "ratings", "tags")
        },
        "updatedAt": datetime.now(timezone.utc).isoformat(),
    }


def _analytics_data():
    db = _mongo_db()
    genre_fields = {
        "_id": 0, "genre": 1, "ratingCount": 1, "avgRating": 1,
        "ratingVolumeRank": 1, "averageRatingRank": 1,
    }
    decade_fields = {
        "_id": 0, "genre": 1, "decade": 1, "movieCount": 1,
        "totalRatings": 1, "avgRating": 1, "avgRatingsPerMovie": 1,
    }
    return _json_safe({
        "genres": list(
            db.gold_genre_stats.find({}, genre_fields)
            .sort("ratingVolumeRank", 1)
            .limit(20)
        ),
        "decades": list(
            db.gold_decade_trends.find({}, decade_fields)
            .sort([("genre", 1), ("decade", 1)])
            .limit(1_000)
        ),
        "popularMovies": list(
            db.gold_popularity_vs_rating.find(
                {"popularityRank": {"$lte": 10}},
                {
                    "_id": 0, "movieId": 1, "title": 1, "year": 1,
                    "ratingCount": 1, "avgRating": 1, "popularityRank": 1,
                },
            )
            .sort("popularityRank", 1)
            .limit(10)
        ),
        "topMoviesByGenre": list(
            db.gold_top10_by_genre.find(
                {},
                {
                    "_id": 0, "genre": 1, "rank": 1, "movieId": 1,
                    "title": 1, "year": 1, "ratingCount": 1, "avgRating": 1,
                },
            )
            .sort([("genre", 1), ("rank", 1)])
            .limit(200)
        ),
        "tags": list(
            db.gold_tag_frequency.find(
                {},
                {"_id": 0, "tag": 1, "uses": 1, "distinctMovies": 1, "rank": 1},
            )
            .sort("rank", 1)
            .limit(15)
        ),
        "als": db.gold_als_evaluation.find_one(
            {},
            {
                "_id": 0, "model": 1, "rank": 1, "maxIter": 1, "regParam": 1,
                "alsRmse": 1, "baselineRmse": 1, "validationCount": 1,
                "alsBetterThanBaseline": 1, "computedAt": 1,
            },
            sort=[("computedAt", -1)],
        ),
    })


def _read_text(params, name, *, required=False, limit=120):
    value = params.get(name)
    if value is None or value == "":
        if required:
            raise ValueError(f"{name.replace('_', ' ')} is required.")
        return None
    if not isinstance(value, str):
        raise ValueError(f"{name.replace('_', ' ')} must be text.")
    value = value.strip()
    if required and not value:
        raise ValueError(f"{name.replace('_', ' ')} is required.")
    if len(value) > limit or any(ord(char) < 32 for char in value):
        raise ValueError(f"{name.replace('_', ' ')} is too long or contains control characters.")
    return value or None


def _read_int(params, name, *, default=None, minimum=0, maximum=2_147_483_647):
    value = params.get(name)
    if value is None or value == "":
        if default is not None:
            return default
        raise ValueError(f"{name.replace('_', ' ')} is required.")
    if isinstance(value, bool):
        raise ValueError(f"{name.replace('_', ' ')} must be an integer.")
    if isinstance(value, int):
        result = value
    elif isinstance(value, str) and re.fullmatch(r"[+-]?\d+", value.strip()):
        result = int(value)
    else:
        raise ValueError(f"{name.replace('_', ' ')} must be an integer.")
    if not minimum <= result <= maximum:
        raise ValueError(
            f"{name.replace('_', ' ')} must be between {minimum} and {maximum}."
        )
    return result


def _read_float(params, name, *, minimum, maximum):
    value = params.get(name)
    if value is None or value == "":
        return None
    if isinstance(value, bool):
        raise ValueError(f"{name.replace('_', ' ')} must be a number.")
    try:
        result = float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name.replace('_', ' ')} must be a number.") from exc
    if not math.isfinite(result) or not minimum <= result <= maximum:
        raise ValueError(
            f"{name.replace('_', ' ')} must be between {minimum} and {maximum}."
        )
    return result


def _read_bool(params, name):
    value = params.get(name, False)
    if not isinstance(value, bool):
        raise ValueError(f"{name.replace('_', ' ')} must be true or false.")
    return value


def _append_option(args, option, value):
    if value is not None:
        args.extend((option, str(value)))


def _query_arguments(name, params):
    args = []
    if name == "m1":
        title = _read_text(params, "title", limit=120)
        if title:
            args.extend(("--title", title))
        genres = params.get("genres") or []
        if not isinstance(genres, list) or not all(isinstance(item, str) for item in genres):
            raise ValueError("genres must be a list of genre names.")
        for genre in genres:
            if genre not in GENRES:
                raise ValueError(f"Unknown genre: {genre}.")
            args.extend(("--genre", genre))
        if _read_bool(params, "any_genre"):
            args.append("--any-genre")
        if _read_bool(params, "prefix"):
            args.append("--prefix")
        year = params.get("year")
        year_from = params.get("year_from")
        year_to = params.get("year_to")
        if year not in (None, "") and (year_from not in (None, "") or year_to not in (None, "")):
            raise ValueError("Use either a year or a year range, not both.")
        _append_option(args, "--year", _read_int(params, "year", minimum=1870, maximum=2100) if year not in (None, "") else None)
        _append_option(args, "--from", _read_int(params, "year_from", minimum=1870, maximum=2100) if year_from not in (None, "") else None)
        _append_option(args, "--to", _read_int(params, "year_to", minimum=1870, maximum=2100) if year_to not in (None, "") else None)
        if year_from not in (None, "") and year_to not in (None, ""):
            if int(year_from) > int(year_to):
                raise ValueError("The start year must not exceed the end year.")
        min_ratings = _read_int(params, "min_ratings", default=0, maximum=100_000_000)
        if min_ratings:
            args.extend(("--min-ratings", str(min_ratings)))
        sort = _read_text(params, "sort") or "relevance"
        if sort not in SEARCH_SORTS:
            raise ValueError("Invalid M1 sort order.")
        args.extend(("--sort", sort))
        args.extend(("--limit", str(_read_int(params, "limit", default=20, minimum=1, maximum=100))))
        args.extend(("--skip", str(_read_int(params, "skip", default=0, maximum=10_000_000))))
    elif name == "m2":
        args.extend(("--limit", str(_read_int(params, "limit", default=20, minimum=1, maximum=100))))
        args.extend(("--skip", str(_read_int(params, "skip", default=0, maximum=10_000_000))))
    elif name == "m3":
        args.extend(("--min-ratings", str(_read_int(params, "min_ratings", default=500, maximum=100_000_000))))
        genre = _read_text(params, "genre")
        if genre:
            if genre not in GENRES:
                raise ValueError(f"Unknown genre: {genre}.")
            args.extend(("--genre", genre))
        year_from = params.get("year_from")
        year_to = params.get("year_to")
        _append_option(args, "--from", _read_int(params, "year_from", minimum=1870, maximum=2100) if year_from not in (None, "") else None)
        _append_option(args, "--to", _read_int(params, "year_to", minimum=1870, maximum=2100) if year_to not in (None, "") else None)
        if year_from not in (None, "") and year_to not in (None, ""):
            if int(year_from) > int(year_to):
                raise ValueError("The start year must not exceed the end year.")
        args.extend(("--limit", str(_read_int(params, "limit", default=20, minimum=1, maximum=100))))
    elif name == "m4":
        args.append(str(_read_int(params, "movie_id", minimum=1)))
    elif name == "m6":
        args.append(str(_read_int(params, "user_id", minimum=1)))
        sort = _read_text(params, "sort") or "recent"
        if sort not in USER_RATING_SORTS:
            raise ValueError("Invalid M6 sort order.")
        args.extend(("--sort", sort))
        _append_option(args, "--min-rating", _read_float(params, "min_rating", minimum=0.5, maximum=5.0))
        args.extend(("--limit", str(_read_int(params, "limit", default=20, minimum=1, maximum=200))))
        args.extend(("--skip", str(_read_int(params, "skip", default=0, maximum=10_000_000))))
    elif name == "m7":
        args.append(str(_read_int(params, "user_id", minimum=1)))
        args.extend(("--limit", str(_read_int(params, "limit", default=10, minimum=1, maximum=10))))
    elif name == "m8":
        action = _read_text(params, "action", required=True)
        if action not in {"list", "add", "update", "remove"}:
            raise ValueError("M8 action must be list, add, update, or remove.")
        args.append(action)
        args.append(str(_read_int(params, "user_id", minimum=1)))
        if action != "list":
            args.append(str(_read_int(params, "movie_id", minimum=1)))
        if action == "list":
            status = _read_text(params, "status")
            if status:
                if status not in WATCHLIST_STATUSES:
                    raise ValueError("Invalid watchlist status.")
                args.extend(("--status", status))
        elif action in {"add", "update"}:
            status = _read_text(params, "status")
            if status:
                if status not in WATCHLIST_STATUSES:
                    raise ValueError("Invalid watchlist status.")
                args.extend(("--status", status))
            priority = params.get("priority")
            if priority not in (None, ""):
                args.extend(("--priority", str(_read_int(params, "priority", minimum=1, maximum=5))))
            note = _read_text(params, "note", limit=500)
            clear_note = _read_bool(params, "clear_note")
            if clear_note and note:
                raise ValueError("Choose either a note or clear note.")
            if clear_note:
                if action != "update":
                    raise ValueError("Clear note is only available when updating an item.")
                args.extend(("--note", ""))
            elif note is not None:
                args.extend(("--note", note))
            if action == "update" and not any(
                option in args for option in ("--status", "--priority", "--note")
            ):
                raise ValueError("Choose a field to update.")
    return args


def _build_command(kind, name, params):
    if not isinstance(kind, str) or not isinstance(name, str):
        raise ValueError("Job kind and name must be strings.")
    if not isinstance(params, dict):
        raise ValueError("Job parameters must be an object.")
    if kind == "spark":
        if name not in SPARK_MODULES:
            raise ValueError("Unknown Spark job.")
        label, module = SPARK_MODULES[name]
        args = []
        if name in {"s1", "s4"} and params.get("min_ratings") not in (None, ""):
            args.extend((
                "--min-ratings",
                str(_read_int(params, "min_ratings", minimum=1, maximum=100_000_000)),
            ))
        if name == "s6":
            mode = _read_text(params, "mode") or "evaluate"
            if mode == "evaluate":
                pass
            elif mode == "train_user":
                args.extend(("--recommend-user", str(_read_int(params, "user_id", minimum=1))))
            elif mode == "saved_user":
                args.extend((
                    "--load-model", "--recommend-user",
                    str(_read_int(params, "user_id", minimum=1)),
                ))
            elif mode == "saved_all":
                args.extend(("--load-model", "--recommend-all-users"))
            else:
                raise ValueError("Invalid S6 action.")
            label = {
                "evaluate": "S6 - Train and evaluate ALS",
                "train_user": "S6 - Train ALS and recommend for one user",
                "saved_user": "S6 - Recommend for one user using the saved model",
                "saved_all": "S6 - Generate all-user recommendations using the saved model",
            }[mode]
        return label, [sys.executable, "-m", module, *args]

    if kind == "query":
        if name not in QUERY_MODULES:
            raise ValueError("Unknown MongoDB query.")
        label, module = QUERY_MODULES[name]
        return label, [sys.executable, "-m", module, *_query_arguments(name, params)]
    raise ValueError("Job kind must be spark or query.")


@dataclass
class Job:
    job_id: str
    kind: str
    name: str
    label: str
    command: list[str]
    status: str = "queued"
    created_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    started_at: str | None = None
    finished_at: str | None = None
    return_code: int | None = None
    logs: deque = field(default_factory=lambda: deque(maxlen=MAX_JOB_LOG_LINES))
    table: dict | None = None
    writes: list[dict] = field(default_factory=list)

    def public(self):
        result = {
            "id": self.job_id,
            "kind": self.kind,
            "name": self.name,
            "label": self.label,
            "status": self.status,
            "createdAt": self.created_at,
            "startedAt": self.started_at,
            "finishedAt": self.finished_at,
            "returnCode": self.return_code,
            "logs": list(self.logs),
            "table": self.table,
        }
        if self.kind == "spark":
            result["displayLogs"] = _spark_display_logs(
                self.logs, hide_cleanup=self.status != "failed"
            )
            result["writes"] = list(self.writes)
            if self.status == "failed":
                result["errorSummary"] = _spark_error_summary(
                    result["displayLogs"], self.return_code
                )
        return result


class JobManager:
    def __init__(self):
        self._lock = threading.Lock()
        self._jobs = {}
        self._active_id = None

    def start(self, kind, name, params):
        label, command = _build_command(kind, name, params)
        with self._lock:
            if self._active_id is not None:
                active = self._jobs.get(self._active_id)
                if active and active.status in {"queued", "running"}:
                    raise RuntimeError(f"{active.label} is already running.")
            job_id = str(uuid4())
            job = Job(job_id, kind, name, label, command)
            self._jobs[job_id] = job
            self._active_id = job_id
            self._trim_history()
            threading.Thread(
                target=self._execute,
                args=(job_id,),
                name=f"movie-night-job-{job_id[:8]}",
                daemon=True,
            ).start()
            return job.public()

    def _trim_history(self):
        finished = sorted(
            (
                job for job in self._jobs.values()
                if job.status in {"succeeded", "failed"} and job.job_id != self._active_id
            ),
            key=lambda job: job.created_at,
        )
        while len(self._jobs) > MAX_JOB_HISTORY and finished:
            old = finished.pop(0)
            self._jobs.pop(old.job_id, None)

    def _execute(self, job_id):
        with self._lock:
            job = self._jobs[job_id]
            job.status = "running"
            job.started_at = datetime.now(timezone.utc).isoformat()
            command = list(job.command)
            kind = job.kind
        try:
            env = os.environ.copy()
            if kind == "query":
                env[QUERY_TABLE_ENV] = "1"
            elif kind == "spark":
                env["PYTHONUNBUFFERED"] = "1"
                env[SPARK_WRITE_ENV] = "1"
            process = subprocess.Popen(
                command,
                cwd=PROJECT_ROOT,
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                encoding="utf-8",
                errors="replace",
                bufsize=1,
                shell=False,
            )
            output_error = False
            if process.stdout is not None:
                for line in process.stdout:
                    line = line.rstrip("\r\n")
                    with self._lock:
                        job = self._jobs[job_id]
                        if kind == "query" and line.startswith(QUERY_TABLE_PREFIX):
                            try:
                                table = json.loads(line[len(QUERY_TABLE_PREFIX):])
                                columns = table["columns"]
                                rows = table["rows"]
                                if (
                                    not isinstance(columns, list)
                                    or not all(isinstance(value, str) for value in columns)
                                    or not isinstance(rows, list)
                                    or not all(
                                        isinstance(row, list)
                                        and len(row) == len(columns)
                                        and all(isinstance(value, str) for value in row)
                                        for row in rows
                                    )
                                ):
                                    raise ValueError("Invalid columns or rows")
                                job.table = table
                            except (json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
                                output_error = True
                                job.logs.append(f"Invalid query table output: {exc}")
                        elif kind == "spark" and line.startswith(SPARK_WRITE_PREFIX):
                            try:
                                write = json.loads(line[len(SPARK_WRITE_PREFIX):])
                                if (
                                    not isinstance(write, dict)
                                    or not isinstance(write.get("output"), str)
                                    or not write["output"]
                                    or type(write.get("count")) is not int
                                    or write["count"] < 0
                                ):
                                    raise ValueError("Invalid output or count")
                                job.writes.append(write)
                            except (json.JSONDecodeError, TypeError, ValueError) as exc:
                                output_error = True
                                job.logs.append(f"Invalid Spark write count: {exc}")
                        else:
                            job.logs.append(line)
            return_code = process.wait()
            with self._lock:
                job = self._jobs[job_id]
                job.return_code = return_code
                job.status = "succeeded" if return_code == 0 and not output_error else "failed"
                if return_code != 0:
                    job.logs.append(f"Process exited with code {return_code}.")
        except (OSError, subprocess.SubprocessError) as exc:
            with self._lock:
                job = self._jobs[job_id]
                job.status = "failed"
                job.return_code = -1
                job.logs.append(f"Could not start job: {exc}")
        finally:
            with self._lock:
                job = self._jobs[job_id]
                job.finished_at = datetime.now(timezone.utc).isoformat()
                if self._active_id == job_id:
                    self._active_id = None

    def get(self, job_id):
        with self._lock:
            job = self._jobs.get(job_id)
            return job.public() if job else None

    def recent(self):
        with self._lock:
            return [
                job.public()
                for job in sorted(
                    self._jobs.values(),
                    key=lambda item: item.created_at,
                    reverse=True,
                )
            ]


JOB_MANAGER = JobManager()


class DashboardHandler(BaseHTTPRequestHandler):
    server_version = "MovieNightDashboard/1.0"

    def _send(self, body, content_type, status=200):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _send_json(self, payload, status=200):
        body = json.dumps(_json_safe(payload), ensure_ascii=False).encode("utf-8")
        self._send(body, "application/json; charset=utf-8", status)

    def _send_error_json(self, message, status):
        self._send_json({"error": message}, status)

    def _serve_static(self, filename, content_type):
        try:
            body = (STATIC_ROOT / filename).read_bytes()
        except OSError:
            self._send_error_json("Dashboard asset not found.", 404)
            return
        self._send(body, content_type)

    def do_GET(self):
        path = urlsplit(self.path).path
        try:
            if path == "/":
                self._serve_static("index.html", "text/html; charset=utf-8")
            elif path == "/static/styles.css":
                self._serve_static("styles.css", "text/css; charset=utf-8")
            elif path == "/static/app.js":
                self._serve_static("app.js", "text/javascript; charset=utf-8")
            elif path == "/api/overview":
                self._send_json(_overview_data())
            elif path == "/api/analytics":
                self._send_json(_analytics_data())
            elif path == "/api/jobs":
                self._send_json({"jobs": JOB_MANAGER.recent()})
            elif path.startswith("/api/jobs/"):
                job_id = path.removeprefix("/api/jobs/")
                job = JOB_MANAGER.get(job_id)
                if job is None:
                    self._send_error_json("Job not found.", 404)
                else:
                    self._send_json(job)
            else:
                self._send_error_json("Not found.", 404)
        except ConnectionError as exc:
            self._send_error_json(str(exc), 503)
        except Exception:
            traceback.print_exc()
            self._send_error_json("Dashboard request failed; check the server terminal.", 500)

    def do_POST(self):
        if urlsplit(self.path).path != "/api/jobs":
            self._send_error_json("Not found.", 404)
            return
        if not self._same_origin():
            self._send_error_json("Cross-origin requests are not allowed.", 403)
            return
        try:
            content_length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            self._send_error_json("Invalid Content-Length.", 400)
            return
        if content_length <= 0 or content_length > MAX_REQUEST_BYTES:
            self._send_error_json("Request body must be between 1 and 32 KB.", 413)
            return
        try:
            payload = json.loads(self.rfile.read(content_length))
            if not isinstance(payload, dict):
                raise ValueError("Request body must be a JSON object.")
            job = JOB_MANAGER.start(
                payload.get("kind"),
                payload.get("name"),
                payload.get("params", {}),
            )
            self._send_json({"job": job}, 202)
        except (json.JSONDecodeError, UnicodeDecodeError):
            self._send_error_json("Request body must be valid JSON.", 400)
        except ValueError as exc:
            self._send_error_json(str(exc), 400)
        except RuntimeError as exc:
            self._send_error_json(str(exc), 409)

    def _same_origin(self):
        origin = self.headers.get("Origin")
        if not origin:
            return True
        parsed = urlsplit(origin)
        try:
            port = parsed.port
        except ValueError:
            return False
        return (
            parsed.scheme == "http"
            and parsed.hostname in {"127.0.0.1", "localhost"}
            and port == self.server.server_port # type: ignore
        )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8765)
    args = parser.parse_args(argv)
    if not 1024 <= args.port <= 65535:
        parser.error("--port must be between 1024 and 65535.")

    server = ThreadingHTTPServer(("127.0.0.1", args.port), DashboardHandler)
    server.daemon_threads = True
    print(f"MovieNight admin dashboard: http://127.0.0.1:{args.port}")
    print("Local-only server. Press Ctrl+C to stop.")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopping MovieNight dashboard.")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
