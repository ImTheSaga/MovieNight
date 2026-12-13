"""
Database design for Movie Night.

BASE COLLECTIONS
  movies           _id = movieId. EMBEDS: links (1:1, always shown with the movie) and
                   stats {ratingCount, avgRating} (computed pattern: pre-aggregated from
                   ratings so "top rated" / "popular" queries don't scan 32M docs).
                   genres is an array (multikey index) instead of a join table.
  ratings          One doc per (userId, movieId). REFERENCES movies by movieId because the
                   collection is huge and unbounded -> never embed it in movies/users.
  tags             Same reasoning as ratings.
  users            _id = userId. Small derived collection (built from ratings) so that
                   watchlist operations can validate the user exists.
  watchlists       One doc per (userId, movieId). Kept separate from users: a watchlist is
                   unbounded and updated often, so an embedded array would grow without
                   limit and make every update rewrite the user doc.
  recommendations  _id = userId, ONE doc per user with an embedded items[] of exactly <=10
                   entries (bounded, always read together) -> filled by Student 2's ALS job.

GOLD COLLECTIONS (Spark -> MongoDB)
  Student 1: gold_popularity_vs_rating, gold_popularity_summary,
             gold_top10_by_genre, gold_tag_frequency, gold_tag_by_genre
  Student 2: gold_genre_stats, gold_decade_trends, gold_als_evaluation (no validators here,
             only indexes; Student 2 can tighten them).
"""

INT = ["int", "long"]


def _schema(required, properties):
    return {
        "$jsonSchema": {
            "bsonType": "object",
            "required": required,
            "properties": properties,
        }
    }


MOVIES = _schema(
    ["_id", "title", "titleLower", "genres", "stats"],
    {
        "_id": {"bsonType": INT, "description": "MovieLens movieId"},
        "title": {"bsonType": "string", "minLength": 1},
        "titleRaw": {"bsonType": "string"},
        "titleLower": {"bsonType": "string"},
        "year": {"bsonType": INT, "minimum": 1870, "maximum": 2100},
        "genres": {
            "bsonType": "array",
            "minItems": 1,
            "uniqueItems": True,
            "items": {"bsonType": "string"},
        },
        "links": {
            "bsonType": "object",
            "properties": {
                "imdbId": {"bsonType": "string"},
                "tmdbId": {"bsonType": INT},
            },
        },
        "stats": {
            "bsonType": "object",
            "required": ["ratingCount"],
            "properties": {
                "ratingCount": {"bsonType": INT, "minimum": 0},
                "avgRating": {"bsonType": ["double", "null"], "minimum": 0.5, "maximum": 5},
                "updatedAt": {"bsonType": "date"},
            },
        },
    },
)

RATINGS = _schema(
    ["userId", "movieId", "rating", "timestamp"],
    {
        "userId": {"bsonType": INT},
        "movieId": {"bsonType": INT},
        "rating": {"bsonType": "double", "minimum": 0.5, "maximum": 5, "multipleOf": 0.5},
        "timestamp": {"bsonType": "date"},
    },
)

TAGS = _schema(
    ["userId", "movieId", "tag", "timestamp"],
    {
        "userId": {"bsonType": INT},
        "movieId": {"bsonType": INT},
        "tag": {"bsonType": "string", "minLength": 1},
        "timestamp": {"bsonType": "date"},
    },
)

USERS = _schema(
    ["_id", "ratingCount"],
    {
        "_id": {"bsonType": INT, "description": "MovieLens userId"},
        "ratingCount": {"bsonType": INT, "minimum": 1},
        "avgRating": {"bsonType": "double"},
        "firstRatingAt": {"bsonType": "date"},
        "lastRatingAt": {"bsonType": "date"},
    },
)

WATCHLIST_STATUSES = ["planned", "watching", "watched"]

WATCHLISTS = _schema(
    ["userId", "movieId", "status", "addedAt", "updatedAt"],
    {
        "userId": {"bsonType": INT},
        "movieId": {"bsonType": INT},
        "status": {"enum": WATCHLIST_STATUSES},
        "priority": {"bsonType": INT, "minimum": 1, "maximum": 5},
        "note": {"bsonType": "string", "maxLength": 500},
        "addedAt": {"bsonType": "date"},
        "updatedAt": {"bsonType": "date"},
    },
)

# Contract with Student 2 (ALS job): one doc per user, _id = userId
RECOMMENDATIONS = _schema(
    ["_id", "items", "generatedAt"],
    {
        "_id": {"bsonType": INT, "description": "userId"},
        "generatedAt": {"bsonType": "date"},
        "modelVersion": {"bsonType": "string"},
        "items": {
            "bsonType": "array",
            "maxItems": 10,
            "items": {
                "bsonType": "object",
                "required": ["movieId"],
                "properties": {
                    "movieId": {"bsonType": INT},
                    "title": {"bsonType": "string"},
                    "predictedRating": {"bsonType": "number"},
                    "recommendationSource": {"enum": ["als", "popularity_fallback"]},
                    "avgRating": {"bsonType": "number", "minimum": 0.5, "maximum": 5},
                    "ratingCount": {"bsonType": "number", "minimum": 0},
                    "popularityRank": {"bsonType": "number", "minimum": 1},
                },
                "oneOf": [
                    {
                        "required": ["recommendationSource", "predictedRating"],
                        "properties": {
                            "recommendationSource": {"enum": ["als"]},
                        },
                    },
                    {
                        "required": [
                            "recommendationSource",
                            "avgRating",
                            "ratingCount",
                            "popularityRank",
                        ],
                        "properties": {
                            "recommendationSource": {
                                "enum": ["popularity_fallback"],
                            },
                        },
                    },
                ],
            },
        },
    },
)

# ---- Gold (Student 1's Spark questions) ----
GOLD_POPULARITY_VS_RATING = _schema(
    ["movieId", "title", "ratingCount", "avgRating", "popularityRank", "popularityDecile", "computedAt"],
    {
        "movieId": {"bsonType": INT},
        "title": {"bsonType": "string"},
        "year": {"bsonType": INT},
        "ratingCount": {"bsonType": "number", "minimum": 1},
        "avgRating": {"bsonType": "number"},
        "popularityRank": {"bsonType": "number", "minimum": 1},
        "popularityDecile": {"bsonType": "number", "minimum": 1, "maximum": 10},
        "ratingRank": {"bsonType": "number", "minimum": 1},  # only for movies above the threshold
        "computedAt": {"bsonType": "date"},
    },
)

GOLD_POPULARITY_SUMMARY = _schema(
    ["kind", "computedAt"],
    {
        "kind": {"enum": ["decile", "correlation", "overlap"]},
        "computedAt": {"bsonType": "date"},
    },
)

GOLD_TOP10_BY_GENRE = _schema(
    ["genre", "rank", "movieId", "title", "ratingCount", "avgRating", "computedAt"],
    {
        "genre": {"bsonType": "string"},
        "rank": {"bsonType": "number", "minimum": 1, "maximum": 10},
        "movieId": {"bsonType": INT},
        "title": {"bsonType": "string"},
        "year": {"bsonType": INT},
        "ratingCount": {"bsonType": "number"},
        "avgRating": {"bsonType": "number"},
        "minRatings": {"bsonType": "number"},
        "computedAt": {"bsonType": "date"},
    },
)

GOLD_TAG_FREQUENCY = _schema(
    ["tag", "uses", "rank", "computedAt"],
    {
        "tag": {"bsonType": "string"},
        "uses": {"bsonType": "number", "minimum": 1},
        "rank": {"bsonType": "number", "minimum": 1},
        "distinctMovies": {"bsonType": "number"},
        "distinctUsers": {"bsonType": "number"},
        "sharePct": {"bsonType": "number"},
        "computedAt": {"bsonType": "date"},
    },
)

GOLD_TAG_BY_GENRE = _schema(
    ["genre", "tag", "rank", "uses", "computedAt"],
    {
        "genre": {"bsonType": "string"},
        "tag": {"bsonType": "string"},
        "rank": {"bsonType": "number", "minimum": 1},
        "uses": {"bsonType": "number", "minimum": 1},
        "distinctMovies": {"bsonType": "number"},
        "share": {"bsonType": "number"},
        "lift": {"bsonType": "number"},
        "computedAt": {"bsonType": "date"},
    },
)

# collection name -> validator (None = no validator)
VALIDATORS = {
    "movies": MOVIES,
    "ratings": RATINGS,
    "tags": TAGS,
    "users": USERS,
    "watchlists": WATCHLISTS,
    "recommendations": RECOMMENDATIONS,
    "gold_popularity_vs_rating": GOLD_POPULARITY_VS_RATING,
    "gold_popularity_summary": GOLD_POPULARITY_SUMMARY,
    "gold_top10_by_genre": GOLD_TOP10_BY_GENRE,
    "gold_tag_frequency": GOLD_TAG_FREQUENCY,
    "gold_tag_by_genre": GOLD_TAG_BY_GENRE,
    # Student 2's gold collections: created empty, indexes only
    "gold_genre_stats": None,
    "gold_decade_trends": None,
    "gold_als_evaluation": None,
}
