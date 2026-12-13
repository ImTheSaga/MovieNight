from functools import lru_cache

from pymongo import MongoClient

from movienight.config import DB_NAME, MONGO_URI


@lru_cache(maxsize=1)
def get_client() -> MongoClient:
    return MongoClient(MONGO_URI, appname="movienight")


def get_db():
    return get_client()[DB_NAME]
