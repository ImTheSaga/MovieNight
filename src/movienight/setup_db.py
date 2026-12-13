"""Create every collection with its JSON Schema validator (idempotent)."""
from movienight.db import get_db
from movienight.schemas import VALIDATORS


def ensure_collection(db, name, validator=None):
    opts = {}
    if validator:
        opts = {"validator": validator, "validationLevel": "strict", "validationAction": "error"}
    if name in db.list_collection_names():
        if validator:
            db.command("collMod", name, **opts)
            return "validator updated"
        return "exists"
    db.create_collection(name, **opts)
    return "created"


def main():
    db = get_db()
    for name, validator in VALIDATORS.items():
        print(f"{name:28s} {ensure_collection(db, name, validator)}")


if __name__ == "__main__":
    main()
