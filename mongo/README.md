# MongoDB entry points

This top-level folder provides runnable entry points for the MongoDB modules.
The maintained implementations are in `src/movienight/`.

```bash
uv run --env-file .env python mongo/run.py m1 --title matrix --facets
uv run --env-file .env python mongo/run.py m3 --min-ratings 1000
uv run --env-file .env python mongo/run.py m6 1 --sort rating
uv run --env-file .env python mongo/run.py m8 list 1
```

The dispatcher also exposes `setup-db`, `load-data`, `build-derived`,
`indexes`, `explain`, and `m1` through `m8`. Run `python mongo/run.py --help`
to see the command names.
