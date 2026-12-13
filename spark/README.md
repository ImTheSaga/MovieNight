# Spark entry points

This top-level folder provides runnable entry points for Silver preparation and
the S1–S6 analyses. The maintained implementations are in
`src/movienight/spark/`.

```bash
uv run --env-file .env python spark/run.py silver
uv run --env-file .env python spark/run.py s1
uv run --env-file .env python spark/run.py all
uv run --env-file .env python spark/run.py performance
```

Pass job-specific options after the command, for example
`python spark/run.py s1 --min-ratings 1000`. S1 and S2 use Spark SQL with
temporary Silver views; S3–S6 use the DataFrame API. `performance` compares the
S2 join plan with and without a broadcast hint.
