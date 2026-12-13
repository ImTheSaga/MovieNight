import json
import os


QUERY_TABLE_PREFIX = "MOVIENIGHT_QUERY_TABLE:"
QUERY_TABLE_ENV = "MOVIENIGHT_QUERY_TABLE"
SPARK_WRITE_PREFIX = "MOVIENIGHT_SPARK_WRITE:"
SPARK_WRITE_ENV = "MOVIENIGHT_SPARK_WRITE"


def report_spark_write(output, count):
    if os.environ.get(SPARK_WRITE_ENV) == "1":
        print(SPARK_WRITE_PREFIX + json.dumps({"output": output, "count": count}))


def print_table(rows, columns, max_width=48):
    """columns = [(header, fn(row) -> value), ...]"""
    rows = list(rows)
    if os.environ.get(QUERY_TABLE_ENV) == "1":
        print(QUERY_TABLE_PREFIX + json.dumps({
            "columns": [header for header, _ in columns],
            "rows": [[str(fn(row)) for _, fn in columns] for row in rows],
        }))
        return
    if not rows:
        print("(no results)")
        return
    headers = [h for h, _ in columns]
    cells = [[str(fn(r))[:max_width] for _, fn in columns] for r in rows]
    widths = [max(len(h), *(len(c[i]) for c in cells)) for i, h in enumerate(headers)]

    def line(vals):
        return "  ".join(v.ljust(w) for v, w in zip(vals, widths))

    print(line(headers))
    print(line(["-" * w for w in widths]))
    for c in cells:
        print(line(c))


def stat(doc, key):
    return (doc.get("stats") or {}).get(key)
