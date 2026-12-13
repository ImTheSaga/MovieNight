"""Run the whole MovieNight pipeline in dependency order.

  uv run --env-file .env python -m movienight.bootstrap
  uv run --env-file .env python -m movienight.bootstrap --skip-spark   # MongoDB steps only

The steps are idempotent: setup_db recreates missing validators, load_data skips
nonempty collections, and build_derived / indexes can be re-run safely. The final
ALS step loads the model saved by S6 and replaces each user's recommendation list.
"""
import argparse
import subprocess
import sys

STEPS = (
    ("Create collections and validators", "movienight.setup_db", ()),
    ("Load MovieLens CSVs into MongoDB", "movienight.load_data", ()),
    ("Build derived fields and users", "movienight.build_derived", ()),
    ("Create indexes", "movienight.indexes", ()),
    ("Prepare Silver Parquet", "movienight.spark.silver", ()),
    ("Run Spark analytics S1-S6", "movienight.spark.run_all", ()),
    (
        "Generate recommendations for all known users",
        "movienight.spark.s6_als_model_evaluation",
        ("--load-model", "--recommend-all-users"),
    ),
)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--skip-spark", action="store_true", help="run only the MongoDB steps")
    a = ap.parse_args(argv)

    steps = [step for step in STEPS if not (a.skip_spark and step[1].startswith("movienight.spark"))]
    for index, (label, module, module_args) in enumerate(steps, start=1):
        print(f"\n=== [{index}/{len(steps)}] {label} ({module})")
        subprocess.run([sys.executable, "-m", module, *module_args], check=True)
    print("\nPipeline finished.")


if __name__ == "__main__":
    main()
