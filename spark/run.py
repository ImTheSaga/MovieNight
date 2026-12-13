"""Top-level entry point for Silver preparation and Spark analyses."""
import subprocess
import sys


COMMANDS = {
    "silver": "movienight.spark.silver",
    "all": "movienight.spark.run_all",
    "performance": "movienight.spark.performance_study",
    "s1": "movienight.spark.s1_popularity_vs_rating",
    "s2": "movienight.spark.s2_genre_analysis",
    "s3": "movienight.spark.s3_ratings_and_popularity_trend",
    "s4": "movienight.spark.s4_top10_by_genre",
    "s5": "movienight.spark.s5_tags",
    "s6": "movienight.spark.s6_als_model_evaluation",
}


def main(argv=None):
    args = list(sys.argv[1:] if argv is None else argv)
    if not args or args[0] in {"-h", "--help"}:
        choices = "\n  ".join(sorted(COMMANDS))
        print(f"Usage: python spark/run.py COMMAND [OPTIONS]\n\nCommands:\n  {choices}")
        return 0

    command = args.pop(0)
    module = COMMANDS.get(command)
    if module is None:
        raise SystemExit(f"Unknown command {command!r}. Run with --help to list commands.")
    subprocess.run([sys.executable, "-m", module, *args], check=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
