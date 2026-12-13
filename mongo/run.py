"""Top-level entry point for the MovieNight MongoDB modules."""
import subprocess
import sys


QUERY_MODULES = {
    1: "search",
    2: "most_popular_movies",
    3: "top_rated",
    4: "movie_rating_statistics",
    5: "average_ratings_by_genre",
    6: "user_ratings",
    7: "personalized_recommendations",
    8: "watchlist",
}
COMMANDS = {
    "setup-db": "movienight.setup_db",
    "load-data": "movienight.load_data",
    "build-derived": "movienight.build_derived",
    "indexes": "movienight.indexes",
    "explain": "movienight.explain",
    **{
        f"m{number}": f"movienight.queries.m{number}_{module_suffix}"
        for number, module_suffix in QUERY_MODULES.items()
    },
}


def main(argv=None):
    args = list(sys.argv[1:] if argv is None else argv)
    if not args or args[0] in {"-h", "--help"}:
        choices = "\n  ".join(sorted(COMMANDS))
        print(f"Usage: python mongo/run.py COMMAND [OPTIONS]\n\nCommands:\n  {choices}")
        return 0

    command = args.pop(0)
    module = COMMANDS.get(command)
    if module is None:
        raise SystemExit(f"Unknown command {command!r}. Run with --help to list commands.")
    subprocess.run([sys.executable, "-m", module, *args], check=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
