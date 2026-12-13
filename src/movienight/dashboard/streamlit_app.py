"""Streamlit analytics dashboard backed by MongoDB Gold collections."""
import pandas as pd
import plotly.express as px
import streamlit as st
from pymongo.errors import PyMongoError

from movienight.db import get_db
from movienight.queries.m7_personalized_recommendations import user_recommendations


st.set_page_config(
    page_title="MovieNight Analytics",
    page_icon="🍿",
    layout="wide",
)


@st.cache_data(ttl=60, show_spinner=False)
def load_gold_data():
    """Read dashboard datasets from MongoDB; cached briefly to reduce repeat reads."""
    db = get_db()
    return {
        "counts": {
            name: db[name].estimated_document_count()
            for name in ("movies", "ratings", "tags", "users", "recommendations")
        },
        "genres": list(
            db.gold_genre_stats.find(
                {},
                {
                    "_id": 0,
                    "genre": 1,
                    "ratingCount": 1,
                    "avgRating": 1,
                    "ratingVolumeRank": 1,
                    "averageRatingRank": 1,
                },
            ).sort("ratingVolumeRank", 1)
        ),
        "decades": list(
            db.gold_decade_trends.find(
                {},
                {
                    "_id": 0,
                    "genre": 1,
                    "decade": 1,
                    "movieCount": 1,
                    "totalRatings": 1,
                    "avgRating": 1,
                    "avgRatingsPerMovie": 1,
                },
            ).sort([("genre", 1), ("decade", 1)]).limit(1_000)
        ),
        "popularMovies": list(
            db.gold_popularity_vs_rating.find(
                {"popularityRank": {"$lte": 10}},
                {
                    "_id": 0,
                    "movieId": 1,
                    "title": 1,
                    "year": 1,
                    "ratingCount": 1,
                    "avgRating": 1,
                    "popularityRank": 1,
                },
            ).sort("popularityRank", 1).limit(10)
        ),
        "topMoviesByGenre": list(
            db.gold_top10_by_genre.find(
                {},
                {
                    "_id": 0,
                    "genre": 1,
                    "rank": 1,
                    "movieId": 1,
                    "title": 1,
                    "year": 1,
                    "ratingCount": 1,
                    "avgRating": 1,
                },
            ).sort([("genre", 1), ("rank", 1)]).limit(200)
        ),
        "tags": list(
            db.gold_tag_frequency.find(
                {},
                {"_id": 0, "tag": 1, "uses": 1, "distinctMovies": 1, "rank": 1},
            ).sort("rank", 1).limit(15)
        ),
        "als": db.gold_als_evaluation.find_one(
            {},
            {
                "_id": 0,
                "model": 1,
                "rank": 1,
                "maxIter": 1,
                "regParam": 1,
                "alsRmse": 1,
                "baselineRmse": 1,
                "validationCount": 1,
                "alsBetterThanBaseline": 1,
                "computedAt": 1,
            },
            sort=[("computedAt", -1)],
        ),
    }


@st.cache_data(ttl=60, show_spinner=False)
def load_recommendations(user_id):
    """Read a user's ALS list and fill any missing slots from popularity."""
    recommendation, items = user_recommendations(int(user_id))
    if not items:
        return recommendation
    return {
        **(recommendation or {}),
        "items": items,
    }


def render_bar_chart(frame, *, x, y, title, x_title, horizontal=True):
    if frame.empty:
        st.info("No Gold data is available for this chart yet.")
        return

    fig = px.bar(
        frame,
        x=x,
        y=y,
        orientation="h" if horizontal else "v",
        title=title,
        color_discrete_sequence=["#cf762e"],
    )
    fig.update_layout(
        height=max(330, 28 * len(frame) + 110),
        margin={"l": 12, "r": 28, "t": 74, "b": 50},
        xaxis_title=x_title,
        yaxis_title=None,
        showlegend=False,
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
    )
    fig.update_xaxes(showticklabels=True, showgrid=True, automargin=True)
    fig.update_yaxes(showticklabels=True, automargin=True)
    if horizontal:
        fig.update_yaxes(autorange="reversed")
        fig.update_traces(texttemplate="%{x:,.0f}", textposition="outside", cliponaxis=False)
    else:
        fig.update_traces(texttemplate="%{y:,.0f}", textposition="outside", cliponaxis=False)
    st.plotly_chart(fig, use_container_width=True)


def render_analytics(data):
    genres = data["genres"]
    genre_frame = pd.DataFrame(genres)
    if not genre_frame.empty:
        genre_frame = genre_frame.sort_values("ratingCount", ascending=False).head(12)
        leader = genre_frame.iloc[0]
        genre_title = (
            f"{leader['genre']} leads rating volume with "
            f"{leader['ratingCount']:,} ratings"
        )
    else:
        genre_title = "Rating volume by genre"

    decades = data["decades"]
    available_genres = sorted({row["genre"] for row in decades if row.get("genre")})
    selected_genre = st.selectbox(
        "Filter decade trends by genre",
        ["All genres", *available_genres],
        key="decade_genre_filter",
    )
    filtered_decades = [
        row for row in decades
        if selected_genre == "All genres" or row.get("genre") == selected_genre
    ]
    if selected_genre == "All genres":
        totals = {}
        for row in filtered_decades:
            totals[row["decade"]] = totals.get(row["decade"], 0) + row["totalRatings"]
        decade_rows = [
            {"decade": decade, "totalRatings": total}
            for decade, total in sorted(totals.items())
        ]
        decade_title_suffix = "across genre assignments"
    else:
        decade_rows = [
            {"decade": row["decade"], "totalRatings": row["totalRatings"]}
            for row in filtered_decades
        ]
        decade_title_suffix = f"for {selected_genre}"
    if decade_rows:
        peak_decade = max(decade_rows, key=lambda row: row["totalRatings"])
        decade_title = (
            f"The {peak_decade['decade']}s lead rating volume {decade_title_suffix}"
        )
    else:
        decade_title = f"Rating volume by decade {decade_title_suffix}"

    popular_movies = data["popularMovies"]
    if popular_movies:
        popular_leader = popular_movies[0]
        movie_title = popular_leader.get("title") or f"Movie {popular_leader['movieId']}"
        movie_chart_title = (
            f"{movie_title} leads the catalogue with "
            f"{popular_leader['ratingCount']:,} ratings"
        )
    else:
        movie_chart_title = "Most-rated movies"

    tags = data["tags"]
    if tags:
        tag_chart_title = f"‘{tags[0]['tag']}’ is the most-used tag ({tags[0]['uses']:,} uses)"
    else:
        tag_chart_title = "Most-used movie tags"

    left, right = st.columns(2)
    with left:
        render_bar_chart(
            genre_frame,
            x="ratingCount",
            y="genre",
            title=genre_title,
            x_title="Number of ratings",
        )
    with right:
        decade_frame = pd.DataFrame(decade_rows)
        if not decade_frame.empty:
            decade_frame["decadeLabel"] = decade_frame["decade"].map(lambda year: f"{year}s")
        render_bar_chart(
            decade_frame,
            x="totalRatings",
            y="decadeLabel",
            title=decade_title,
            x_title="Number of ratings",
        )

    left, right = st.columns(2)
    with left:
        render_bar_chart(
            pd.DataFrame(popular_movies),
            x="ratingCount",
            y="title",
            title=movie_chart_title,
            x_title="Number of ratings",
        )
    with right:
        render_bar_chart(
            pd.DataFrame(tags),
            x="uses",
            y="tag",
            title=tag_chart_title,
            x_title="Number of tag uses",
        )

    st.subheader("Highest-rated movies by genre")
    top_movies = data["topMoviesByGenre"]
    if selected_genre != "All genres":
        top_movies = [row for row in top_movies if row.get("genre") == selected_genre]
    if top_movies:
        st.dataframe(
            pd.DataFrame(top_movies)[
                ["genre", "rank", "title", "year", "avgRating", "ratingCount"]
            ],
            hide_index=True,
            use_container_width=True,
        )
    else:
        st.info("No top-movie rows are available for this selection yet.")


def render_recommendations():
    user_id = st.number_input("Recommendation user ID", min_value=1, value=1, step=1)
    try:
        recommendation = load_recommendations(user_id)
    except PyMongoError:
        st.error("Could not read the selected user's recommendations from MongoDB.")
        return

    if not recommendation or not recommendation.get("items"):
        st.info("No recommendations are available for this user yet.")
        return

    generated_at = recommendation.get("generatedAt")
    st.caption(
        f"{recommendation.get('modelVersion', 'ALS')} · "
        f"generated {generated_at or 'not stored'} · "
        "popularity fallback fills missing ALS slots"
    )
    st.dataframe(
        pd.DataFrame(recommendation["items"]),
        hide_index=True,
        use_container_width=True,
    )


st.title("MovieNight analytics")
st.caption("Interactive charts read Spark Gold collections directly from MongoDB.")

if st.sidebar.button("Refresh MongoDB data"):
    st.cache_data.clear()
    st.rerun()

try:
    dashboard_data = load_gold_data()
except PyMongoError:
    st.error("MongoDB is unavailable. Start the database and check MONGO_URI in .env.")
    st.stop()

count_columns = st.columns(5)
for column, label, key in zip(
    count_columns,
    ("Movies", "Ratings", "Tags", "Users", "Recommendation lists"),
    ("movies", "ratings", "tags", "users", "recommendations"),
):
    column.metric(label, f"{dashboard_data['counts'][key]:,}")

st.header("What viewers rate and tag")
render_analytics(dashboard_data)

left, right = st.columns(2)
with left:
    st.subheader("ALS model evaluation")
    evaluation = dashboard_data["als"]
    if not evaluation:
        st.info("No ALS evaluation has been saved yet.")
    else:
        metrics = st.columns(3)
        metrics[0].metric("ALS RMSE", f"{evaluation['alsRmse']:.4f}")
        metrics[1].metric("Global-average RMSE", f"{evaluation['baselineRmse']:.4f}")
        metrics[2].metric("Validation ratings", f"{evaluation['validationCount']:,}")
        if evaluation.get("alsBetterThanBaseline"):
            st.success("ALS improves on the global-average baseline.")
        else:
            st.warning("ALS does not improve on the global-average baseline.")
with right:
    st.subheader("Recommendations for a user")
    render_recommendations()
