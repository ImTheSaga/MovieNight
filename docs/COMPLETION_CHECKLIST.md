# Movie Night — Completion Audit and Checklist

Status updated: **6 December 2026**. Deadline: **14 December 2026, 23:59**.
Presentations: **15–17 December 2026**.

## Verified pipeline and evidence

- [x] Run bootstrap against the previously empty database
      `movienight_coldstart_20261206_1809`. All seven steps finished, including
      Silver preparation, S1–S6 and all-user recommendation generation. This used
      existing local dependencies, dataset and MongoDB service; it was not a
      fresh-clone test of all five setup commands.
- [x] Capture the [full run](evidence/cold-start-20261206.txt) and
      [collection counts and recommendation coverage](evidence/cold-start-counts-20261206.txt).
      The run used MongoDB Spark Connector 11.1.0.
- [x] Capture Silver counts and rejection reasons in the full run:

  | Dataset | Source | Silver | Quarantined |
  |---|---:|---:|---:|
  | Movies | 87,585 | 87,585 | 0 |
  | Ratings | 32,000,204 | 32,000,204 | 0 |
  | Tags | 2,000,049 | 2,000,043 | 6 |

  The six quarantined tags were duplicate user/movie/normalized-tag entries.
  Rejection-reason counts can overlap when a row has multiple problems.
- [x] Capture output for M1–M8, including a populated M8 list and write
      transcript, and a validator rejection in [evidence](evidence/). These
      scenario files predate the clean rebuild.
- [x] Capture an isolated, unhinted M1/M3/M6 before/after index study:
      [summary](evidence/index-study.txt) and [raw plans](evidence/index-study-raw.json).
      The older `explain.txt` and `explain-raw.txt` are forced-scan comparisons,
      not before/after measurements.
- [x] Capture the S2 baseline and broadcast-join plans and timings in
      [performance.txt](evidence/performance.txt). This measurement predates
      the clean rebuild.
- [x] Check the Streamlit dashboard against live Gold data: four populated
      charts, genre filtering of the decade chart and S4 table, ALS metrics,
      user 1's stored recommendations, and the no-recommendations state. The
      popularity fallback display still needs a live check. The admin
      dashboard's M1 query and genre filter were also exercised.

The clean database contained 87,585 movies, 32,000,204 ratings, 2,000,049 tags
and 200,948 users. All eight Gold collections were populated; watchlists were
empty. The dataset size and checksum evidence is in
[dataset-size.txt](evidence/dataset-size.txt).

ALS scored 6,395,463 validation ratings: RMSE **0.8241**, compared with
**1.0583** for the global-average baseline. All 200,948 users had a
recommendation document: 200,947 lists had 10 items and one had 6. The all-user
job considers the top 50 candidates before removing seen movies; the log
reports the underfilled list but does not establish that no other unseen
candidates exist. The recommendation code now filters rated movies and fills
short or missing lists from unseen popularity-ranked Gold candidates. This
change has not yet been rerun against the clean database, so persisted coverage
and cold-start behavior remain to be verified.
Spark logged an OpenBLAS load warning and Windows temporary-file cleanup errors;
the pipeline nevertheless finished successfully.

## Remaining work

### Recommendations and dashboard

- [ ] Rerun S6 and verify all persisted recommendations exclude rated movies,
      fill available slots to ten, and include fallback items for users without
      ALS factors. Capture updated counts and output.
- [ ] Fix the admin dashboard's stale empty-chart messages after refreshing
      from an initially empty Gold state; a full page reload currently clears
      them.

### Report and slides

No final report or slide deck was found in the workspace.

- [ ] Write the report's problem and dataset, architecture, data model,
      eight MongoDB scenarios and index study, six Spark answers, performance
      study, ALS extension, dashboard insights, limitations and contributions.
- [ ] Include the embed/reference justification, ESR explanation, Silver
      cleaning counts, measured index and performance comparisons, citations,
      and agreed contribution percentages.
- [ ] Prepare the 8–12-page report PDF and 10–12 presentation slides as a
      PDF; use the recorded results and identify older measurements as such.

### Packaging, rehearsal and submission

- [ ] Verify the five-command setup from a fresh clone or package, with the
      dataset downloaded. The isolated clean-database bootstrap alone does not
      verify this full setup path.
- [ ] Review the dependency export and refresh `requirements.txt` from
      `uv.lock` when appropriate; its dashboard dependencies are not fully
      pinned.
- [ ] Confirm raw MovieLens data, generated Silver/model files and local
      credentials are excluded from the submission. Check citations and the
      academic-integrity requirements.
- [ ] Rehearse a timed demo of an M1 query, a Spark job, the dashboard filter
      and ALS panel for the 12-minute presentation and 5-minute Q&A; ensure
      each member can explain the project.
- [ ] Submit the project, report PDF and slides PDF; retain a copy of the
      submitted package.

See [evidence/README.md](evidence/README.md) for reproduction commands and
[PROJECT_GUIDE.md](PROJECT_GUIDE.md) for presenter material.
