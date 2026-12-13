const GENRES = [
  "Action", "Adventure", "Animation", "Children", "Comedy", "Crime", "Documentary",
  "Drama", "Fantasy", "Film-Noir", "Horror", "IMAX", "Musical", "Mystery",
  "Romance", "Sci-Fi", "Thriller", "War", "Western", "(no genres listed)"
];
const STATUSES = ["planned", "watching", "watched"];
const querySelect = document.getElementById("querySelect");
const queryFields = document.getElementById("queryFields");
const queryDescription = document.getElementById("queryDescription");
const queryWarning = document.getElementById("queryWarning");
const runQueryButton = document.getElementById("runQueryButton");
const jobLog = document.getElementById("jobLog");
const sparkError = document.getElementById("sparkError");
const sparkWrites = document.getElementById("sparkWrites");
const sparkOutputLabel = document.getElementById("sparkOutputLabel");
const queryOutput = document.getElementById("queryOutput");
const queryMessage = document.getElementById("queryMessage");
const queryTableWrap = document.getElementById("queryTableWrap");
const themeToggle = document.getElementById("themeToggle");
let currentJobId = null;
let jobBusy = false;
let analyticsCache = null;

function applyTheme(theme) {
  document.documentElement.dataset.theme = theme;
  themeToggle.textContent = theme === "light" ? "Dark mode" : "Light mode";
  if (analyticsCache) renderAnalytics(analyticsCache);
}

let savedTheme = null;
try {
  savedTheme = localStorage.getItem("movienight-theme");
} catch (error) {
  console.warn("Could not read the saved dashboard theme:", error);
}
applyTheme(savedTheme === "light" ? "light" : "dark");

themeToggle.addEventListener("click", () => {
  const theme = document.documentElement.dataset.theme === "light" ? "dark" : "light";
  applyTheme(theme);
  try {
    localStorage.setItem("movienight-theme", theme);
  } catch (error) {
    console.warn("Could not save the dashboard theme:", error);
  }
});

const QUERY_INFO = {
  m1: {
    description: "Search the catalog by title, genre, year, and minimum rating count.",
    fields: [
      { name: "title", label: "Title contains", type: "text", full: true },
      { name: "genres", label: "Genres (Ctrl/Cmd-click for several)", type: "multiselect", options: GENRES, full: true },
      { name: "any_genre", label: "Match any selected genre", type: "checkbox" },
      { name: "prefix", label: "Title starts with", type: "checkbox" },
      { name: "year", label: "Exact year", type: "number", min: 1870, max: 2100 },
      { name: "year_from", label: "From year", type: "number", min: 1870, max: 2100 },
      { name: "year_to", label: "To year", type: "number", min: 1870, max: 2100 },
      { name: "min_ratings", label: "Minimum rating count", type: "number", min: 0, default: 0 },
      { name: "sort", label: "Sort by", type: "select", options: ["relevance", "rating", "popularity", "year", "title"], default: "relevance" },
      { name: "limit", label: "Results", type: "number", min: 1, max: 100, default: 20 },
      { name: "skip", label: "Skip", type: "number", min: 0, default: 0 }
    ]
  },
  m2: {
    description: "Rank movies by number of ratings.",
    fields: [
      { name: "limit", label: "Results", type: "number", min: 1, max: 100, default: 20 },
      { name: "skip", label: "Skip", type: "number", min: 0, default: 0 }
    ]
  },
  m3: {
    description: "Find the highest-rated movies, optionally filtered by genre and release year.",
    fields: [
      { name: "min_ratings", label: "Minimum rating count", type: "number", min: 0, default: 500 },
      { name: "genre", label: "Genre", type: "select", options: ["", ...GENRES], default: "" },
      { name: "year_from", label: "From year", type: "number", min: 1870, max: 2100 },
      { name: "year_to", label: "To year", type: "number", min: 1870, max: 2100 },
      { name: "limit", label: "Results", type: "number", min: 1, max: 100, default: 20 }
    ]
  },
  m4: {
    description: "Calculate the average rating and total rating count for one movie.",
    fields: [{ name: "movie_id", label: "Movie ID", type: "number", min: 1, required: true }]
  },
  m5: {
    description: "Calculate rating-weighted average rating by genre.",
    fields: []
  },
  m6: {
    description: "Browse a user's ratings and sort or filter their history.",
    fields: [
      { name: "user_id", label: "User ID", type: "number", min: 1, required: true },
      { name: "sort", label: "Sort by", type: "select", options: ["recent", "oldest", "rating"], default: "recent" },
      { name: "min_rating", label: "Minimum rating", type: "number", min: 0.5, max: 5, step: 0.5 },
      { name: "limit", label: "Results", type: "number", min: 1, max: 200, default: 20 },
      { name: "skip", label: "Skip", type: "number", min: 0, default: 0 }
    ]
  },
  m7: {
    description: "Display recommendations already generated for a user by the ALS job.",
    fields: [
      { name: "user_id", label: "User ID", type: "number", min: 1, required: true },
      { name: "limit", label: "Recommendations", type: "number", min: 1, max: 10, default: 10 }
    ]
  },
  m8: {
    description: "List, add, update, or remove a user's watchlist items.",
    fields: []
  }
};

function makeElement(tag, className, text) {
  const element = document.createElement(tag);
  if (className) element.className = className;
  if (text !== undefined) element.textContent = text;
  return element;
}

function makeField(definition) {
  const wrapper = makeElement("div", `form-field${definition.full ? " full-width" : ""}`);
  if (definition.type === "checkbox") {
    const label = makeElement("label", "check-field");
    const input = document.createElement("input");
    input.type = "checkbox";
    input.dataset.field = definition.name;
    label.append(input, document.createTextNode(definition.label));
    wrapper.append(label);
    return wrapper;
  }

  const label = makeElement("label", "field-label", definition.label);
  let input;
  if (definition.type === "select" || definition.type === "multiselect") {
    input = document.createElement("select");
    input.multiple = definition.type === "multiselect";
    for (const optionValue of definition.options) {
      const option = document.createElement("option");
      option.value = optionValue;
      option.textContent = optionValue || "Any";
      if (optionValue === definition.default) option.selected = true;
      input.append(option);
    }
  } else {
    input = document.createElement("input");
    input.type = definition.type;
    if (definition.min !== undefined) input.min = String(definition.min);
    if (definition.max !== undefined) input.max = String(definition.max);
    if (definition.step !== undefined) input.step = String(definition.step);
    if (definition.default !== undefined) input.value = String(definition.default);
    if (definition.required) input.required = true;
    if (definition.type === "number") input.placeholder = "—";
  }
  input.dataset.field = definition.name;
  label.append(input);
  wrapper.append(label);
  return wrapper;
}

function queryFieldDefinitions(name) {
  if (name !== "m8") return QUERY_INFO[name].fields;
  const action = queryFields.querySelector('[data-field="action"]')?.value || "list";
  const fields = [
    { name: "action", label: "Watchlist action", type: "select", options: ["list", "add", "update", "remove"], default: action },
    { name: "user_id", label: "User ID", type: "number", min: 1, required: true }
  ];
  if (action !== "list") fields.push({ name: "movie_id", label: "Movie ID", type: "number", min: 1, required: true });
  if (action === "list") fields.push({ name: "status", label: "Status filter", type: "select", options: ["", ...STATUSES], default: "" });
  if (action === "add" || action === "update") {
    fields.push(
      { name: "status", label: "Set status", type: "select", options: ["", ...STATUSES], default: "" },
      { name: "priority", label: "Priority (1–5)", type: "number", min: 1, max: 5 },
      { name: "note", label: "Note", type: "text", full: true }
    );
    if (action === "update") fields.push({ name: "clear_note", label: "Clear existing note", type: "checkbox" });
  }
  return fields;
}

function renderQueryForm() {
  const name = querySelect.value;
  const definition = QUERY_INFO[name];
  const actionBefore = queryFields.querySelector('[data-field="action"]')?.value;
  queryDescription.textContent = definition.description;
  queryFields.replaceChildren(...queryFieldDefinitions(name).map(makeField));
  if (name === "m8") {
    const action = queryFields.querySelector('[data-field="action"]');
    if (actionBefore && [...action.options].some(option => option.value === actionBefore)) action.value = actionBefore;
    action.addEventListener("change", renderQueryForm);
  }
  queryWarning.textContent = name === "m8"
    ? "Add, update, and remove modify the selected user's watchlist."
    : "";
}

function readQueryParams() {
  const params = {};
  for (const input of queryFields.querySelectorAll("[data-field]")) {
    if (input.type === "checkbox") params[input.dataset.field] = input.checked;
    else if (input.multiple) params[input.dataset.field] = [...input.selectedOptions].map(option => option.value);
    else params[input.dataset.field] = input.value;
  }
  return params;
}

function formatNumber(value) {
  if (value === null || value === undefined || value === "") return "—";
  return new Intl.NumberFormat("en-US", { maximumFractionDigits: 2 }).format(value);
}

function showNotice(elementId, message) {
  const element = document.getElementById(elementId);
  element.textContent = message || "";
  element.classList.toggle("hidden", !message);
}

function setConnectionStatus(status, label) {
  const element = document.getElementById("connectionStatus");
  element.className = `status-chip ${status}`;
  element.replaceChildren(makeElement("span", "status-dot"), document.createTextNode(label));
}

async function fetchJson(path, options = {}) {
  const response = await fetch(path, options);
  const payload = await response.json();
  if (!response.ok) throw new Error(payload.error || `Request failed (${response.status}).`);
  return payload;
}

async function refreshOverview() {
  try {
    const data = await fetchJson("/api/overview");
    const labels = [
      ["movies", "Movies", "Catalog records"],
      ["ratings", "Ratings", "User feedback"],
      ["tags", "Tags", "Community labels"],
      ["users", "Users", "Registered profiles"],
      ["watchlists", "Watchlists", "Saved movie picks"],
      ["recommendations", "Recommendations", "ALS user lists"]
    ];
    const grid = document.getElementById("metricGrid");
    grid.replaceChildren(...labels.map(([key, title, caption]) => {
      const card = makeElement("article", "metric-card");
      card.append(
        makeElement("span", "", title),
        makeElement("strong", "", formatNumber(data.counts[key])),
        makeElement("small", "", caption)
      );
      return card;
    }));
    const silverBadges = document.getElementById("silverBadges");
    silverBadges.replaceChildren(...Object.entries(data.silver).map(([name, ready]) => {
      return makeElement("span", `badge ${ready ? "badge-ok" : "badge-missing"}`, `${name}: ${ready ? "ready" : "missing"}`);
    }));
    document.getElementById("lastUpdated").textContent = `Updated ${new Date(data.updatedAt).toLocaleTimeString()}`;
    setConnectionStatus("success", "MongoDB connected");
    showNotice("overviewError", "");
  } catch (error) {
    setConnectionStatus("error", "MongoDB unavailable");
    showNotice("overviewError", error.message);
  }
}

function renderBars(containerId, items, labelFor, valueFor, formatter = formatNumber, axisTitle = "Count") {
  const container = document.getElementById(containerId);
  if (!items.length) {
    container.replaceChildren(makeElement("div", "empty-state", "Run the matching Spark job to populate this chart."));
    return;
  }
  if (!window.Plotly) {
    renderBarFallback(container, items, labelFor, valueFor, formatter);
    return;
  }
  const labels = items.map(labelFor);
  const values = items.map(item => Number(valueFor(item)) || 0);
  const theme = getComputedStyle(document.documentElement);
  const trace = {
    type: "bar",
    orientation: "h",
    x: values,
    y: labels,
    text: values.map(formatter),
    textposition: "auto",
    textfont: { color: "#10141d", size: 10 },
    marker: { color: theme.getPropertyValue("--chart-bar").trim() },
    hovertemplate: "%{y}<br>%{x}<extra></extra>"
  };
  const layout = {
    height: Math.max(190, items.length * 26 + 24),
    margin: { l: 4, r: 10, t: 6, b: 34 },
    paper_bgcolor: "rgba(0, 0, 0, 0)",
    plot_bgcolor: "rgba(0, 0, 0, 0)",
    font: { color: theme.getPropertyValue("--chart-text").trim(), family: "Inter, 'Segoe UI', sans-serif", size: 10 },
    xaxis: {
      title: { text: axisTitle, standoff: 8 },
      showgrid: true,
      gridcolor: theme.getPropertyValue("--chart-grid").trim(),
      zeroline: false,
      showticklabels: true,
      automargin: true
    },
    yaxis: { autorange: "reversed", automargin: true, tickfont: { size: 10 } },
    bargap: 0.35
  };
  Plotly.newPlot(container, [trace], layout, { displayModeBar: false, responsive: true });
}

function renderBarFallback(container, items, labelFor, valueFor, formatter = formatNumber) {
  const values = items.map(item => Number(valueFor(item)) || 0);
  const maximum = Math.max(...values, 1);
  container.replaceChildren(...items.map((item, index) => {
    const row = makeElement("div", "bar-row");
    const label = makeElement("span", "bar-label", labelFor(item));
    label.title = label.textContent;
    const track = makeElement("div", "bar-track");
    const fill = makeElement("div", "bar-fill");
    fill.style.width = `${Math.max(1.5, values[index] / maximum * 100)}%`;
    track.append(fill);
    row.append(label, track, makeElement("span", "bar-value", formatter(values[index])));
    return row;
  }));
}

function renderGenreFilter(genres) {
  const select = document.getElementById("genreFilter");
  const previous = select.value;
  const options = [new Option("All genres", ""), ...genres.map(item => new Option(item.genre, item.genre))];
  select.replaceChildren(...options);
  if (options.some(option => option.value === previous)) select.value = previous;
  else if (genres.some(item => item.genre === "Drama")) select.value = "Drama";
}

function renderTopGenreMovies(data) {
  const selected = document.getElementById("genreFilter").value;
  const rows = selected
    ? data.filter(row => row.genre === selected)
    : data.slice(0, 30);
  const body = document.getElementById("topMoviesTable");
  if (!rows.length) {
    body.replaceChildren(makeElement("tr", "", ""));
    const cell = makeElement("td", "empty-cell", "No Gold results yet. Run S4.");
    cell.colSpan = 6;
    body.firstElementChild.append(cell);
    return;
  }
  body.replaceChildren(...rows.slice(0, 30).map(row => {
    const tr = document.createElement("tr");
    const values = [
      row.genre,
      row.rank,
      row.title || `Movie ${row.movieId}`,
      row.year || "—",
      row.avgRating ?? "—",
      formatNumber(row.ratingCount)
    ];
    for (const value of values) tr.append(makeElement("td", "", String(value)));
    return tr;
  }));
}

function renderAls(result) {
  const summary = document.getElementById("alsSummary");
  if (!result) {
    summary.replaceChildren(makeElement("p", "empty-cell", "Run S6 to see the latest model metrics."));
    return;
  }
  const rows = [
    ["Model", result.model || "ALS"],
    ["Validation ratings", formatNumber(result.validationCount)],
    ["ALS RMSE", result.alsRmse],
    ["Baseline RMSE", result.baselineRmse],
    ["Computed", result.computedAt ? new Date(result.computedAt).toLocaleString() : "—"]
  ];
  summary.replaceChildren(...rows.map(([label, value]) => {
    const line = makeElement("div", "model-value");
    line.append(makeElement("span", "", label), makeElement("strong", "", String(value ?? "—")));
    return line;
  }));
  const better = Boolean(result.alsBetterThanBaseline);
  summary.append(makeElement(
    "div",
    `model-result${better ? "" : " neutral"}`,
    better ? "ALS is better than the global-average baseline." : "ALS did not beat the baseline."
  ));
}

function setFindingTitle(id, text) {
  const heading = document.getElementById(id);
  if (heading) heading.textContent = text;
}

function renderAnalytics(data) {
  analyticsCache = data;
  renderGenreFilter(data.genres || []);
  const genres = (data.genres || []).slice(0, 12);
  const leadingGenre = genres.reduce(
    (leader, item) => !leader || item.ratingCount > leader.ratingCount ? item : leader,
    null
  );
  setFindingTitle(
    "genreFinding",
    leadingGenre
      ? `${leadingGenre.genre} leads rating volume with ${formatNumber(leadingGenre.ratingCount)} ratings`
      : "Rating volume by genre"
  );
  renderBars(
    "genreChart",
    genres,
    item => item.genre,
    item => item.ratingCount,
    formatNumber,
    "Number of ratings"
  );
  const selectedGenre = document.getElementById("genreFilter").value;
  let decades = (data.decades || []).filter(item => !selectedGenre || item.genre === selectedGenre);
  if (!selectedGenre) {
    const totals = new Map();
    for (const row of decades) totals.set(row.decade, (totals.get(row.decade) || 0) + row.totalRatings);
    decades = [...totals.entries()].map(([decade, totalRatings]) => ({ decade, totalRatings }))
      .sort((a, b) => a.decade - b.decade);
  }
  const peakDecade = decades.reduce(
    (leader, item) => !leader || item.totalRatings > leader.totalRatings ? item : leader,
    null
  );
  const selectedGenreName = selectedGenre || "all genre assignments";
  setFindingTitle(
    "decadeFinding",
    peakDecade
      ? `The ${peakDecade.decade}s lead rating volume for ${selectedGenreName}`
      : "Rating volume across decades"
  );
  renderBars(
    "decadeChart",
    decades,
    item => String(item.decade),
    item => item.totalRatings,
    formatNumber,
    "Number of ratings"
  );
  const popularMovies = data.popularMovies || [];
  const leadingMovie = popularMovies[0];
  const movieTitle = leadingMovie?.title || (leadingMovie ? `Movie ${leadingMovie.movieId}` : null);
  setFindingTitle(
    "movieFinding",
    leadingMovie
      ? `${movieTitle} leads with ${formatNumber(leadingMovie.ratingCount)} ratings`
      : "Most-rated movies"
  );
  renderBars(
    "movieChart",
    popularMovies,
    item => item.title || `Movie ${item.movieId}`,
    item => item.ratingCount,
    formatNumber,
    "Number of ratings"
  );
  const tags = (data.tags || []).slice(0, 12);
  setFindingTitle(
    "tagFinding",
    tags.length
      ? `“${tags[0].tag}” is the most-used tag (${formatNumber(tags[0].uses)} uses)`
      : "Most-used movie tags"
  );
  renderBars(
    "tagChart",
    tags,
    item => item.tag,
    item => item.uses,
    formatNumber,
    "Number of tag uses"
  );
  renderTopGenreMovies(data.topMoviesByGenre || []);
  renderAls(data.als);
}

async function refreshAnalytics() {
  try {
    const data = await fetchJson("/api/analytics");
    renderAnalytics(data);
    showNotice("analyticsError", "");
  } catch (error) {
    showNotice("analyticsError", error.message);
  }
}

function setBusy(isBusy) {
  jobBusy = isBusy;
  document.querySelectorAll("[data-spark]").forEach(button => { button.disabled = isBusy; });
  runQueryButton.disabled = isBusy;
}

function setJobStatus(status, label) {
  const element = document.getElementById("jobStatus");
  element.className = `status-chip ${status}`;
  element.replaceChildren(makeElement("span", "status-dot"), document.createTextNode(label));
}

function showJobLog(text, sparkLabel = "") {
  queryOutput.classList.add("hidden");
  sparkError.classList.add("hidden");
  sparkOutputLabel.textContent = sparkLabel;
  sparkOutputLabel.classList.toggle("hidden", !sparkLabel);
  jobLog.classList.remove("hidden");
  jobLog.textContent = text;
  jobLog.scrollTop = jobLog.scrollHeight;
}

function renderQueryOutput(job) {
  const table = job.table;
  const message = (job.logs || []).join("\n");
  const waiting = job.status === "queued" || job.status === "running";
  jobLog.classList.add("hidden");
  sparkError.classList.add("hidden");
  sparkOutputLabel.classList.add("hidden");
  queryOutput.classList.remove("hidden");
  queryMessage.textContent = message || (waiting ? "Running query…" : table ? "" : "No output.");
  queryMessage.classList.toggle("hidden", !queryMessage.textContent);
  queryTableWrap.classList.toggle("hidden", !table);
  if (!table) return;

  const headRow = makeElement("tr");
  table.columns.forEach(column => headRow.append(makeElement("th", "", column)));
  document.getElementById("queryTableHead").replaceChildren(headRow);
  const body = document.getElementById("queryTableBody");
  if (!table.rows.length) {
    const row = makeElement("tr");
    const cell = makeElement("td", "empty-cell", "No results.");
    cell.colSpan = table.columns.length;
    row.append(cell);
    body.replaceChildren(row);
    return;
  }
  body.replaceChildren(...table.rows.map(values => {
    const row = makeElement("tr");
    values.forEach(value => row.append(makeElement("td", "", value)));
    return row;
  }));
}

function renderJob(job) {
  currentJobId = job.id;
  const showWrites = job.kind === "spark" && job.status === "succeeded";
  sparkWrites.classList.toggle("hidden", !showWrites);
  if (showWrites) {
    const writes = job.writes;
    const items = Array.isArray(writes)
      ? writes.map(write => makeElement("li", "", `${write.output}: ${write.count.toLocaleString()} records`))
      : [makeElement("li", "", "Record counts unavailable. Restart the dashboard and rerun the job.")];
    document.getElementById("sparkWritesList").replaceChildren(
      ...(items.length ? items : [makeElement("li", "", "No record writes reported.")])
    );
  }
  document.getElementById("jobLabel").textContent = job.label;
  document.getElementById("jobMeta").textContent =
    `${job.status.toUpperCase()} · started ${job.startedAt ? new Date(job.startedAt).toLocaleTimeString() : "—"}`
    + (job.returnCode === null ? "" : ` · exit ${job.returnCode}`);
  if (job.kind === "spark" && job.status === "failed") {
    queryOutput.classList.add("hidden");
    jobLog.classList.add("hidden");
    sparkOutputLabel.classList.add("hidden");
    sparkError.classList.remove("hidden");
    document.getElementById("sparkErrorSummary").textContent = job.errorSummary;
    document.getElementById("sparkErrorDetails").textContent = (job.logs || []).join("\n");
  } else if (job.kind === "query" && job.status !== "failed") {
    renderQueryOutput(job);
  } else if (job.kind === "spark") {
    const finished = job.status === "succeeded";
    showJobLog(
      (job.displayLogs || job.logs || []).join("\n") || (finished ? "Job completed without printed output." : "Waiting for output…"),
      finished ? "Spark job result" : "Spark job output"
    );
  } else {
    showJobLog((job.logs || []).join("\n") || (job.status === "queued" ? "Waiting to start…" : "No output."));
  }
  const statusLabels = {
    queued: ["pending", "Queued"],
    running: ["running", "Running"],
    succeeded: ["success", "Succeeded"],
    failed: ["error", "Failed"]
  };
  const [className, label] = statusLabels[job.status] || ["idle", "Idle"];
  setJobStatus(className, label);
  if (job.status === "succeeded" || job.status === "failed") {
    setBusy(false);
    refreshRecentJobs();
    if (job.status === "succeeded") {
      refreshOverview();
      refreshAnalytics();
    }
  }
}

async function pollJob(jobId) {
  if (currentJobId !== jobId) return;
  try {
    const job = await fetchJson(`/api/jobs/${encodeURIComponent(jobId)}`);
    renderJob(job);
    if (job.status === "queued" || job.status === "running") {
      window.setTimeout(() => pollJob(jobId), 1000);
    }
  } catch (error) {
    setBusy(false);
    setJobStatus("error", "Status unavailable");
    showJobLog(error.message);
  }
}

async function startJob(kind, name, params = {}) {
  if (jobBusy) return;
  setBusy(true);
  sparkWrites.classList.add("hidden");
  setJobStatus("pending", "Starting");
  showJobLog("Submitting job…");
  document.getElementById("activity").scrollIntoView({ behavior: "smooth", block: "start" });
  try {
    const payload = await fetchJson("/api/jobs", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ kind, name, params })
    });
    renderJob(payload.job);
    if (payload.job.status === "queued" || payload.job.status === "running") pollJob(payload.job.id);
  } catch (error) {
    setBusy(false);
    setJobStatus("error", "Could not start");
    showJobLog(error.message);
  }
}

async function refreshRecentJobs() {
  try {
    const data = await fetchJson("/api/jobs");
    const container = document.getElementById("recentJobs");
    if (!data.jobs.length) {
      container.replaceChildren(makeElement("span", "muted small", "No jobs yet."));
      return;
    }
    container.replaceChildren(...data.jobs.map(job => {
      const button = makeElement(
        "button",
        `recent-job ${job.status}`,
        `${job.label} · ${job.status}`
      );
      button.type = "button";
      button.addEventListener("click", () => {
        renderJob(job);
        if (job.status === "queued" || job.status === "running") {
          setBusy(true);
          pollJob(job.id);
        }
      });
      return button;
    }));
  } catch {
    document.getElementById("recentJobs").replaceChildren(
      makeElement("span", "muted small", "Job history is unavailable.")
    );
  }
}

querySelect.addEventListener("change", renderQueryForm);
document.getElementById("genreFilter").addEventListener("change", () => {
  if (analyticsCache) renderAnalytics(analyticsCache);
});
document.getElementById("refreshButton").addEventListener("click", () => {
  refreshOverview();
  refreshAnalytics();
  refreshRecentJobs();
});
document.getElementById("clearLogButton").addEventListener("click", () => {
  sparkWrites.classList.add("hidden");
  showJobLog("Output view cleared. Job history is unchanged.");
});
runQueryButton.addEventListener("click", () => startJob("query", querySelect.value, readQueryParams()));
document.querySelectorAll("[data-spark]").forEach(button => {
  button.addEventListener("click", () => {
    if (button.dataset.spark === "silver" && !window.confirm(
      "Prepare Silver datasets? Existing Silver and quarantine outputs will be overwritten."
    )) return;
    const params = {};
    if (button.dataset.mode) params.mode = button.dataset.mode;
    if (button.dataset.mode === "saved_user") {
      params.user_id = document.getElementById("recommendUserId").value;
    }
    startJob("spark", button.dataset.spark, params);
  });
});

renderQueryForm();
refreshOverview();
refreshAnalytics();
refreshRecentJobs();
