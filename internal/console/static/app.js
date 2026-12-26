// The console: a few views over the public API. Everything from the server is
// put on the page as text, never as markup.

import { begin, runView as startView } from "./run.js";

export const view = document.getElementById("view");
const notice = document.getElementById("notice");
const tabs = document.getElementById("tabs");
const signOut = document.getElementById("out");
const projectChip = document.getElementById("project");

const DONE = ["succeeded", "failed", "dead"];
// The key stays with this tab and goes away with it.
let key = sessionStorage.getItem("millrace.key") || "";
let me = null;
// Each view runs under a token: a newer view ends the older one's updates.
let latest = 0;
export const current = () => latest;

function fill(el, attrs, children) {
  for (const [name, value] of Object.entries(attrs || {})) {
    if (value === undefined || value === null || value === false) continue;
    if (name.startsWith("on")) el.addEventListener(name.slice(2), value);
    else el.setAttribute(name, value === true ? "" : value);
  }
  el.append(...children.flat(Infinity).filter((c) => c !== undefined && c !== null && c !== false));
  return el;
}

export const h = (tag, attrs, ...children) => fill(document.createElement(tag), attrs, children);
const svg = (tag, attrs, ...children) => fill(document.createElementNS("http://www.w3.org/2000/svg", tag), attrs, children);

class Refused extends Error {
  constructor(status, message) {
    super(message);
    this.status = status;
  }
}

export async function api(path, options = {}) {
  const response = await fetch(path, {
    ...options,
    headers: { Authorization: "Bearer " + key, ...(options.headers || {}) },
  });
  if (response.status === 204) return null;
  const body = await response.json().catch(() => ({}));
  if (!response.ok) {
    if (response.status === 401) leave("That key is not accepted.");
    throw new Refused(response.status, [body.title, body.detail].filter(Boolean).join(": ") || response.statusText);
  }
  return body;
}

export function say(text) {
  notice.textContent = text || "";
  notice.hidden = !text;
}

// every runs load now and again after ms for as long as the view stays and the
// load asks for more by returning true.
function every(ms, token, load) {
  const tick = async () => {
    if (token !== latest) return;
    let again = true;
    if (!document.hidden) {
      try {
        again = await load();
        say("");
      } catch (e) {
        if (token !== latest) return;
        say(e.message);
        again = !(e instanceof Refused && [401, 403, 404].includes(e.status));
      }
    }
    if (again && token === latest) setTimeout(tick, ms);
  };
  return tick();
}

export const short = (id) => id.slice(0, 8);
export const can = (scope) => me?.key.scopes.includes(scope);

function ago(time) {
  const s = Math.max(0, (Date.now() - new Date(time)) / 1000);
  if (s < 60) return `${Math.floor(s)} s ago`;
  if (s < 3600) return `${Math.floor(s / 60)} min ago`;
  if (s < 86400) return `${Math.floor(s / 3600)} h ago`;
  return new Date(time).toISOString().slice(0, 10);
}

function span(from, to) {
  if (!from) return "";
  const ms = Math.max(0, (to ? new Date(to) : new Date()) - new Date(from));
  if (ms < 1000) return `${Math.round(ms)} ms`;
  if (ms < 60000) return `${(ms / 1000).toFixed(1)} s`;
  return `${Math.floor(ms / 60000)} min ${Math.round((ms % 60000) / 1000)} s`;
}

export function size(bytes) {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1 << 20) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / (1 << 20)).toFixed(1)} MB`;
}

const row = (columns, cells, attrs) => h("tr", attrs, cells.map((c, i) => h("td", { "data-label": columns[i] }, c)));
const head = (columns) => h("thead", {}, h("tr", {}, columns.map((c) => h("th", {}, c))));
const UUID = /[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/;
// brief shows a long id by its first letters, with all of it on hover.
const brief = (text) => (UUID.test(text) ? h("span", { title: text }, text.replace(UUID, short(text.match(UUID)[0]))) : text);

const badge = (state) => h("span", { class: `state ${state}` }, state);
const empty = (text) => h("p", { class: "empty" }, text);

// keep replaces the children of el only when they changed, so that a refresh
// does not take away a selection, a scroll position or a half loaded picture.
function keep(el, signature, build) {
  if (el.dataset.signature === signature) return;
  el.dataset.signature = signature;
  el.replaceChildren(...[build()].flat(Infinity).filter(Boolean));
}

// ---- jobs ----

function jobsView(token, id) {
  const state = h("select", { "aria-label": "State" },
    ["", "queued", "running", "succeeded", "failed", "dead"].map((s) => h("option", { value: s }, s || "every state")));
  state.value = sessionStorage.getItem("millrace.state") || "";
  const list = h("ul", { class: "jobs" });
  const detail = h("article", { class: "panel detail" }, empty("Choose a job to see its log and files."));
  view.replaceChildren(h("div", { class: id ? "split picked" : "split" },
    h("section", { class: "panel list", "aria-label": "Jobs" },
      h("div", { class: "bar" }, h("h1", {}, "Jobs"), state), list),
    detail));

  const load = async () => {
    const wanted = state.value;
    const { jobs } = await api(`/v1/jobs?limit=60&state=${wanted}`);
    if (token !== latest) return false;
    keep(list, JSON.stringify([jobs.map((j) => [j.id, j.state, j.attempts]), Math.floor(Date.now() / 10000), id]), () =>
      jobs.length
        ? jobs.map((j) => h("li", {},
            h("a", { href: `#jobs/${j.id}`, "aria-current": j.id === id ? "true" : null },
              h("span", { class: `dot ${j.state}`, "aria-hidden": "true" }),
              h("span", { class: "what" }, h("b", {}, j.tool), h("small", {}, j.step ? `step ${j.step}` : short(j.id))),
              h("span", { class: "when" }, h("span", {}, j.state), h("small", {}, ago(j.created_at))))))
        : h("li", {}, empty(wanted ? `No ${wanted} jobs.` : "No jobs yet. Run a tool under Tools, or send one with millctl, the API or an agent.")));
    return true;
  };
  state.addEventListener("change", () => {
    sessionStorage.setItem("millrace.state", state.value);
    load().catch((e) => say(e.message));
  });
  every(2000, token, load);
  if (id) jobDetail(token, id, detail);
}

function jobDetail(token, id, into) {
  const head = h("div", {});
  const meter = h("div", {});
  const facts = h("dl", {});
  const files = h("div", { class: "files" });
  const again = h("div", {});
  const log = h("pre", { class: "log", tabindex: "0", "aria-label": "Log" });
  into.replaceChildren(h("a", { class: "back", href: "#jobs" }, "← All jobs"), head, meter, files, again,
    h("h2", {}, "Log"), log, facts);
  let after = 0;
  let lines = 0;

  every(1000, token, async () => {
    const job = await api(`/v1/jobs/${encodeURIComponent(id)}`);
    const got = await api(`/v1/jobs/${encodeURIComponent(id)}/log?after=${after}`);
    if (token !== latest) return false;
    const done = DONE.includes(job.state);

    const following = log.scrollHeight - log.scrollTop - log.clientHeight < 40;
    for (const line of got.lines) {
      if (lines++ === 0) log.replaceChildren();
      log.append(h("span", { class: line.text.startsWith("· ") ? "own" : null }, line.text + "\n"));
      after = line.id;
    }
    if (lines === 0) keep(log, "empty:" + job.state, () => (done ? "The job wrote nothing." : "Nothing yet."));
    if (following) log.scrollTop = log.scrollHeight;

    keep(head, JSON.stringify([job.state, job.attempts, job.waiting_for]), () => [
      h("div", { class: "bar" }, h("h1", {}, job.tool), badge(job.state)),
      job.waiting_for && h("p", { class: "muted" }, `Waiting for ${job.waiting_for}.`),
      job.error && h("p", { class: "error" }, h("b", {}, job.error_kind), " ", job.error),
    ]);

    const percent = done ? 100 : got.progress;
    // The bar is kept, so that it grows rather than starts anew at each look.
    if (!meter.firstChild) {
      meter.append(h("div", { role: "progressbar", "aria-label": "Progress", "aria-valuemin": "0", "aria-valuemax": "100" },
        h("i", {})), h("div", {}));
    }
    const [bar, times] = meter.children;
    bar.className = `meter ${job.state}${job.state === "running" && !percent ? " unknown" : ""}`;
    bar.setAttribute("aria-valuenow", percent);
    bar.firstChild.style.width = `${job.state === "queued" ? 0 : percent}%`; // the policy allows no style attribute
    keep(times, JSON.stringify([job.state, job.attempts, done ? 0 : Date.now()]), () => [
      h("ol", { class: "when-line" },
        h("li", {}, h("small", {}, "waited"), span(job.created_at, job.started_at || job.finished_at)),
        h("li", {}, h("small", {}, done ? "ran" : "running for"), span(job.started_at, job.finished_at) || "–"),
        h("li", {}, h("small", {}, "attempt"), `${job.attempts} of ${job.max_attempts}`)),
    ]);

    keep(files, JSON.stringify([job.state, (job.outputs || []).map((o) => o.name)]), () =>
      (job.outputs || []).map(output));

    keep(again, JSON.stringify([done]), () => done && !job.run && can("submit")
      && repeat("tool", job.tool, job.id, job));

    keep(facts, JSON.stringify([job.state, job.worker, job.attempts]), () => [
      fact("Job", job.id), fact("Parameters", h("code", {}, JSON.stringify(job.params ?? {}))),
      job.result && fact("Result", h("code", {}, JSON.stringify(job.result))),
      job.run && fact("Run", h("a", { href: `#runs/${job.run}` }, `${short(job.run)}, step ${job.step}`)),
      job.cached_from && fact("Cache", h("a", { href: `#jobs/${job.cached_from}` }, `from job ${short(job.cached_from)}`)),
      job.worker && fact("Worker", job.worker),
      fact("Created", new Date(job.created_at).toLocaleString()),
    ]);
    return !done;
  });
}

export const fact = (name, value) => [h("dt", {}, name), h("dd", {}, value)];

// repeat offers to start a finished job or run again with the same files, as
// it was or with changes.
function repeat(kind, name, id, was) {
  return h("div", { class: "actions" },
    h("button", { type: "button", onclick: async (e) => {
      e.target.disabled = true;
      try {
        await begin(kind, name, was.params, was.inputs);
      } catch (error) {
        say(error.message);
        e.target.disabled = false;
      }
    } }, "Run again"),
    h("a", { class: "button", href: `#${kind}s/${name}/${id}` }, "Change and run"));
}

// output shows a file a job made: a picture as itself, text as its first
// lines, anything else as a link.
function output(o) {
  const link = o.url && h("a", { href: o.url, download: o.name, rel: "noreferrer" }, `Download ${o.name}`);
  let preview = null;
  if (o.url && o.type.startsWith("image/")) {
    preview = h("img", { src: o.url, alt: o.name });
  } else if (o.url && (o.type.startsWith("text/") || o.type.startsWith("application/json"))) {
    preview = h("pre", { class: "text", tabindex: "0", "aria-label": o.name }, "…");
    fetch(o.url, o.bytes > 4096 ? { headers: { Range: "bytes=0-4095" } } : undefined)
      .then((r) => (r.ok ? r.text() : Promise.reject(new Error(r.statusText))))
      .then((text) => (preview.textContent = o.bytes > 4096 ? text + " …" : text || "(empty)"))
      .catch(() => preview.remove()); // the link still works
  }
  return h("figure", {}, preview, h("figcaption", {}, link || o.name, h("small", {}, size(o.bytes))));
}

// ---- tools ----

async function toolsView(token) {
  view.replaceChildren(h("h1", {}, "Tools"), empty("Loading"));
  const { tools } = await api("/v1/tools");
  if (token !== latest) return;
  view.replaceChildren(h("h1", {}, "Tools"), tools.length
    ? h("div", { class: "cards" }, tools.map(toolCard))
    : empty("No tools yet: a tool appears when a worker that has it starts."));
}

function toolCard(t) {
  const params = Object.entries(t.params?.properties || {});
  const files = t.inputs.max === t.inputs.min ? `${t.inputs.min}` : `${t.inputs.min} to ${t.inputs.max}`;
  return h("article", { class: "panel" },
    h("h2", {}, t.name),
    h("p", {}, t.description),
    h("p", { class: "io" },
      h("span", {}, h("small", {}, "takes"), `${files} × ${(t.inputs.types || ["any file"]).map(kind).join(", ")}`),
      h("span", {}, h("small", {}, "makes"), (t.outputs || []).map((o) => o.name).join(", ")),
      t.gpu && h("span", {}, h("small", {}, "needs"),
        `${t.gpu.count} GPU${t.gpu.count > 1 ? "s" : ""}${t.gpu.memory ? `, ${t.gpu.memory} each` : ""}`)),
    params.length > 0 && h("dl", {}, params.map(([name, p]) => fact(name,
      [p.description || p.type, p.default !== undefined && h("small", {}, ` default ${JSON.stringify(p.default)}`)]))),
    can("submit") && h("div", { class: "actions" }, h("a", { class: "button", href: `#tools/${t.name}` }, "Run")),
    h("pre", { tabindex: "0", "aria-label": `${t.name} from a terminal` }, h("code", {}, `millctl run ${t.name} file …`)));
}

const NAMES = { "audio/wave": "WAV", "audio/mpeg": "MP3", "application/ogg": "OGG" };
const kind = (type) => NAMES[type] || type.replace(/^(image|audio|application|text|video)\/(x-)?/, "").toUpperCase();

// ---- pipelines and runs ----

async function pipelinesView(token) {
  view.replaceChildren(h("h1", {}, "Pipelines"), empty("Loading"));
  const { pipelines } = await api("/v1/pipelines");
  if (token !== latest) return;
  const runs = h("div", {}), asked = h("div", {});
  view.replaceChildren(h("h1", {}, "Pipelines"), asked,
    ...(pipelines.length
      ? pipelines.map((p) => h("article", { class: "panel" },
          h("div", { class: "bar" }, h("h2", {}, p.name), h("small", {}, `revision ${p.revision}`)),
          h("p", {}, p.description),
          can("submit") && h("div", { class: "actions" }, h("a", { class: "button", href: `#pipelines/${p.name}` }, "Run")),
          graph(p.steps.map((s) => ({ ...s, needs: needs(s) })), p.steps.some((s) => (s.inputs || []).some((r) => r.startsWith("$inputs"))))))
      : [empty("No pipelines yet. Apply one with: millctl pipeline apply examples/rooms.yaml")]),
    can("read") ? h("section", {}, h("h2", {}, "Runs"), runs) : "");
  if (!can("read")) return;
  every(2000, token, async () => {
    const [got, { approvals }] = await Promise.all([api("/v1/runs?limit=30"), api("/v1/approvals")]);
    if (token !== latest) return false;
    keep(asked, JSON.stringify(approvals.map((a) => [a.run, a.step])), () => approvals.length > 0 && h("section", {},
      h("h2", {}, "Waiting for approval"),
      h("ul", { class: "jobs panel" }, approvals.map((a) => h("li", {}, h("a", { href: `#runs/${a.run}` },
        h("span", { class: "dot waiting", "aria-hidden": "true" }),
        h("span", { class: "what" }, h("b", {}, `${a.pipeline} · ${a.step}`), h("small", {}, a.message)),
        h("span", { class: "when" }, h("small", {}, ago(a.created_at))))))))) ;
    if (token !== latest) return false;
    keep(runs, JSON.stringify([got.runs.map((r) => [r.id, r.state]), Math.floor(Date.now() / 10000)]), () =>
      got.runs.length
        ? h("ul", { class: "jobs panel" }, got.runs.map((r) => h("li", {}, h("a", { href: `#runs/${r.id}` },
            h("span", { class: `dot ${r.state}`, "aria-hidden": "true" }),
            h("span", { class: "what" }, h("b", {}, r.pipeline), h("small", {}, short(r.id))),
            h("span", { class: "when" }, h("span", {}, r.state), h("small", {}, ago(r.created_at)))))))
        : empty("No runs yet."));
    return true;
  });
}

// needs are the steps a step waits for: those it takes files from, and those it names.
function needs(step) {
  const from = (step.inputs || []).filter((r) => !r.startsWith("$")).map((r) => r.split("/")[0]);
  return [...new Set([...(step.after || []), ...from])];
}

let drawings = 0; // each graph names its own arrowhead

// graph draws steps in columns, each to the right of all it needs; on a narrow
// screen the columns become rows.
function graph(steps, takesFiles) {
  const narrow = window.matchMedia("(max-width: 40rem)").matches;
  const byID = new Map(steps.map((s) => [s.id, s]));
  const depth = new Map();
  const depthOf = (s) => {
    if (!depth.has(s.id)) {
      depth.set(s.id, Math.max(takesFiles ? 1 : 0, ...(s.needs || []).map((n) => depthOf(byID.get(n)) + 1)));
    }
    return depth.get(s.id);
  };
  const columns = [];
  for (const s of steps) (columns[depthOf(s)] ||= []).push(s);
  if (takesFiles) columns[0] = [{ id: "files", source: true }];

  const W = narrow ? 150 : 176, H = 58, along = narrow ? 34 : 56, across = 14;
  const most = Math.max(...columns.map((c) => c.length));
  const breadth = most * (narrow ? W : H) + (most - 1) * across;
  const length = columns.length * (narrow ? H : W) + (columns.length - 1) * along;
  const at = new Map();
  columns.forEach((column, i) => {
    const used = column.length * (narrow ? W : H) + (column.length - 1) * across;
    column.forEach((s, j) => {
      const side = (breadth - used) / 2 + j * ((narrow ? W : H) + across);
      const forward = i * ((narrow ? H : W) + along);
      at.set(s.id, narrow ? { x: side, y: forward } : { x: forward, y: side });
    });
  });

  const tip = `tip-${++drawings}`;
  // An edge over a column would pass behind the box there: it goes round the
  // outside instead, below the graph, or right of it on a narrow screen.
  const over = (from, to) => from !== "files" && depthOf(byID.get(to)) - depthOf(byID.get(from)) > 1;
  const round = steps.some((s) => (s.needs || []).some((n) => over(n, s.id))) ? 40 : 0;
  const edge = (from, to, waiting) => {
    const a = at.get(from), b = at.get(to);
    const out = breadth + round - 4;
    const d = over(from, to)
      ? narrow
        ? `M${a.x + W} ${a.y + H / 2}C${out + 12} ${a.y + H / 2} ${out + 12} ${b.y + H / 2} ${b.x + W + 3} ${b.y + H / 2}`
        : `M${a.x + W / 2} ${a.y + H}C${a.x + W / 2} ${out + 12} ${b.x + W / 2} ${out + 12} ${b.x + W / 2} ${b.y + H + 3}`
      : narrow
      ? `M${a.x + W / 2} ${a.y + H}C${a.x + W / 2} ${a.y + H + along / 2} ${b.x + W / 2} ${b.y - along / 2} ${b.x + W / 2} ${b.y - 3}`
      : `M${a.x + W} ${a.y + H / 2}C${a.x + W + along / 2} ${a.y + H / 2} ${b.x - along / 2} ${b.y + H / 2} ${b.x - 3} ${b.y + H / 2}`;
    return svg("path", { class: waiting ? "edge later" : "edge", d, "marker-end": `url(#${tip})` });
  };
  const edges = [];
  for (const s of steps) {
    for (const n of s.needs || []) edges.push(edge(n, s.id, s.state === "waiting"));
    if (takesFiles && (s.inputs ? s.inputs.some((r) => r.startsWith("$inputs")) : depthOf(s) === 1)) {
      edges.push(edge("files", s.id, false));
    }
  }
  const nodes = columns.flat().map((s) => {
    const p = at.get(s.id);
    const asking = s.approval?.state === "waiting";
    const note = s.source ? "of the run" : s.cached_from ? "cache hit" : asking ? "needs approval" : s.state ? s.state : "";
    const what = s.tool || "approval";
    const label = [s.source ? "files" : s.id, s.source ? note : what, !s.source && note].filter(Boolean);
    const node = svg("g", { class: `node ${s.source ? "source" : s.cached_from ? "cached" : asking ? "asking" : s.state || "shape"}` },
      svg("title", {}, label.join(", ")),
      svg("rect", { x: p.x, y: p.y, width: W, height: H, rx: 8 }),
      svg("text", { x: p.x + 12, y: p.y + (note && !s.source ? 19 : 24), class: "name" }, s.id),
      svg("text", { x: p.x + 12, y: p.y + (note && !s.source ? 34 : 42) }, s.source ? note : what),
      !s.source && note && svg("text", { x: p.x + 12, y: p.y + 49, class: "note" }, note));
    return s.job ? svg("a", { href: `#jobs/${s.job}` }, node) : node;
  });
  const width = narrow ? breadth + round : length, height = narrow ? length : breadth + round;
  return h("div", { class: "graph" },
    svg("svg", { viewBox: `-2 -2 ${width + 4} ${height + 4}`, width: width + 4, height: height + 4, role: "group",
      "aria-label": "Steps: " + steps.map((s) => s.id + ((s.needs || []).length ? ` after ${s.needs.join(" and ")}` : "")).join("; ") },
      svg("defs", {}, svg("marker", { id: tip, class: "tip", viewBox: "0 0 8 8", refX: 6, refY: 4, markerWidth: 8,
        markerHeight: 8, markerUnits: "userSpaceOnUse", orient: "auto" }, svg("path", { d: "M0 0L8 4L0 8z" }))),
      edges, nodes));
}

// decision is a step of a run that waits for a person: what is asked, the jobs
// to look at first, and for a key that may, the two answers.
function decision(run, step) {
  const comment = h("input", { type: "text", maxlength: "1000", "aria-label": `Comment on ${step.id}`,
    placeholder: "Comment, kept in the audit log" });
  const buttons = [["approve", "Approve"], ["reject", "Reject"]].map(([verb, label]) => h("button", {
    type: "button", class: verb, onclick: async () => {
      for (const b of buttons) b.disabled = true;
      try {
        await api(`/v1/runs/${run.id}/steps/${step.id}/${verb}`, { method: "POST",
          headers: { "Content-Type": "application/json" }, body: JSON.stringify({ comment: comment.value }) });
        say("");
        route();
      } catch (error) {
        say(error.message);
        for (const b of buttons) b.disabled = false;
      }
    } }, label));
  const before = run.steps.filter((s) => (step.needs || []).includes(s.id) && s.job);
  return h("section", { class: "decision" },
    h("h2", {}, `${step.id} waits for approval`),
    h("p", {}, step.approval.message),
    before.length > 0 && h("p", {}, "Look at: ", before.map((s) => [h("a", { href: `#jobs/${s.job}` }, s.id), " "])),
    h("p", { class: "muted" }, `Fails if nobody decides before ${new Date(step.approval.deadline).toLocaleString()}.`),
    can("approve")
      ? h("div", { class: "actions" }, comment, buttons)
      : h("p", { class: "muted" }, "A key with the scope approve decides."));
}

function runView(token, id) {
  const head = h("div", {}), drawing = h("div", {}), files = h("div", { class: "files" });
  const asks = h("div", {}), again = h("div", {});
  view.replaceChildren(h("a", { class: "back always", href: "#pipelines" }, "← Pipelines"),
    h("article", { class: "panel" }, head, asks, drawing, files, again));
  const load = async () => {
    const run = await api(`/v1/runs/${encodeURIComponent(id)}`);
    if (token !== latest) return false;
    const steps = run.steps;
    const retry = run.state === "failed" && can("submit") && h("button", { type: "button", onclick: async (e) => {
      e.target.disabled = true;
      try {
        await api(`/v1/runs/${run.id}/retry`, { method: "POST" });
        route();
      } catch (error) {
        say(error.message);
        e.target.disabled = false;
      }
    } }, "Retry the failed steps");
    // Two presses, as what is stopped does not come back.
    const cancel = run.state === "running" && can("submit") && h("button", { type: "button", class: "reject",
      onclick: async (e) => {
        if (e.target.dataset.sure !== "yes") {
          e.target.dataset.sure = "yes";
          e.target.textContent = "Press again to cancel";
          return;
        }
        e.target.disabled = true;
        try {
          await api(`/v1/runs/${run.id}/cancel`, { method: "POST" });
          route();
        } catch (error) {
          say(error.message);
          e.target.disabled = false;
        }
      } }, "Cancel the run");
    keep(head, JSON.stringify([run.state]), () => [
      h("div", { class: "bar" }, h("h1", {}, run.pipeline), badge(run.state)),
      h("p", { class: "muted" }, `Run ${short(run.id)} · started ${ago(run.created_at)}`
        + (run.cancelled_at ? " · cancelled" : "")
        + (run.finished_at ? ` · took ${span(run.created_at, run.finished_at)}` : "")),
      (retry || cancel) && h("div", { class: "actions" }, retry, cancel),
    ]);
    const waiting = steps.filter((s) => s.approval?.state === "waiting");
    keep(asks, JSON.stringify(waiting.map((s) => s.id)), () => waiting.map((s) => decision(run, s)));
    keep(drawing, JSON.stringify(steps.map((s) => [s.state, s.job, s.approval?.state, s.parts?.map((p) => [p.state, p.job])])), () => [
      graph(steps, false),
      h("ul", { class: "steps" }, steps.map((s) => h("li", {},
        s.job ? h("a", { href: `#jobs/${s.job}` }, h("b", {}, s.id)) : h("b", {}, s.id),
        badge(s.cached_from ? "cached" : s.state),
        h("small", {}, s.error || (s.cached_from ? `result of job ${short(s.cached_from)}`
          // The key's name says more here than its id, which the audit log has.
          : s.approval?.decided_at ? `${s.approval.state} by ${s.approval.decided_by?.replace(/^key \S{36} /, "") || "nobody in time"}`
            + (s.approval.comment ? `: ${s.approval.comment}` : "")
          : s.parts ? `${s.parts.filter((p) => p.state === "succeeded").length} of ${s.parts.length} parts done`
          : span(s.started_at, s.finished_at))),
        s.parts && h("span", { class: "parts" }, s.parts.map((p) => h(p.job ? "a" : "span",
          { class: `state ${p.state}`, href: p.job ? `#jobs/${p.job}` : undefined,
            "aria-label": `${s.id}, part ${p.part} of 0 to ${s.parts.length - 1}: ${p.state}` }, String(p.part))))))),
    ]);
    keep(files, JSON.stringify((run.outputs || []).map((o) => o.name)), () => (run.outputs || []).map(output));
    keep(again, run.state, () => run.state !== "running" && can("submit")
      && repeat("pipeline", run.pipeline, run.id, run));
    return run.state === "running";
  };
  every(1000, token, load);
}

// ---- schedules ----

// when shows a moment in the schedule's own time zone.
const when = (at, zone) => new Date(at).toLocaleString(undefined,
  { weekday: "short", month: "short", day: "numeric", hour: "2-digit", minute: "2-digit", timeZone: zone, timeZoneName: "short" });

const starts = (s) => (s.pipeline ? `pipeline ${s.pipeline}` : s.tool);
const became = (f) => (f.outcome === "started" ? f.state : f.outcome);

function schedulesView(token, name) {
  if (name) return scheduleView(token, name);
  const list = h("div", {});
  view.replaceChildren(h("h1", {}, "Schedules"), list);
  every(5000, token, async () => {
    const { schedules } = await api("/v1/schedules");
    if (token !== latest) return false;
    keep(list, JSON.stringify([schedules, Math.floor(Date.now() / 10000)]), () => (schedules.length
      ? h("ul", { class: "jobs panel" }, schedules.map((s) => h("li", {}, h("a", { href: `#schedules/${s.name}` },
          h("span", { class: `dot ${s.paused ? "paused" : s.last ? became(s.last) : "waiting"}`, "aria-hidden": "true" }),
          h("span", { class: "what" }, h("b", {}, s.name),
            h("small", {}, `${starts(s)} · ${s.cron} · ${s.timezone}`)),
          h("span", { class: "when" }, h("span", {}, s.paused ? "paused" : when(s.next_at, s.timezone)),
            h("small", {}, s.last ? `last ${became(s.last)} ${ago(s.last.at)}` : "not run yet"))))))
      : empty("Nothing runs by the clock yet. Make a schedule from a tool or a pipeline, or with millctl schedule create.")));
    return true;
  });
}

function scheduleView(token, name) {
  const panel = h("article", { class: "panel" });
  view.replaceChildren(h("a", { class: "back always", href: "#schedules" }, "← Schedules"), panel);
  const path = `/v1/schedules/${encodeURIComponent(name)}`;
  const load = async () => {
    const s = await api(path);
    if (token !== latest) return false;
    const act = (label, method, suffix, then, twice) => h("button", { type: "button", class: "quiet", onclick: async (e) => {
      const button = e.target;
      if (twice && button.dataset.sure !== "yes") {
        button.dataset.sure = "yes";
        button.textContent = twice;
        return;
      }
      button.disabled = true;
      try {
        await api(path + suffix, { method });
        then();
      } catch (error) {
        say(error.message);
        button.disabled = false;
      }
    } }, label);
    const again = () => load().catch((e) => say(e.message));
    const columns = ["Due", "Outcome", "Started", "Note"];
    keep(panel, JSON.stringify([s.paused, s.next_at, s.firings]), () => [
      h("div", { class: "bar" }, h("h1", {}, s.name), badge(s.paused ? "paused" : "active")),
      h("dl", {},
        fact("Starts", h("a", { href: s.pipeline ? "#pipelines" : "#tools" }, starts(s))),
        fact("When", [h("code", {}, s.cron), ` in ${s.timezone}`]),
        fact("Parameters", h("code", {}, JSON.stringify(s.params))),
        fact("Files", `${s.inputs.length}, the same every time`),
        fact("If still running", s.skip_if_running ? "that moment is skipped" : "another one starts"),
        fact("Made by key", s.owner_name)),
      can("submit") && h("div", { class: "actions" },
        s.paused ? act("Resume", "POST", "/resume", again) : act("Pause", "POST", "/pause", again),
        act("Delete", "DELETE", "", () => (location.hash = "#schedules"), "Press again to delete")),
      !s.paused && h("h2", {}, "Next"),
      !s.paused && h("ul", { class: "times" }, (s.upcoming || []).map((at) => h("li", {}, when(at, s.timezone)))),
      h("h2", {}, "History"),
      (s.firings || []).length
        ? h("div", { class: "scroll" }, h("table", {}, head(columns), h("tbody", {}, s.firings.map((f) => row(columns, [
            when(f.due_at, s.timezone),
            badge(became(f)),
            f.job ? h("a", { href: `#jobs/${f.job}` }, `job ${short(f.job)}`)
              : f.run ? h("a", { href: `#runs/${f.run}` }, `run ${short(f.run)}`) : "",
            [f.missed ? `stands for ${f.missed} missed. ` : "", f.message || ""].join("") || "",
          ])))))
        : empty("It has not run yet."),
    ]);
    return true;
  };
  every(3000, token, load);
}

// ---- keys and audit ----

async function keysView(token) {
  const table = h("div", { class: "scroll panel" });
  const made = h("p", { class: "secret", hidden: true });
  const name = h("input", { required: true, maxlength: "80", autocomplete: "off" });
  const scopes = ["submit", "read", "admin", "approve"].map((s) =>
    h("input", { type: "checkbox", value: s, checked: s === "submit" || s === "read" }));
  const expires = h("select", {}, [["", "never"], ["24h", "in a day"], ["720h", "in 30 days"], ["2160h", "in 90 days"]]
    .map(([v, label]) => h("option", { value: v }, label)));
  const form = h("form", { class: "panel new", onsubmit: async (e) => {
    e.preventDefault();
    try {
      const got = await api("/v1/keys", { method: "POST", headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ name: name.value, expires_in: expires.value,
          scopes: scopes.filter((c) => c.checked).map((c) => c.value) }) });
      made.replaceChildren("Copy the new key now, it is not shown again: ", h("code", {}, got.secret));
      made.hidden = false;
      name.value = "";
      say("");
      await load();
    } catch (error) {
      say(error.message);
    }
  } },
    h("h2", {}, "New key"),
    h("label", {}, "Name", name),
    h("fieldset", {}, h("legend", {}, "May"), scopes.map((c) => h("label", {}, c, c.value))),
    h("label", {}, "Expires", expires),
    h("button", {}, "Create key"));
  view.replaceChildren(h("h1", {}, "Keys"), made, table, form);

  const load = async () => {
    const { keys } = await api("/v1/keys");
    if (token !== latest) return;
    const columns = ["Name", "Starts with", "May", "Created", "Expires", ""];
    table.replaceChildren(h("table", {}, head(columns), h("tbody", {}, keys.map((k) => {
      const gone = k.revoked_at ? "revoked" : k.expires_at && new Date(k.expires_at) < new Date() ? "expired" : "";
      return row(columns, [
        h("span", {}, k.name, k.id === me.key.id && h("small", {}, " (this one)")),
        h("code", {}, k.prefix + "…"),
        k.scopes.join(", "),
        ago(k.created_at),
        k.expires_at ? new Date(k.expires_at).toLocaleDateString() : "never",
        gone || revoke(k),
      ], { class: gone ? "gone" : null });
    }))));
  };
  // Revoking takes two presses, not a dialog.
  const revoke = (k) => h("button", { type: "button", class: "quiet", onclick: async (e) => {
    const button = e.target;
    if (button.dataset.sure !== "yes") {
      button.dataset.sure = "yes";
      button.textContent = k.id === me.key.id ? "Revoke the key you use?" : "Press again to revoke";
      return;
    }
    try {
      await api(`/v1/keys/${k.id}`, { method: "DELETE" });
      await load();
    } catch (error) {
      say(error.message);
    }
  } }, "Revoke");
  await load();
}

async function auditView(token) {
  const columns = ["When", "Who", "Did", "To", "Detail"];
  const body = h("tbody", {});
  const more = h("button", { type: "button", class: "quiet", hidden: true }, "Older");
  view.replaceChildren(h("h1", {}, "Audit log"),
    h("div", { class: "scroll panel" }, h("table", {}, head(columns), body)), more);
  let before = 0;
  const load = async () => {
    const { events } = await api(`/v1/audit?limit=50&before=${before}`);
    if (token !== latest) return;
    body.append(...(events || []).map((e) => {
      const who = e.actor.match(/^key (\S+) (.*)$/);
      return row(columns, [
        new Date(e.at).toLocaleString(undefined, { dateStyle: "medium", timeStyle: "medium" }),
        who ? h("span", { title: e.actor }, who[2], h("small", {}, ` key ${short(who[1])}`)) : e.actor,
        h("b", {}, e.action),
        brief(e.target || ""),
        e.detail ? h("code", {}, JSON.stringify(e.detail)) : "",
      ]);
    }));
    if (events?.length) before = events[events.length - 1].id;
    more.hidden = (events || []).length < 50;
  };
  more.addEventListener("click", () => load().catch((e) => say(e.message)));
  await load();
}

// ---- signing in and routing ----

function signIn(problemText) {
  const input = h("input", { type: "password", required: true, autocomplete: "off", "aria-label": "API key",
    placeholder: "mrk_…" });
  view.replaceChildren(h("form", { class: "panel signin", onsubmit: (e) => {
    e.preventDefault();
    key = input.value.trim();
    sessionStorage.setItem("millrace.key", key);
    enter();
  } },
    h("h1", {}, "Jobs, as they run"),
    h("p", {}, "Paste an API key of your project. It stays in this tab and is sent only to this server."),
    input, h("button", {}, "Open the console")));
  say(problemText);
  input.focus();
}

function leave(why) {
  latest++;
  key = "";
  me = null;
  sessionStorage.removeItem("millrace.key");
  tabs.hidden = signOut.hidden = projectChip.hidden = true;
  signIn(why);
}

async function enter() {
  if (!key) return signIn();
  try {
    me = await api("/v1/me");
  } catch (e) {
    if (e.status !== 401) signIn(e.message);
    return;
  }
  projectChip.textContent = me.project.name;
  projectChip.hidden = signOut.hidden = tabs.hidden = false;
  say("");
  route();
}

const sections = [
  ["jobs", "Jobs", "read"], ["tools", "Tools", ""], ["pipelines", "Pipelines", ""], ["schedules", "Schedules", "read"],
  ["keys", "Keys", "admin"], ["audit", "Audit", "admin"],
];

function route() {
  if (!me) return;
  const token = ++latest;
  const [name, id, earlier] = location.hash.slice(1).split("/");
  const allowed = sections.filter(([, , scope]) => !scope || can(scope));
  const page = name === "runs" && can("read") ? "runs"
    : allowed.some(([n]) => n === name) ? name : allowed[0][0];
  tabs.replaceChildren(...allowed.map(([n, label]) =>
    h("a", { href: "#" + n, "aria-current": n === page || (page === "runs" && n === "pipelines") ? "page" : null }, label)));
  say("");
  const views = {
    jobs: () => jobsView(token, id),
    tools: () => (id ? startView(token, "tool", id, earlier) : toolsView(token)),
    pipelines: () => (id ? startView(token, "pipeline", id, earlier) : pipelinesView(token)),
    runs: () => runView(token, id), schedules: () => schedulesView(token, id),
    keys: () => keysView(token), audit: () => auditView(token),
  };
  Promise.resolve(views[page]()).catch((e) => token === latest && say(e.message));
}

window.addEventListener("hashchange", route);
signOut.addEventListener("click", () => leave());
enter();
