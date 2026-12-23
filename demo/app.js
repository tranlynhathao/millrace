// Replays a recording made by demo/record. Time runs across, the places a job
// passes through run down, and every job is one line.

const $ = (id) => document.getElementById(id);
const seconds = (ms, digits = 1) => `${(ms / 1000).toFixed(digits)} s`;
const still = matchMedia("(prefers-reduced-motion: reduce)");
const photos = [[1, 2], [3, 4], [5, 6], [7, 8, 9], [10, 11, 12], [13, 14, 15]];

const cache = {};
let run, picked, now, playing, chart;

// What each recording shows, in figures taken from the recording itself.
const telling = {
  worker() {
    const job = run.jobs.find((j) => j.attempts.length > 1);
    const [first, second] = job.attempts;
    return {
      job,
      claim: `Killed in the middle of a job, and the job still finishes`,
      how: `Worker ${first.worker + 1} is killed ${seconds(first.to - first.from)} into a job. Nobody is told: its lease simply runs out, and ` +
        `worker ${second.worker + 1} takes the job over ${seconds(second.from - first.to)} after the kill. All ${run.jobs.length} jobs finish, each with one result.`,
    };
  },
  queue() {
    const [down, up] = run.marks.map((m) => m.at);
    const held = run.jobs.filter((j) => j.created < up && j.published > up);
    return {
      job: held[0],
      claim: `The queue is gone for ${seconds(up - down, 0)}, and no request is refused`,
      how: `Each job is written to Postgres together with its message for the queue. While the queue is down, ${held.length} jobs wait there. ` +
        `When it is back they are published in order, and all ${run.jobs.length} finish.`,
    };
  },
  burst() {
    const added = run.workers.filter((w) => w.up[0].from > 0);
    const last = run.jobs.reduce((a, b) => (a.finished > b.finished ? a : b));
    return {
      job: last,
      claim: `${run.jobs.length} jobs at once, and the cluster adds workers`,
      how: `KEDA watches the length of the queue in Kubernetes. About ${seconds(added[0].up[0].from - run.jobs[0].created, 0)} after the first job, ${added.length} more workers are up ` +
        `and share what is left. The last job is done after ${seconds(last.finished - run.jobs[0].created)}.`,
    };
  },
};

const claimedAt = (job, k) => job.attempts[k].from;
const isUp = (worker, t) => worker.up.some((s) => t >= s.from && (!s.to || t < s.to));

// waits lists the times a job spends in the queue: before its first attempt,
// and after one that gave it back.
function waits(job) {
  const all = [[job.published, claimedAt(job, 0)]];
  job.attempts.slice(1).forEach((next, k) => {
    if (job.attempts[k].outcome !== "killed") all.push([job.attempts[k].to, next.from]);
  });
  return all;
}

// stack gives each wait the lowest place that is free, so that the height of a
// row is how many jobs wait in it.
function stack(intervals) {
  const free = [];
  for (const one of intervals.toSorted((a, b) => a.from - b.from || a.order - b.order)) {
    let place = free.findIndex((until) => until <= one.from);
    if (place < 0) place = free.length;
    free[place] = one.to;
    one.place = place;
  }
  return Math.max(1, free.length);
}

function draw() {
  const box = $("chart");
  const width = box.clientWidth;
  if (width < 200) return; // not laid out yet
  const gutter = width < 560 ? 92 : 136;
  const x = (t) => gutter + (t / run.end) * (width - gutter - 4);
  const step = 6;

  const inDatabase = run.jobs.map((j, order) => ({ order, from: j.created, to: j.published }));
  const inQueue = run.jobs.flatMap((j, order) => waits(j).map(([from, to]) => ({ order, from, to })));
  const rows = [
    { key: "database", name: "Database", height: Math.max(40, stack(inDatabase) * step + 16) },
    { key: "queue", name: "Queue", height: Math.max(40, stack(inQueue) * step + 16) },
    ...run.workers.map((w, i) => ({ key: i, name: `Worker ${i + 1}`, height: 40 })),
    { key: "done", name: "Finished", height: 40 },
  ];
  let y = 28;
  const row = {};
  for (const r of rows) {
    r.y = y;
    row[r.key] = r;
    y += r.height + 8;
  }
  const bottom = y - 8;
  const place = (key, one) => row[key].y + 11 + one.place * step;
  const middle = (key) => row[key].y + row[key].height / 2;

  const beds = rows.map((r) => {
    const worker = run.workers[r.key];
    const off = worker ? gaps(worker).map(([a, b]) => `<rect class="off" x="${x(a)}" y="${r.y}" width="${x(b) - x(a)}" height="${r.height}"/>`).join("") : "";
    return `<rect class="bed" x="${gutter}" y="${r.y}" width="${width - gutter}" height="${r.height}" rx="4"/>${off}
      <text class="name" x="0" y="${r.y + 17}">${r.name}</text><text class="count" x="0" y="${r.y + 35}" data-row="${r.key}"></text>`;
  });
  const every = width < 560 ? 10000 : 5000;
  let ticks = "";
  for (let t = 0; t <= run.end; t += every) {
    ticks += `<path class="grid" d="M${x(t)} 28V${bottom}"/><text x="${x(t)}" y="${bottom + 20}" text-anchor="${t ? "middle" : "start"}">${t / 1000} s</text>`;
  }
  const words = { "worker down": "killed", "worker up": "back", "queue down": "queue stops", "queue up": "back" };
  const marks = run.marks.filter((m) => words[m.what]).map((m) =>
    `<path class="mark" d="M${x(m.at)} 22V${bottom}"/><text class="bad" x="${x(m.at)}" y="15" text-anchor="middle">${words[m.what]}</text>`);

  const lines = run.jobs.map((job, i) => {
    const parts = [];
    const spine = []; // the whole way of the job, for the pointer
    const flat = (kind, a, b, at) => {
      parts.push(`<path class="${kind}" d="M${x(a)} ${at}H${Math.max(x(b), x(a) + 2)}"/>`);
      spine.push([x(a), at], [x(b), at]);
    };
    const d = inDatabase[i];
    flat("database", d.from, d.to, place("database", d));
    for (const q of inQueue.filter((q) => q.order === i)) flat("queue", q.from, q.to, place("queue", q));
    const bars = job.attempts.map((a, k) => {
      const at = middle(a.worker);
      spine.push([x(a.from), at], [x(a.to), at]);
      const next = job.attempts[k + 1];
      if (a.outcome === "killed" && next) {
        parts.push(`<path class="dead" d="M${x(a.to)} ${at}H${x(next.from)}"/>`);
        spine.push([x(next.from), at]);
      }
      return `<rect class="${a.outcome === "killed" ? "killed" : "work"}" x="${x(a.from)}" y="${at - 9}" width="${Math.max(3, x(a.to) - x(a.from) - 1)}" height="18" rx="2"/>`;
    });
    const end = middle("done");
    spine.push([x(job.finished), end]);
    const way = spine.map(([a, b], k) => `${k ? "L" : "M"}${a} ${b}`).join("");
    return `<g class="line" data-job="${i}"><path class="drop" d="${way}"/>${parts.join("")}${bars.join("")}<circle class="done" cx="${x(job.finished)}" cy="${end}" r="3.5"/><path class="hit" d="${way}"/></g>`;
  });

  box.innerHTML = `<svg width="${width}" height="${bottom + 28}" role="img" aria-label="${$("claim").textContent}. ${$("how").textContent}">
    <defs>
      <pattern id="hatch" width="7" height="7" patternUnits="userSpaceOnUse" patternTransform="rotate(45)"><path d="M0 0V7" stroke="var(--rule)" stroke-width="5"/></pattern>
      <clipPath id="past"><rect x="0" y="0" height="${bottom + 28}"/></clipPath>
    </defs>
    ${beds.join("")}${ticks}
    <g class="later" aria-hidden="true">${marks.join("")}${lines.join("")}</g>
    <g clip-path="url(#past)">${marks.join("")}${lines.join("")}</g>
    <path class="now"/>
  </svg>`;
  chart = {
    x, bottom, gutter, width,
    clip: box.querySelector("#past rect"),
    now: box.querySelector(".now"),
    counts: [...box.querySelectorAll("[data-row]")],
  };
  mark();
  show(now);
}

// gaps lists when a worker was not there.
function gaps(worker) {
  const all = [];
  let at = 0;
  for (const s of worker.up) {
    if (s.from > at) all.push([at, s.from]);
    at = s.to ?? run.end;
  }
  if (at < run.end) all.push([at, run.end]);
  return all;
}

function show(t) {
  now = Math.min(Math.max(t, 0), run.end);
  if (!chart) return;
  const at = chart.x(now);
  chart.clip.setAttribute("width", at);
  chart.now.setAttribute("d", `M${at} 22V${chart.bottom}`);
  for (const text of chart.counts) {
    const key = text.dataset.row;
    let words, bad = false;
    if (key === "database") words = waiting(run.jobs.filter((j) => j.created <= now && now < j.published).length);
    else if (key === "queue") {
      bad = run.scenario === "queue" && run.marks[0].at <= now && now < run.marks[1].at;
      words = bad ? "down" : waiting(run.jobs.filter((j) => waits(j).some(([a, b]) => a <= now && now < b)).length);
    } else if (key === "done") words = `${run.jobs.filter((j) => j.finished <= now).length} of ${run.jobs.length}`;
    else {
      const worker = run.workers[key];
      const busy = run.jobs.some((j) => j.attempts.some((a) => a.worker === +key && a.from <= now && now < a.to));
      bad = !isUp(worker, now) && now >= worker.up[0].from;
      words = isUp(worker, now) ? (busy ? "stitching" : "idle") : bad ? "dead" : "not there yet";
    }
    if (text.textContent !== words) text.textContent = words;
    text.classList.toggle("bad", bad);
  }
  $("time").value = now;
  $("time").setAttribute("aria-valuetext", seconds(now));
  $("clock").textContent = seconds(now);
}
const waiting = (n) => (n ? `${n} waiting` : "empty");

function play(on) {
  playing = on;
  $("play").classList.toggle("playing", on);
  $("play").setAttribute("aria-label", on ? "Pause" : "Play");
  if (!on) return;
  if (now >= run.end) show(0);
  let last = performance.now();
  const id = (play.id = Symbol());
  requestAnimationFrame(function tick(t) {
    if (!playing || play.id !== id) return;
    show(now + Math.max(0, t - last) * $("speed").value);
    last = t;
    if (now >= run.end) play(false);
    else requestAnimationFrame(tick);
  });
}

function mark() {
  for (const g of document.querySelectorAll(".line")) g.classList.toggle("picked", +g.dataset.job === picked);
}

function pick(i) {
  picked = i;
  const job = run.jobs[i];
  mark();
  $("which").textContent = `Job ${i + 1} of ${run.jobs.length}`;
  $("before").disabled = i === 0;
  $("after").disabled = i === run.jobs.length - 1;

  const events = [[job.created, "Accepted. The job and its message are saved in one transaction."]];
  const waited = job.published - job.created;
  events.push([job.published, waited > 1000 ? `The queue is back, and the message is published after waiting ${seconds(waited)} in the database.` : "The message is published to the queue."]);
  job.attempts.forEach((a, k) => {
    const name = `Worker ${a.worker + 1}`;
    events.push([a.from, k ? `The lease has run out. ${name} takes the job over.` : `${name} takes the job.`]);
    if (a.outcome === "killed") events.push([a.to, `${name} is killed. The job stays locked until the lease of ${run.lease / 1000} s ends.`, true]);
    else if (a.outcome !== "succeeded") events.push([a.to, `${name} gives the job back.`]);
    else events.push([job.finished, `Finished: ${a.ms.download} ms to fetch the photos, ${a.ms.engine} ms to stitch, ${a.ms.upload} ms to store the panorama.`]);
  });
  $("events").replaceChildren(...events.map(([at, words, bad]) => {
    const li = document.createElement("li");
    const time = document.createElement("button");
    time.type = "button";
    time.innerHTML = `<time>${seconds(at, 2)}</time>`;
    time.setAttribute("aria-label", `Go to ${seconds(at, 2)}`);
    time.onclick = () => {
      play(false);
      show(at);
    };
    const text = document.createElement("span");
    text.textContent = words;
    text.classList.toggle("bad", !!bad);
    li.append(time, text);
    return li;
  }));
  $("panorama").src = `runs/panorama-${job.group}.jpg`;
  $("panorama").alt = `The panorama made from ${photos[job.group].length} photos`;
  $("photos").replaceChildren(...photos[job.group].map((n) => Object.assign(new Image(), { src: `runs/photo-${n}.jpg`, alt: "" })));
  $("caption").textContent = `${photos[job.group].length} photos in, one panorama out`;
}

async function open(name) {
  play(false);
  for (const b of document.querySelectorAll("[data-run]")) b.setAttribute("aria-pressed", b.dataset.run === name);
  try {
    cache[name] ??= await fetch(`runs/${name}.json`).then((r) => (r.ok ? r.json() : Promise.reject(new Error(`the server answered ${r.status}`))));
  } catch (error) {
    $("claim").textContent = "The recording could not be loaded";
    $("how").textContent = `${error.message}. Reload the page to try again.`;
    return;
  }
  run = cache[name];
  const { job, claim, how } = telling[name]();
  $("claim").textContent = claim;
  $("how").textContent = how;
  $("time").max = run.end;
  document.querySelector(".key .dead").hidden = name !== "worker";
  const where = name === "burst" ? "a Kubernetes cluster made with kind" : "Docker Compose";
  const lease = name === "worker" ? ` The lease was shortened from 30 s to ${run.lease / 1000} s so that the recording stays short.` : "";
  $("source").textContent = `Recorded on ${new Date(run.recorded).toLocaleDateString("en-GB", { day: "numeric", month: "long", year: "numeric", timeZone: "UTC" })} ` +
    `on ${run.machine}, in ${where}. Every time comes from the service's logs, its database, and Docker or Kubernetes.${lease}`;
  now = still.matches ? run.end : 0;
  picked = run.jobs.indexOf(job);
  draw();
  pick(picked);
  if (!still.matches) play(true);
}

for (const b of document.querySelectorAll("[data-run]")) {
  b.onclick = () => {
    history.replaceState(null, "", `#${b.dataset.run}`);
    open(b.dataset.run);
  };
}
$("play").onclick = () => play(!playing);
$("time").oninput = (e) => {
  play(false);
  show(+e.target.value);
};
$("before").onclick = () => pick(picked - 1);
$("after").onclick = () => pick(picked + 1);
$("chart").onclick = (e) => {
  const line = e.target.closest("[data-job]");
  if (line) return pick(+line.dataset.job);
  const at = e.clientX - $("chart").getBoundingClientRect().left - chart.gutter;
  if (at < 0) return;
  play(false);
  show((at / (chart.width - chart.gutter - 4)) * run.end);
};
new ResizeObserver(([box]) => {
  if (run && box.contentRect.width !== chart?.width) draw();
}).observe($("chart"));

open(location.hash.slice(1) in telling ? location.hash.slice(1) : "worker");
