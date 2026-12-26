// Replays the measurement of test/load/fair: 200 jobs of one team, then one of
// another, on the service before projects took turns and after. Every square is
// a job, in the order the jobs were submitted.

const $ = (id) => document.getElementById(id);
const seconds = (ms) => `${(ms / 1000).toFixed(1)} s`;
const still = matchMedia("(prefers-reduced-motion: reduce)");
const SPEED = 4; // times faster than it happened
const COLUMNS = 20;
const GAP = 5; // between the grid and team B's job, which stands under it

let panels = [];
let now = 0;
let end = 0;
let playing = null;

function build(box, run) {
  const rows = Math.ceil(run.jobs.length / COLUMNS);
  const cell = 14;
  const ns = "http://www.w3.org/2000/svg";
  const svg = document.createElementNS(ns, "svg");
  // B's square is the last one, larger than the others and lower by the gap: the
  // box reaches past its outline.
  svg.setAttribute("viewBox", `-3 -3 ${COLUMNS * cell + 6} ${rows * cell + GAP + 12}`);
  svg.setAttribute("aria-hidden", "true");
  const squares = run.jobs.map((job, i) => {
    const r = document.createElementNS(ns, "rect");
    const b = job.p === "b";
    // B's outline is thicker: moved in by the difference, its edge is the grid's.
    r.setAttribute("x", (i % COLUMNS) * cell + (b ? 1.75 : 1));
    r.setAttribute("y", Math.floor(i / COLUMNS) * cell + (b ? 1 + GAP : 1));
    r.setAttribute("width", b ? cell + 1 : cell - 3);
    r.setAttribute("height", b ? cell + 1 : cell - 3);
    r.setAttribute("rx", 2);
    svg.append(r);
    return { job, r, b };
  });
  box.querySelector(".grid").replaceChildren(svg);
  return {
    squares,
    one: run.jobs.find((j) => j.p === "b"),
    clock: box.querySelector(".clock"),
    note: box.querySelector(".done-of"),
  };
}

function show(t) {
  now = Math.min(Math.max(t, 0), end);
  for (const p of panels) {
    let done = 0;
    for (const { job, r, b } of p.squares) {
      const state = now >= job.f ? "done" : now >= job.s ? "running" : "waiting";
      if (!b && state === "done") done++;
      const name = `${b ? "b" : "a"} ${state}`;
      if (r.getAttribute("class") !== name) r.setAttribute("class", name);
    }
    const { one } = p;
    p.clock.textContent = now >= one.f ? `done after ${seconds(one.f)}` : now >= one.s ? "running" : `waiting ${seconds(now)}`;
    p.clock.classList.toggle("over", now >= one.f);
    p.note.textContent = `Team A: ${done} of ${p.squares.length - 1} done`;
  }
  $("fair-time").value = now;
  $("fair-time").setAttribute("aria-valuetext", seconds(now));
  $("fair-clock").textContent = seconds(now);
}

function play(on) {
  cancelAnimationFrame(playing);
  playing = null;
  $("fair-play").classList.toggle("playing", on);
  $("fair-play").setAttribute("aria-label", on ? "Pause" : "Play");
  if (!on) return;
  if (now >= end) show(0);
  let last = performance.now();
  const tick = (t) => {
    show(now + Math.max(0, t - last) * SPEED);
    last = t;
    if (now >= end) play(false);
    else playing = requestAnimationFrame(tick);
  };
  playing = requestAnimationFrame(tick);
}

try {
  const answer = await fetch("runs/fair.json");
  if (!answer.ok) throw new Error(`the server answered ${answer.status}`);
  const made = await answer.json();
  panels = ["before", "after"].map((name) => build(document.querySelector(`[data-queue="${name}"]`), made[name]));
  // Rounded up to the step of the slider, so that it can be dragged to the end.
  end = Math.ceil(Math.max(...panels.flatMap((p) => p.squares.map((s) => s.job.f))) / 10) * 10;
  const [before, after] = [made.before.b_seconds, made.after.b_seconds];
  $("waited").textContent = `Team B's one job: ${before.toFixed(1)} s behind the queue, ${after.toFixed(1)} s in turns`;
  $("fair-source").textContent = `Recorded on ${new Date(made.after.recorded).toLocaleDateString("en-GB",
    { day: "numeric", month: "long", year: "numeric", timeZone: "UTC" })} on one GitHub Actions machine with ${made.after.cores} cores, ` +
    "three workers, the code before the change and after it. Each is the middle one of three runs; replayed four times faster.";
  $("fair-time").max = end;
  $("fair-time").oninput = (e) => {
    play(false);
    show(+e.target.value);
  };
  $("fair-play").onclick = () => play(!playing);
  // The moment that tells it: B's job is done in one queue and not in the other.
  show(made.after.jobs.find((j) => j.p === "b").f);
  if (!still.matches) {
    const seen = new IntersectionObserver(([entry]) => {
      if (!entry.isIntersecting) return;
      seen.disconnect();
      show(0);
      play(true);
    }, { threshold: 0.4 });
    seen.observe($("queues"));
  }
} catch (error) {
  $("waited").textContent = `The recording could not be loaded: ${error.message}.`;
}
