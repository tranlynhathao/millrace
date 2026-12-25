// Replays three recorded runs of examples/skyline.yaml: afresh, the same again,
// and with another last step.

const $ = (id) => document.getElementById(id);
const seconds = (ms) => (ms < 100 ? `${ms} ms` : `${(ms / 1000).toFixed(1)} s`);
let runs = [];

function show(i) {
  const run = runs[i];
  for (const b of document.querySelectorAll("[data-try]")) b.setAttribute("aria-pressed", +b.dataset.try === i);
  for (const step of run.steps) {
    const box = document.querySelector(`[data-step="${step.id}"]`);
    box.classList.toggle("reused", step.cached);
    box.querySelector("figcaption span").textContent = step.cached
      ? "Not run: seen before, so the earlier result is taken"
      : `Stitched in ${seconds(step.to - step.from)} by ${step.worker}`;
  }
  $("whole").src = `runs/pipeline-${run.corners}.jpg`;
  const ran = run.steps.filter((s) => !s.cached).length;
  $("took").textContent = `${ran} of ${run.steps.length} steps ran. The result was there ${seconds(run.ms)} after it was asked for.`;
}

try {
  const answer = await fetch("runs/pipeline.json");
  if (!answer.ok) throw new Error(`the server answered ${answer.status}`);
  const made = await answer.json();
  runs = made.runs;
  $("recorded").textContent = `Recorded on ${new Date(made.recorded).toLocaleDateString("en-GB", { day: "numeric", month: "long", year: "numeric", timeZone: "UTC" })} on ${made.machine}.`;
  for (const b of document.querySelectorAll("[data-try]")) b.onclick = () => show(+b.dataset.try);
  show(0);
} catch (error) {
  $("took").textContent = `The recording could not be loaded: ${error.message}.`;
}
