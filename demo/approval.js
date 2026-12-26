// Shows a recorded run that stopped for a person's approval: an agent started
// it over MCP with a key that may not approve.

const $ = (id) => document.getElementById(id);
const seconds = (ms) => (ms < 1000 ? `${ms} ms` : `${(ms / 1000).toFixed(1)} s`);

try {
  const answer = await fetch("runs/approval.json");
  if (!answer.ok) throw new Error(`the server answered ${answer.status}`);
  const run = await answer.json();
  for (const step of run.steps) {
    const took = seconds(step.to - step.from);
    document.querySelector(`.flow [data-step="${step.id}"] small`).textContent =
      step.tool ? `ran ${took}` : `waited ${took} for a yes`;
  }
  $("extract").textContent = run.text.length > 160 ? `${run.text.slice(0, 160)}…` : run.text;
  $("question").textContent = run.message;
  $("told").textContent = run.told;
  $("refused").textContent = run.refused;
  const day = new Date(run.recorded).toLocaleDateString("en-GB",
    { day: "numeric", month: "long", year: "numeric", timeZone: "UTC" });
  $("approved").textContent =
    `Another key approved, with the comment “${run.comment}” The run was done ${seconds(run.ms)} after it began.`;
  $("approval-recorded").textContent =
    `Recorded on ${day} on ${run.machine}; in the recording a program gives the yes after a few seconds.`;
} catch (error) {
  $("approved").textContent = `The recording could not be loaded: ${error.message}.`;
}
