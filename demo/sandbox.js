// Shows a recorded job of code that an agent sent: the sum it was allowed to
// make, and what the sandbox refused it.

const $ = (id) => document.getElementById(id);

try {
  const answer = await fetch("runs/sandbox.json");
  if (!answer.ok) throw new Error(`the server answered ${answer.status}`);
  const run = await answer.json();
  $("code").textContent = run.code.trimEnd();
  $("printed").replaceChildren(...run.printed.split("\n").map((line) => {
    const item = document.createElement("li");
    item.textContent = line;
    return item;
  }));
  $("report").textContent = run.report;
  const day = new Date(run.recorded).toLocaleDateString("en-GB",
    { day: "numeric", month: "long", year: "numeric", timeZone: "UTC" });
  const took = run.ms < 1000 ? `${run.ms} ms` : `${(run.ms / 1000).toFixed(1)} s`;
  $("ran").textContent = `The job was done ${took} after it was sent. Recorded on ${day} on ${run.machine}.`;
} catch (error) {
  $("ran").textContent = `The recording could not be loaded: ${error.message}.`;
}
