// Shows a recorded run of examples/cosmos: the videos NVIDIA's Cosmos made for
// one stretch of road, looked through in parts and held against the labels.

const $ = (id) => document.getElementById(id);
const seconds = (ms) => (ms < 1000 ? `${ms} ms` : `${Math.round(ms / 1000)} s`);
const element = (tag, text, properties = {}) => Object.assign(document.createElement(tag), { textContent: text }, properties);

try {
  const answer = await fetch("runs/cosmos.json");
  if (!answer.ok) throw new Error(`the server answered ${answer.status}`);
  const run = await answer.json();

  // One bar for each step, and for each part of the step that was split.
  const bars = run.steps.flatMap((step) =>
    step.parts
      ? step.parts.map((part, i) => ({ name: `${step.id}, part ${i + 1}`, ...part }))
      : [{ name: step.id, from: step.from, to: step.to, person: step.id === "check" }]);
  $("cosmos-times").replaceChildren(...bars.map((bar) => {
    const row = element("li", "");
    if (bar.person) row.className = "person";
    const track = element("span", "", { className: "track" });
    const fill = element("span", "", { className: "fill" });
    fill.style.marginLeft = `${(100 * bar.from) / run.ms}%`;
    fill.style.width = `${(100 * (bar.to - bar.from)) / run.ms}%`;
    track.append(fill);
    row.append(element("b", bar.name), track, element("small", seconds(bar.to - bar.from)));
    return row;
  }));

  const rows = run.report.split("\n").filter((line) => line.startsWith("|")).slice(2);
  $("cosmos-table").replaceChildren(...rows.map((line) => {
    const [weather, people, vehicles] = line.split("|").slice(1, 4).map((cell) => cell.trim());
    const row = element("tr", "");
    row.append(element("th", weather.replace("_", " "), { scope: "row" }), element("td", people), element("td", vehicles));
    return row;
  }));

  const { judged } = run;
  $("cosmos-total").textContent =
    `${judged.videos} videos of one stretch, ${judged.objects} objects in them. The one person the labels have was found `
    + `where they put them in ${judged.people.found} of ${judged.people.looks} looks, vehicles in `
    + `${judged.vehicles.found} of ${judged.vehicles.looks}.`;
  const day = new Date(run.recorded).toLocaleDateString("en-GB",
    { day: "numeric", month: "long", year: "numeric", timeZone: "UTC" });
  $("cosmos-ran").textContent =
    `The run took ${seconds(run.ms)}; in the recording a program gives the yes after a few seconds. Recorded on ${day} `
    + `on ${run.machine}.`;
} catch (error) {
  $("cosmos-ran").textContent = `The recording could not be loaded: ${error.message}.`;
}
