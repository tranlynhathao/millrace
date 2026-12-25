// The forms that start work: files are dropped on the page, the fields come
// from the tool's or pipeline's own description, and the same form makes a
// schedule.

import { api, can, current, h, say, short, size, view, fact } from "./app.js";

const ENDINGS = {
  "image/jpeg": ".jpg,.jpeg", "image/png": ".png", "image/gif": ".gif", "image/webp": ".webp", "image/bmp": ".bmp",
  "video/mp4": ".mp4", "video/webm": ".webm", "video/avi": ".avi", "audio/mpeg": ".mp3", "audio/wave": ".wav",
  "application/ogg": ".ogg", "application/pdf": ".pdf", "application/zip": ".zip", "application/x-gzip": ".gz",
  "text/plain": ".txt",
};

// unique is an id for one press of a button. randomUUID needs https, and the
// console may be open over plain http on a local network.
const unique = () => Array.from(crypto.getRandomValues(new Uint8Array(16)), (b) => b.toString(16).padStart(2, "0")).join("");

const post = (path, body, headers) => api(path, {
  method: "POST", headers: { "Content-Type": "application/json", ...headers }, body: JSON.stringify(body),
});

// begin starts a tool or a pipeline and goes to where it can be watched.
export async function begin(kind, name, params, inputs) {
  const once = { "Idempotency-Key": unique() };
  if (kind === "tool") {
    const job = await post("/v1/jobs", { tool: name, params, inputs }, once);
    location.hash = `#jobs/${job.id}`;
  } else {
    const run = await post("/v1/runs", { pipeline: name, params, inputs }, once);
    location.hash = `#runs/${run.id}`;
  }
}

// upload puts the files where the server says and returns their keys.
async function upload(files, most, told) {
  if (!files.length) return [];
  const got = await post("/v1/uploads", { count: files.length });
  const limit = most || got.max_bytes;
  const large = files.find((f) => f.size > limit);
  if (large) throw new Error(`${large.name} is ${size(large.size)}; the most one file may be is ${size(limit)}.`);
  for (const [i, file] of files.entries()) {
    told(`Uploading ${i + 1} of ${files.length}: ${file.name}`);
    let answer;
    try {
      answer = await fetch(got.uploads[i].url, { method: got.uploads[i].method, body: file });
    } catch {
      throw new Error("The file store could not be reached from this browser. It has to answer here and allow " +
        "uploads from this page (CORS).");
    }
    if (!answer.ok) throw new Error(`The file store refused ${file.name}: ${answer.status}.`);
  }
  return got.uploads.map((u) => u.key);
}

// picker is the place files are dropped on or chosen from. It keeps them in an
// order the person can change, which matters to tools that read them in order.
function picker(inputs) {
  const chosen = [];
  const many = inputs.max > 1;
  const input = h("input", { type: "file", multiple: many, "aria-label": "Files",
    accept: (inputs.types || []).map((t) => [t, ENDINGS[t]].filter(Boolean).join(",")).join(",") || null });
  const list = h("ol", { class: "chosen" });
  const count = inputs.min === inputs.max ? `${inputs.max}` : `${inputs.min} to ${inputs.max}`;
  const zone = h("label", { class: "drop" },
    h("b", {}, many ? "Drop files here or choose them" : "Drop a file here or choose it"),
    h("small", {}, [inputs.description, `${count} ${many ? "files" : "file"}.`].filter(Boolean).join(" ")),
    input);

  const draw = () => {
    const move = (i, by) => () => {
      chosen.splice(i + by, 0, ...chosen.splice(i, 1));
      draw();
    };
    list.replaceChildren(...chosen.map((f, i) => h("li", {},
      h("span", { class: "name" }, f.name), h("small", {}, size(f.size)),
      many && h("button", { type: "button", class: "quiet", disabled: i === 0, "aria-label": `Move ${f.name} up`, onclick: move(i, -1) }, "↑"),
      many && h("button", { type: "button", class: "quiet", disabled: i === chosen.length - 1, "aria-label": `Move ${f.name} down`, onclick: move(i, 1) }, "↓"),
      h("button", { type: "button", class: "quiet", "aria-label": `Remove ${f.name}`, onclick: () => { chosen.splice(i, 1); draw(); } }, "Remove"))));
  };
  const add = (files) => {
    if (!many) chosen.length = 0;
    chosen.push(...files);
    chosen.splice(inputs.max);
    say("");
    draw();
  };
  input.addEventListener("change", () => { add(input.files); input.value = ""; });
  zone.addEventListener("dragover", (e) => { e.preventDefault(); zone.classList.add("over"); });
  zone.addEventListener("dragleave", () => zone.classList.remove("over"));
  zone.addEventListener("drop", (e) => {
    e.preventDefault();
    zone.classList.remove("over");
    add(e.dataTransfer.files);
  });
  return { element: h("div", { class: "picker" }, zone, list), files: () => chosen };
}

// field makes the control for one parameter from its JSON Schema. Its read
// returns undefined when the parameter is left to its default.
function field(name, schema, required, given) {
  const start = given !== undefined ? given : schema.default;
  const type = [schema.type].flat().find((t) => t && t !== "null");
  let control, read;
  if (schema.enum) {
    control = h("select", { required },
      start === undefined && h("option", { value: "" }, "choose one"),
      schema.enum.map((v, i) => h("option", { value: i, selected: v === start }, String(v))));
    read = () => (control.value === "" ? undefined : schema.enum[control.value]);
  } else if (type === "boolean") {
    control = h("input", { type: "checkbox", checked: start === true });
    read = () => control.checked;
  } else if (type === "integer" || type === "number") {
    control = h("input", { type: "number", required, step: type === "integer" ? "1" : "any",
      min: schema.minimum, max: schema.maximum, value: start });
    read = () => (control.value === "" ? undefined : Number(control.value));
  } else if (type === "string") {
    control = h("input", { type: "text", required, maxlength: schema.maxLength, value: start });
    read = () => (control.value === "" && !required ? undefined : control.value);
  } else {
    control = h("textarea", { required, rows: "3" });
    if (start !== undefined) control.value = JSON.stringify(start);
    read = () => {
      if (control.value.trim() === "") return undefined;
      try {
        return JSON.parse(control.value);
      } catch {
        throw new Error(`${name} must be written as JSON.`);
      }
    };
  }
  const element = h("label", { class: type === "boolean" ? "check" : null },
    h("span", {}, name), control, schema.description && h("small", {}, schema.description));
  return { name, element, read };
}

// scheduling is the part of the form that puts the work on a timetable.
function scheduling(name) {
  const zone = Intl.DateTimeFormat().resolvedOptions().timeZone || "UTC";
  const on = h("input", { type: "checkbox" });
  const title = h("input", { type: "text", maxlength: "40", pattern: "[a-z][a-z0-9\\-]*", value: `${name}-daily`, autocomplete: "off" });
  const cron = h("input", { type: "text", value: "0 6 * * *", autocomplete: "off", spellcheck: "false" });
  const timezone = h("input", { type: "text", value: zone, autocomplete: "off", spellcheck: "false" });
  const skip = h("input", { type: "checkbox", checked: true });
  const fields = h("fieldset", { class: "timetable", hidden: true, disabled: true },
    h("legend", {}, "Timetable"),
    h("label", {}, h("span", {}, "Name"), title, h("small", {}, "Lower-case letters, digits and hyphens.")),
    h("label", {}, h("span", {}, "Cron"), cron,
      h("small", {}, "Minute, hour, day, month, weekday. 0 6 * * 1-5 is six o'clock on working days.")),
    h("label", {}, h("span", {}, "Time zone"), timezone),
    h("label", { class: "check" }, h("span", {}, "Skip a moment while the start before it runs"), skip));
  const element = h("div", {}, h("label", { class: "check" }, h("span", {}, "Run it on a schedule instead"), on), fields);
  on.addEventListener("change", () => (fields.hidden = fields.disabled = !on.checked));
  return { on, element, read: () => ({ name: title.value, cron: cron.value, timezone: timezone.value, skip_if_running: skip.checked }) };
}

// form is everything needed to start something. from is an earlier job or run
// whose parameters and files it starts with.
function form(kind, spec, from) {
  const inputs = spec.inputs;
  const files = picker(inputs);
  let reuse = Boolean(from?.inputs.length);
  const kept = reuse && h("p", { class: "kept" },
    `Uses the ${from.inputs.length === 1 ? "file" : `${from.inputs.length} files`} of ${from.label}. `,
    h("button", { type: "button", class: "quiet", onclick: () => {
      reuse = false;
      kept.replaceWith(files.element);
    } }, "Choose other files"));
  const required = new Set(spec.params.required || []);
  const fields = Object.entries(spec.params.properties || {})
    .map(([name, schema]) => field(name, schema, required.has(name), from?.params?.[name]));
  const timetable = can("read") && scheduling(spec.name);
  const told = h("p", { class: "told", role: "status" });
  const button = h("button", {}, "Run");
  if (timetable) timetable.on.addEventListener("change", () => (button.textContent = timetable.on.checked ? "Create schedule" : "Run"));

  return h("form", { class: "panel runner", onsubmit: async (e) => {
    e.preventDefault();
    button.disabled = true;
    say("");
    try {
      const params = {};
      for (const f of fields) {
        const value = f.read();
        if (value !== undefined) params[f.name] = value;
      }
      const chosen = files.files();
      if (!reuse && chosen.length < inputs.min) {
        throw new Error(`Choose ${inputs.min === 1 ? "a file" : `at least ${inputs.min} files`} first.`);
      }
      const keys = reuse ? from.inputs : await upload(chosen, inputs.max_bytes, (text) => (told.textContent = text));
      told.textContent = "Starting";
      if (timetable && timetable.on.checked) {
        const made = await post("/v1/schedules", { ...timetable.read(), [kind]: spec.name, params, inputs: keys });
        location.hash = `#schedules/${made.name}`;
      } else {
        await begin(kind, spec.name, params, keys);
      }
    } catch (error) {
      say(error.message);
      button.disabled = false;
      told.textContent = "";
    }
  } },
    inputs.max > 0 && (kept || files.element),
    fields.map((f) => f.element),
    timetable && timetable.element,
    button, told);
}

// runView is the page of one tool or pipeline with its form; earlier names a
// job or run to take the parameters and files from.
export async function runView(token, kind, name, earlier) {
  const spec = await api(`/v1/${kind}s/${encodeURIComponent(name)}`);
  let from = null;
  if (earlier) {
    const got = await api(`/v1/${kind === "tool" ? "jobs" : "runs"}/${encodeURIComponent(earlier)}`);
    from = { params: got.params, inputs: got.inputs, label: `${kind === "tool" ? "job" : "run"} ${short(got.id)}` };
  }
  if (token !== current()) return;
  if (!can("submit")) {
    view.replaceChildren(h("h1", {}, name), h("p", { class: "empty" }, "This key may not start anything: it needs the scope submit."));
    return;
  }
  const outputs = kind === "tool" ? (spec.outputs || []).map((o) => o.name) : [];
  view.replaceChildren(h("a", { class: "back always", href: `#${kind}s` }, kind === "tool" ? "← Tools" : "← Pipelines"),
    h("div", { class: "runpage" },
      h("h1", {}, spec.name), h("p", {}, spec.description),
      outputs.length > 0 && h("dl", {}, fact("Makes", outputs.join(", "))),
      form(kind, spec, from)));
}
