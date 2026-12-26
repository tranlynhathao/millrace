// The console in a real browser against the running service: run a tool from
// the page, watch it, take its result, run it again, and put it on a schedule.
// It runs at a phone's width and at a laptop's.
//
//   make up && make console-test
const { test } = require("node:test");
const assert = require("node:assert/strict");
const path = require("node:path");
const fs = require("node:fs");
const { chromium } = require("playwright");

const server = process.env.MILLRACE_SERVER || "http://localhost:58080";
const key = process.env.MILLRACE_KEY || "millrace-dev-key";
const pdf = path.join(__dirname, "..", "data", "mill.pdf");
const shots = process.env.SHOTS;

const api = async (method, to, body) => {
  const answer = await fetch(server + to, {
    method, body, headers: { Authorization: `Bearer ${key}`, "Content-Type": "application/json" },
  });
  assert.ok(answer.ok, `${method} ${to}: ${answer.status}`);
  return answer.status === 204 ? null : answer.json();
};

for (const [device, width, height, scheme] of [["phone", 390, 844, "light"], ["laptop", 1280, 800, "dark"]]) {
  test(`a tool is run, watched, repeated and scheduled from a ${device}`, { timeout: 180_000 }, async (t) => {
    await api("POST", "/v1/pipelines", JSON.stringify({
      name: "read-a-pdf", revision: 1, description: "Takes the text out of a PDF.",
      inputs: { description: "The PDF.", min: 1, max: 1, types: ["application/pdf"] },
      steps: [{ id: "text", tool: "pdf-text", inputs: ["$inputs"] }],
      outputs: ["text/text.txt"],
    }));
    const browser = await chromium.launch();
    t.after(() => browser.close());
    const context = await browser.newContext({ viewport: { width, height }, colorScheme: scheme, hasTouch: device === "phone" });
    const page = await context.newPage();
    const problems = [];
    page.on("console", (m) => m.type() === "error" && problems.push(m.text()));
    page.on("pageerror", (e) => problems.push(e.message));
    const look = async (name) => {
      await page.waitForTimeout(300);
      const wide = await page.evaluate(() => document.documentElement.scrollWidth - innerWidth);
      assert.ok(wide <= 0, `${name}: ${wide} px to scroll sideways`);
      const broken = (await page.innerText("body")).match(/\[object|undefined|NaN/);
      assert.equal(broken, null, `${name} shows ${broken}`);
      if (shots) await page.screenshot({ path: `${shots}/console-${name}-${device}-${scheme}.png`, fullPage: true });
    };
    const job = () => page.url().split("#jobs/")[1];
    // The page of this very job: an earlier one may still be on the screen.
    const succeeded = () => page.locator(".detail").filter({ hasText: job() }).locator(".state.succeeded")
      .waitFor({ timeout: 60_000 });

    await page.goto(`${server}/console/`);
    await page.fill("input[type=password]", key);
    await page.keyboard.press("Enter");
    await page.locator("#tabs:not([hidden])").waitFor();

    // Run a tool: choose a file, set a parameter, press Run.
    await page.goto(`${server}/console/#tools`);
    await page.locator('a[href="#tools/pdf-text"]').click();
    await page.locator("form.runner").waitFor();
    await page.getByRole("button", { name: "Run", exact: true }).click();
    await page.locator("#notice").filter({ hasText: "Choose a file first." }).waitFor();
    // Dropped on the page, as from a file manager.
    const dropped = await page.evaluateHandle((bytes) => {
      const data = new DataTransfer();
      data.items.add(new File([new Uint8Array(bytes)], "mill.pdf", { type: "application/pdf" }));
      return data;
    }, [...fs.readFileSync(pdf)]);
    await page.locator(".drop").dispatchEvent("drop", { dataTransfer: dropped });
    await page.locator(".chosen li").filter({ hasText: "mill.pdf" }).waitFor();
    await page.getByLabel("max_pages").fill("50");
    await look("form");
    await page.getByRole("button", { name: "Run", exact: true }).click();

    // Watch it, and take what it made.
    await page.waitForURL(/#jobs\//);
    const first = job();
    await succeeded();
    await page.locator("pre.log").filter({ hasText: "pages in the file" }).waitFor();
    await page.locator("pre.text").filter({ hasText: "mill race" }).waitFor();
    const link = await page.getByRole("link", { name: "Download text.txt" }).getAttribute("href");
    assert.match(await (await fetch(link)).text(), /mill race/);
    await look("job");

    // Run it again with the same file, then with a changed parameter.
    await page.getByRole("button", { name: "Run again" }).click();
    await page.waitForURL((url) => url.hash !== `#jobs/${first}`);
    await succeeded();
    const second = job();
    const [a, b] = await Promise.all([api("GET", `/v1/jobs/${first}`), api("GET", `/v1/jobs/${second}`)]);
    assert.deepEqual([b.inputs, b.params], [a.inputs, a.params]);
    await page.getByRole("link", { name: "Change and run" }).click();
    await page.locator(".kept").waitFor();
    assert.equal(await page.getByLabel("max_pages").inputValue(), "50");
    await page.getByLabel("max_pages").fill("1");
    await page.getByRole("button", { name: "Run", exact: true }).click();
    await page.waitForURL(/#jobs\//);
    await succeeded();
    const third = await api("GET", `/v1/jobs/${job()}`);
    assert.deepEqual([third.inputs, third.params.max_pages], [a.inputs, 1]);

    // Put it on a schedule, pause it, resume it, remove it.
    await page.goto(`${server}/console/#tools/pdf-text`);
    await page.locator("input[type=file]").setInputFiles(pdf);
    await page.getByLabel("Run it on a schedule instead").check();
    const name = `${device}-mornings`;
    await page.getByLabel("Name", { exact: false }).first().fill(name);
    await page.getByLabel("Cron").fill("0 6 * * 1-5");
    await page.getByLabel("Time zone").fill("Asia/Ho_Chi_Minh");
    await look("schedule-form");
    await page.getByRole("button", { name: "Create schedule" }).click();
    await page.waitForURL(`**/console/#schedules/${name}`);
    await page.locator(".times li").nth(4).waitFor();
    assert.match(await page.locator(".times li").first().innerText(), /06:00/);
    await look("schedule");
    await page.getByRole("button", { name: "Pause" }).click();
    await page.locator(".state.paused").waitFor();
    await page.getByRole("button", { name: "Resume" }).click();
    await page.locator(".state.active").waitFor();
    await page.goto(`${server}/console/#schedules`);
    await page.locator(".jobs li").filter({ hasText: name }).waitFor();
    await look("schedules");
    await page.locator(".jobs li a").filter({ hasText: name }).click();
    await page.getByRole("button", { name: "Delete" }).click();
    await page.getByRole("button", { name: "Press again to delete" }).click();
    await page.waitForURL("**/console/#schedules");
    const left = await api("GET", "/v1/schedules");
    assert.ok(!left.schedules.some((s) => s.name === name), "the schedule is still there");

    // A pipeline runs from the same kind of form, and again.
    await page.goto(`${server}/console/#pipelines/read-a-pdf`);
    await page.locator("input[type=file]").setInputFiles(pdf);
    await page.getByRole("button", { name: "Run", exact: true }).click();
    await page.waitForURL(/#runs\//);
    const run = page.url();
    await page.locator("article .bar .state.succeeded").waitFor({ timeout: 60_000 });
    await look("run");
    await page.getByRole("button", { name: "Run again" }).click();
    await page.waitForURL((url) => url.href !== run);
    await page.locator("article .bar .state.succeeded").waitFor({ timeout: 60_000 });

    // A step with parts shows one mark for each, and a run can be stopped.
    const parts = async (name, code, state) => {
      await api("POST", "/v1/pipelines", JSON.stringify({
        name, revision: 1, description: "Runs a piece of Python for each part.",
        inputs: { description: "None.", min: 0, max: 0, types: [] },
        steps: [
          { id: "split", tool: "run-python", params: { code: `import json\njson.dump({"codes": [${JSON.stringify(code)}] * 7}, open("result.json", "w"))` } },
          { id: "piece", tool: "run-python", each: "split.codes", params: { code: "$each" } },
        ],
      }));
      const { id } = await api("POST", "/v1/runs", JSON.stringify({ pipeline: name }));
      await page.goto(`${server}/console/#runs/${id}`);
      await page.locator(`article .bar .state.${state}`).waitFor({ timeout: 90_000 });
      await page.locator(".parts .state").nth(6).waitFor({ timeout: 60_000 });
    };
    await parts(`parts-${device}`, "print('done')", "succeeded");
    assert.equal(await page.locator(".parts a.state.succeeded").count(), 7);
    await look("parts");
    await parts(`stop-${device}`, "import time; time.sleep(50)", "running");
    await page.getByRole("button", { name: "Cancel the run" }).click();
    await page.getByRole("button", { name: "Press again to cancel" }).click();
    await page.locator("article .bar .state.failed").waitFor();
    assert.equal(await page.locator(".parts .state.failed").count(), 7);
    await look("cancelled");

    for (const tab of ["jobs", "tools", "pipelines", "keys", "audit"]) {
      await page.goto(`${server}/console/#${tab}`);
      await page.waitForLoadState("networkidle");
      await look(tab);
    }
    assert.deepEqual(problems, []);
  });
}
