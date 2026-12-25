// Screenshots of the console on the running service, and a check that it works
// in a browser against the real object store: no error, nothing to scroll
// sideways. Run it after the recordings and a pdf-text job:
//
//   node demo/record/console.js runs
const { chromium } = require("playwright");

const out = process.argv[2] || "runs";
const server = "http://localhost:58080";
const key = "millrace-dev-key";
const get = async (path) => {
  const answer = await fetch(server + path, { headers: { Authorization: `Bearer ${key}` } });
  if (!answer.ok) throw new Error(`${path}: ${answer.status}`);
  return answer.json();
};

(async () => {
  const [job] = (await get("/v1/jobs?tool=pdf-text&limit=1")).jobs;
  // The first of the recorded runs: nothing in it came from the cache.
  const run = (await get("/v1/runs?limit=50")).runs.filter((r) => r.pipeline === "skyline").at(-1);
  const pages = { jobs: `jobs/${job.id}`, run: `runs/${run.id}`, tools: "tools", pipelines: "pipelines", keys: "keys", audit: "audit" };
  const problems = [];
  const browser = await chromium.launch();
  for (const [width, height] of [[1280, 800], [390, 844]]) {
    for (const scheme of ["light", "dark"]) {
      const page = await browser.newPage({ viewport: { width, height }, colorScheme: scheme, deviceScaleFactor: 2 });
      page.on("console", (m) => m.type() === "error" && problems.push(`${width} ${scheme}: ${m.text()}`));
      page.on("pageerror", (e) => problems.push(`${width} ${scheme}: ${e.message}`));
      await page.goto(`${server}/console/`);
      await page.fill("input[type=password]", key);
      await page.keyboard.press("Enter");
      await page.waitForSelector("#tabs:not([hidden])");
      for (const [name, hash] of Object.entries(pages)) {
        await page.goto(`${server}/console/#${hash}`);
        await page.waitForLoadState("networkidle");
        await page.waitForTimeout(800);
        const { wide, text } = await page.evaluate(() => ({
          wide: document.documentElement.scrollWidth - innerWidth,
          text: document.body.innerText,
        }));
        if (wide > 0) problems.push(`${width} ${scheme} ${name}: ${wide} px to scroll sideways`);
        const broken = text.match(/\[object|undefined|NaN/);
        if (broken) problems.push(`${width} ${scheme} ${name}: shows ${broken[0]}`);
        await page.screenshot({ path: `${out}/console-${name}-${width}-${scheme}.png` });
      }
      await page.close();
    }
  }
  await browser.close();
  if (problems.length) {
    console.error(problems.join("\n"));
    process.exit(1);
  }
  console.log("no console errors, nothing to scroll sideways");
})();
