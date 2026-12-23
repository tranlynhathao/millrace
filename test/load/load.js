// Offered load at a fixed rate, whether or not the service keeps up:
//
//   k6 run -e RATE=2 -e DURATION=60s test/load/load.js
//
// An arrival rate, not a loop of waiting users: users who wait for their answer slow
// down with the service and hide the queue that builds up.

import { check, fail, sleep } from "k6";
import http from "k6/http";
import { Counter, Trend } from "k6/metrics";

const SERVER = __ENV.MILLRACE_SERVER || "http://localhost:58080";
const headers = { Authorization: `Bearer ${__ENV.MILLRACE_KEY || "millrace-dev-key"}`, "Content-Type": "application/json" };
const RATE = Number(__ENV.RATE || 1);
const PHOTOS = __ENV.PHOTOS || "../../tools/panorama/seam/test-images/small";
const photos = ["img1.jpg", "img2.jpg"].map((name) => open(`${PHOTOS}/${name}`, "b"));

const latency = new Trend("job_latency", true);
const finished = new Counter("jobs_finished");

export const options = {
  scenarios: {
    jobs: {
      executor: "constant-arrival-rate",
      rate: Math.round(RATE * 60),
      timeUnit: "1m",
      duration: __ENV.DURATION || "60s",
      preAllocatedVUs: Math.ceil(RATE * 30),
      maxVUs: Math.ceil(RATE * 120),
      gracefulStop: "60s",
    },
  },
  thresholds: {
    checks: ["rate>0.995"],
    job_latency: ["p(95)<30000"],
    dropped_iterations: ["count==0"],
  },
  summaryTrendStats: ["med", "p(95)", "p(99)", "max"],
};

export function setup() {
  const reply = http.post(`${SERVER}/v1/uploads`, JSON.stringify({ count: photos.length }), { headers });
  if (reply.status !== 201) fail(`uploads: ${reply.status} ${reply.body}`);
  return reply.json("uploads").map((upload, i) => {
    const put = http.request(upload.method, upload.url, photos[i]);
    if (put.status !== 200) fail(`upload ${i + 1}: ${put.status}`);
    return upload.key;
  });
}

export default function (inputs) {
  const reply = http.post(`${SERVER}/v1/jobs`, JSON.stringify({ tool: "panorama", inputs }), { headers });
  if (!check(reply, { accepted: (r) => r.status === 202 })) return;
  const url = `${SERVER}/v1/jobs/${reply.json("id")}`;
  for (;;) {
    sleep(1);
    const job = http.get(url, { headers, tags: { name: "GET /v1/jobs/{id}" } });
    if (job.status === 429) continue; // all users share one key here, and so its rate limit
    const state = job.status === 200 ? job.json("state") : "unknown";
    if (state === "queued" || state === "running") continue;
    check(state, { succeeded: (s) => s === "succeeded" });
    latency.add(new Date(job.json("finished_at")) - new Date(job.json("created_at")));
    finished.add(1);
    return;
  }
}
