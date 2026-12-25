"""Does what each job's file says: "refuse" the input, "die" with the whole
program, "sleep" two seconds, or anything else, which succeeds. A result says how
many jobs were taken together."""

import os
import time

import millrace


def run(jobs):
    said = [job.inputs[0].read_text().split()[0] for job in jobs]
    if "die" in said:
        os._exit(1)
    if "sleep" in said:
        time.sleep(2)
    for job in jobs:
        job.log(f"taken with {len(jobs) - 1} others")
    return [millrace.Refused("no", "refused") if word == "refuse" else {"together": len(jobs)} for word in said]


millrace.serve_batch(run)
