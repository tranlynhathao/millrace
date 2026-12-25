import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

TOOL = """
import sys
sys.path.insert(0, {sdk!r})
import millrace

def run(jobs):
    words = [job.params["word"] for job in jobs]
    if "break" in words:
        raise RuntimeError("the model does not like it")
    millrace.progress(50)  # with several jobs at hand, whose would it be?
    for job in jobs:
        print("printed")
        job.log("mine")
    return [millrace.Refused("no", "refused") if w == "refuse" else {{"together": len(jobs)}} for w in words]

millrace.serve_batch(run)
"""


class BatchTest(unittest.TestCase):
    def ask(self, *words):
        with tempfile.TemporaryDirectory() as folder:
            program = Path(folder, "main.py")
            program.write_text(TOOL.format(sdk=str(Path(__file__).parent)))
            batch = [{"params": {"word": w}, "inputs": [], "out": folder} for w in words]
            done = subprocess.run([sys.executable, str(program)], input=json.dumps({"batch": batch}) + "\n",
                                  capture_output=True, text=True, timeout=30, check=True)
        lines = [json.loads(line) for line in done.stdout.splitlines()]
        self.assertEqual(lines[0], {"ready": True})
        return lines[1:-1], lines[-1]["results"]

    def test_each_job_has_its_own_answer_and_log(self):
        said, results = self.ask("a", "refuse", "c")
        self.assertEqual(results[0], {"result": {"together": 3}})
        self.assertEqual(results[1]["error"], {"kind": "no", "message": "refused", "final": True})
        # What was printed with three jobs at hand is in none of their logs.
        self.assertEqual(said, [{"job": i, "log": "mine"} for i in range(3)])

    def test_one_job_alone_has_the_tools_progress(self):
        said, _ = self.ask("a")
        self.assertIn({"job": 0, "progress": 50}, said)

    def test_without_batch_in_the_manifest_a_job_is_a_line(self):
        with tempfile.TemporaryDirectory() as folder:
            program = Path(folder, "main.py")
            program.write_text(TOOL.format(sdk=str(Path(__file__).parent)))
            job = {"params": {"word": "a"}, "inputs": [], "out": folder}
            done = subprocess.run([sys.executable, str(program)], input=json.dumps(job) + "\n",
                                  capture_output=True, text=True, timeout=30, check=True)
        self.assertEqual(json.loads(done.stdout.splitlines()[-1]), {"result": {"together": 1}})

    def test_a_batch_that_raises_is_tried_one_by_one(self):
        said, results = self.ask("a", "break", "c")
        self.assertEqual([("result" in r) for r in results], [True, False, True])
        self.assertEqual(results[2], {"result": {"together": 1}})
        self.assertFalse(results[1]["error"]["final"])
        self.assertIn({"job": 2, "log": "printed"}, said)


if __name__ == "__main__":
    unittest.main()
