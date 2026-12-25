import hashlib
import hmac
import json
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import millrace_client

HERE = Path(__file__).parent

TOOL = """
import millrace

def run(params, inputs, out):
    print("libraries print, and that must not reach the worker as an answer")
    millrace.progress(40)
    if params["refuse"]:
        raise millrace.Refused("no_good", "not this one")
    return {"files": len(inputs)}

millrace.serve(run)
"""


class Fake(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(404)
        self.end_headers()
        self.wfile.write(json.dumps({"title": "no such job"}).encode())

    def log_message(self, *args):
        pass


class Tests(unittest.TestCase):
    def test_a_tool_answers_each_job(self):
        with tempfile.TemporaryDirectory() as folder:
            script = Path(folder, "tool.py")
            script.write_text(TOOL)
            jobs = [{"params": {"refuse": r}, "inputs": ["a"], "out": folder} for r in (False, True)]
            done = subprocess.run([sys.executable, script], input="".join(json.dumps(j) + "\n" for j in jobs),
                                  capture_output=True, text=True, env={"PYTHONPATH": str(HERE)}, check=True)
        said = [json.loads(line) for line in done.stdout.splitlines()]
        self.assertEqual(said[0], {"ready": True})
        self.assertEqual(said[1], {"log": "libraries print, and that must not reach the worker as an answer"})
        self.assertEqual(said[2], {"progress": 40})
        self.assertEqual(said[3], {"result": {"files": 1}})
        self.assertEqual(said[-1]["error"], {"kind": "no_good", "message": "not this one", "final": True})

    def test_the_client_reports_a_problem(self):
        server = ThreadingHTTPServer(("127.0.0.1", 0), Fake)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        client = millrace_client.Client(f"http://127.0.0.1:{server.server_port}", "k")
        with self.assertRaises(millrace_client.Error) as raised:
            client.job("x")
        self.assertEqual(raised.exception.status, 404)

    def test_webhook_signature(self):
        body = b'{"a":1}'
        now = str(int(time.time()))
        good = f"t={now},v1=" + hmac.new(b"whsec_test", now.encode() + b"." + body, hashlib.sha256).hexdigest()
        millrace_client.verify_webhook("whsec_test", good, body)
        for bad in (good.replace("v1=", "v1=0"), "t=1,v1=00", ""):
            with self.assertRaises(ValueError):
                millrace_client.verify_webhook("whsec_test", bad, body)


if __name__ == "__main__":
    unittest.main()
