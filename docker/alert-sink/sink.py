"""Alertmanager webhook receiver for the lab: appends each notification to a JSONL file.

Standard library only. Each line is {"received_at": <unix seconds>, "payload": <webhook body>}.
"""

import json
import os
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

OUT = os.environ.get("ALERT_LOG", "/data/alerts.jsonl")
MAX_BODY = 1_000_000


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        if length <= 0 or length > MAX_BODY:
            self.send_response(400)
            self.end_headers()
            return
        try:
            payload = json.loads(self.rfile.read(length))
        except json.JSONDecodeError:
            self.send_response(400)
            self.end_headers()
            return
        with open(OUT, "a", encoding="utf-8") as f:
            f.write(json.dumps({"received_at": time.time(), "payload": payload}) + "\n")
        for alert in payload.get("alerts", []):
            print(f"{alert.get('status')} {alert.get('labels', {}).get('alertname')}", flush=True)
        self.send_response(200)
        self.end_headers()

    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"ok\n")

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    HTTPServer(("0.0.0.0", 9095), Handler).serve_forever()
