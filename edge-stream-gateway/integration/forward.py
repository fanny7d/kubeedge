"""Exercise a real kubectl listener twice. Requires an explicit client context."""
import argparse
import http.client
import os
import re
import select
import signal
import subprocess

parser = argparse.ArgumentParser()
parser.add_argument("--context", required=True)
parser.add_argument("--uid", required=True)
args = parser.parse_args()

for mode in ("true", "false"):
    cmd = ["kubectl", "--context", args.context, "-n", "edge-stream-pre",
           "port-forward", "pod/stream-probe", "--address=127.0.0.1", ":8080"]
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True,
                            env={**os.environ, "KUBECTL_PORT_FORWARD_WEBSOCKETS": mode})
    try:
        if not select.select([proc.stdout], [], [], 12)[0]:
            raise TimeoutError("port-forward handshake timeout")
        line = proc.stdout.readline()
        match = re.match(r"Forwarding from 127\.0\.0\.1:(\d+) -> 8080", line)
        if not match:
            raise RuntimeError(f"no listener: {line}")
        for n in range(2):
            client = http.client.HTTPConnection("127.0.0.1", int(match[1]), timeout=10)
            try:
                client.request("GET", "/")
                res = client.getresponse()
                data = res.read(256).decode().strip()
                if res.status != 200 or data != "forward-ok " + args.uid:
                    raise RuntimeError(f"{res.status} unexpected backend response")
                print("websockets", mode, "connection", n+1, data, flush=True)
            finally:
                client.close()
    finally:
        proc.send_signal(signal.SIGINT)
        try:
            proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
