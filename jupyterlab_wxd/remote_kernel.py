"""The "watsonx.data Spark · <lab>" kernel process.

Jupyter (or Zeppelin's Jupyter interpreter) starts it with a connection file. It asks a lab hub (hub.py) –
the JupyterLab server extension's (socket in WXD_BROKER) or a standalone `wxd-hub serve` (~/.wxd/hub.sock) –
to start an IPython kernel in the Spark lab with that connection file;
the hub forwards the five ports. This process then just stays alive: when it exits or is killed, the hub
stops the kernel in the lab. If the kernel in the lab exits, the hub says so and this process exits too
(Jupyter then sees the kernel die and restarts it).
"""
from __future__ import annotations

import argparse
import json
import os
import signal
import socket
import sys


def log(msg: str):
    print(f"[wxd-lab] {msg}", file=sys.stderr, flush=True)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("-f", dest="connection_file", required=True)
    ap.add_argument("--engine", required=True)
    ap.add_argument("--lab", required=True)
    args = ap.parse_args(argv)

    # JupyterLab's server extension sets WXD_BROKER for its kernels; elsewhere (Zeppelin, VS Code, …) the
    # standalone `wxd-hub serve` listens on ~/.wxd/hub.sock
    path = os.environ.get("WXD_BROKER") or os.path.expanduser("~/.wxd/hub.sock")
    if not os.path.exists(path):
        log("No watsonx.data lab hub is running. In JupyterLab, connect in the watsonx.data sidebar; elsewhere "
            "(e.g. Zeppelin) start one with:  wxd-hub serve")
        sys.exit(1)
    signal.signal(signal.SIGINT, signal.SIG_IGN)  # interrupts arrive as messages and go to the lab
    signal.signal(signal.SIGTERM, lambda *_: os._exit(0))  # closing the socket stops the kernel in the lab

    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    s.connect(path)
    s.sendall((json.dumps({"op": "start", "engine": args.engine, "lab": args.lab,
                           "connection_file": os.path.abspath(args.connection_file)}) + "\n").encode())
    f = s.makefile("r")
    reply = json.loads(f.readline() or '{"ok": false, "error": "no reply from the Jupyter server"}')
    if not reply.get("ok"):
        log(f"could not start the kernel in Spark lab {args.lab}: {reply.get('error')}")
        sys.exit(1)
    log(f"kernel running in Spark lab {args.lab} (pid {reply.get('pid')})")
    line = f.readline()  # blocks while the kernel runs
    tail = (json.loads(line).get("exited") or "") if line.strip() else ""
    log("the kernel in the lab has exited" + (f":\n{tail}" if tail.strip() else ""))
    sys.exit(0)


if __name__ == "__main__":
    main()
