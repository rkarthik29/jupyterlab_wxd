"""wxd-hub – watsonx.data Spark lab kernels without JupyterLab (Zeppelin, VS Code, jupyter console, …).

    wxd-hub login                     save a connection (asks for API key + instance CRN)
    wxd-hub serve [--connection N]    run the lab hub; keeps a kernel per running Spark lab
                  [--catalogs a,b]    catalogs `spark` is ready for in new kernels (default: all)
                  [--lab NAME|ID]     lab behind the alias kernel "wxd-lab" (default: the only running lab)
    wxd-hub install-zeppelin [DIR]    add the %wxd interpreter to Zeppelin (default DIR: $ZEPPELIN_HOME)
    wxd-hub status                    what the running hub serves
    wxd-hub catalogs a,b              change the catalogs for new kernels ("" = all)

While `serve` runs, every running lab is a Jupyter kernel named wxd-lab-<lab id>, and "wxd-lab" is the
default lab. In Zeppelin, after `wxd-hub install-zeppelin` and a restart:
    %wxd
    spark.sql("SHOW NAMESPACES IN iceberg_demo").show()
(or with %wxd as the note's default interpreter, no prefix at all; %jupyter(kernel=wxd-lab-<lab id>) works too)

watsonx.data's lab gateway keeps only the newest connection to a lab alive, so run one hub per user and don't
use the same lab from JupyterLab's sidebar at the same time.
"""
from __future__ import annotations

import argparse
import getpass
import json
import logging
import os
import signal
import socket
import sys
import threading
import time

from . import VENDOR  # noqa: F401 - puts the watsonx.data modules on sys.path
import wxd_client as wc

from . import hub as H
from . import saved, specs

# the kernels look here too (remote_kernel.py); WXD_BROKER overrides it for both
SOCKET = os.environ.get("WXD_BROKER") or os.path.expanduser("~/.wxd/hub.sock")
SYNC_SECONDS = 30
log = logging.getLogger("wxd-hub")


def _client_from(args) -> wc.WxdClient:
    key, crn, base = os.environ.get("WXD_API_KEY"), os.environ.get("WXD_INSTANCE_CRN"), os.environ.get("WXD_BASE_URL")
    if not (key and crn):
        data = saved.load()
        name = args.connection or data.get("last")
        conn = data["connections"].get(name) if name else None
        if not conn:
            sys.exit("No connection: run `wxd-hub login`, pass --connection NAME, or set WXD_API_KEY and "
                     "WXD_INSTANCE_CRN.")
        key, crn, base = conn["api_key"], conn["crn"], conn.get("base_url")
        log.info("using saved connection %r", name)
    base = (base or wc.base_url_for_region(wc.region_from_crn(crn) or "")).rstrip("/")
    client = wc.WxdClient(api_key=key, instance_crn=crn, base_url=base)
    client.token()  # checks the key
    return client


def _request(op: dict) -> dict:
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        s.connect(SOCKET)
    except OSError:
        sys.exit("wxd-hub is not running (start it with `wxd-hub serve`).")
    s.sendall((json.dumps(op) + "\n").encode())
    return json.loads(s.makefile("r").readline() or "{}")


def cmd_login(args):
    crn = args.crn or input("watsonx.data instance CRN: ").strip()
    key = getpass.getpass("IBM Cloud API key (saved in ~/.wxd/connections.json, readable only by you): ").strip()
    region = wc.region_from_crn(crn)
    base = (args.base_url or (wc.base_url_for_region(region) if region else "")).rstrip("/")
    if not base:
        sys.exit("That doesn't look like a watsonx.data CRN (crn:v1:bluemix:public:lakehouse:<region>:…).")
    client = wc.WxdClient(api_key=key, instance_crn=crn, base_url=base)
    client.token()
    user = client.identity().get("email")
    name = args.name or f"{user or 'watsonx.data'} · {region or base}"
    saved.save(name, key, crn, base)
    print(f"Saved connection {name!r}. Start the hub with:  wxd-hub serve")


def cmd_serve(args):
    if os.path.exists(SOCKET):
        try:
            probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            probe.connect(SOCKET)
            probe.close()
            sys.exit(f"wxd-hub is already running ({SOCKET}).")
        except OSError:
            os.unlink(SOCKET)  # left by a hub that didn't stop cleanly
    client = _client_from(args)
    state = {"client": client, "user": client.identity().get("email"),
             "engines": [{"id": wc.engine_id(e), "name": wc.engine_name(e)} for e in client.list_spark_engines()],
             "catalogs": [x for x in (args.catalogs or "").split(",") if x], "kernels": {}}

    def sync():
        state["kernels"] = specs.sync(client, state["engines"], state["kernels"], log, default_lab=args.lab or "")

    def status(_req):
        return {"user": state["user"], "crn": client.instance_crn, "catalogs": state["catalogs"] or ["(all)"],
                "kernels": state["kernels"]}

    def set_catalogs(req):
        state["catalogs"] = [x for x in req.get("catalogs") or [] if x]
        return status(req)

    if len(SOCKET.encode()) > 100:
        sys.exit(f"The socket path {SOCKET} is too long for this OS (about 100 characters at most): set "
                 "WXD_BROKER to a shorter path, for wxd-hub and for the Jupyter/Zeppelin process alike.")
    os.makedirs(os.path.dirname(SOCKET), mode=0o700, exist_ok=True)
    broker = H.Broker(SOCKET, lambda: client, lambda: ",".join(state["catalogs"]) or "*", log,
                      ops={"status": status, "catalogs": set_catalogs})
    sync()
    log.info("serving watsonx.data lab kernels for %s – %d running lab(s):", state["user"],
             len([v for v in state["kernels"].values() if not v.get("alias")]))
    for k, v in state["kernels"].items():
        log.info("  %%jupyter(kernel=%s)   # %s on %s%s", k, v["name"], v["engine_name"],
                 "  ← default: %wxd" if v.get("alias") else "")

    stop = threading.Event()

    def shutdown(*_):
        stop.set()

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)
    while not stop.wait(SYNC_SECONDS):
        try:
            before = set(state["kernels"])
            state["engines"] = [{"id": wc.engine_id(e), "name": wc.engine_name(e)} for e in client.list_spark_engines()]
            sync()
            for k in set(state["kernels"]) - before:
                log.info("lab ready: %%jupyter(kernel=%s)   # %s", k, state["kernels"][k]["name"])
        except Exception as e:  # noqa: BLE001 - try again next time
            log.warning("could not refresh labs: %s", e)
    log.info("stopping: lab kernels and their Spark drivers…")
    H.stop_all("wxd-hub stopped")
    specs.sync(None, [], {}, log)  # the kernels can't run without the hub
    broker.close()


def cmd_status(_args):
    r = _request({"op": "status"})
    print(f"{r.get('user')}  ·  catalogs for new kernels: {', '.join(r.get('catalogs') or [])}")
    for k, v in (r.get("kernels") or {}).items():
        print(f"  %jupyter(kernel={k})   # {v['name']} on {v['engine_name']}"
              + ("   ← default lab, used by %wxd" if v.get("alias") else ""))
    if not r.get("kernels"):
        print("  no running Spark labs")


def cmd_catalogs(args):
    r = _request({"op": "catalogs", "catalogs": args.catalogs.split(",") if args.catalogs else []})
    print("catalogs for new kernels:", ", ".join(r.get("catalogs") or []))


def cmd_install_zeppelin(args):
    """Create <zeppelin>/interpreter/wxd: Zeppelin's Jupyter interpreter jars + the %wxd class + its settings."""
    import glob
    import shutil
    from pathlib import Path

    home = Path(args.dir or os.environ.get("ZEPPELIN_HOME") or "")
    jupyter = home / "interpreter" / "jupyter"
    if not jupyter.is_dir():
        sys.exit(f"No Zeppelin Jupyter interpreter at {jupyter} – pass the Zeppelin directory (or set ZEPPELIN_HOME).")
    dest = home / "interpreter" / "wxd"
    try:
        dest.mkdir(exist_ok=True)
    except PermissionError:
        sys.exit(f"No permission to write {dest} – run this as the user that owns the Zeppelin installation.")
    for jar in glob.glob(str(jupyter / "*.jar")):
        shutil.copy2(jar, dest)
    here = Path(__file__).resolve().parent / "zeppelin"
    shutil.copy2(here / "wxd-zeppelin.jar", dest)
    shutil.copy2(here / "interpreter-setting.json", dest)  # the folder's file wins over the jars' own
    print(f"Installed the %wxd interpreter in {dest}. Restart Zeppelin, then in a paragraph:\n"
          "    %wxd\n    spark.sql('SHOW NAMESPACES IN <catalog>').show()\n"
          "Its kernel is the setting wxd.kernel (default wxd-lab = the lab of `wxd-hub serve --lab`).")


def main(argv=None):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%H:%M:%S")
    logging.getLogger("paramiko").setLevel(logging.WARNING)
    ap = argparse.ArgumentParser(prog="wxd-hub", description="watsonx.data Spark lab kernels for any Jupyter client")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("login", help="save a connection")
    p.add_argument("--crn")
    p.add_argument("--name")
    p.add_argument("--base-url")
    p.set_defaults(fn=cmd_login)
    p = sub.add_parser("serve", help="run the lab hub")
    p.add_argument("--connection", help="saved connection name (default: the last one used)")
    p.add_argument("--catalogs", help="comma-separated catalogs for `spark` (default: all)")
    p.add_argument("--lab", help='lab (name or id) behind the "wxd-lab" kernel (default: the only running lab)')
    p.set_defaults(fn=cmd_serve)
    p = sub.add_parser("install-zeppelin", help="add the %%wxd interpreter to Zeppelin")
    p.add_argument("dir", nargs="?", help="Zeppelin directory (default: $ZEPPELIN_HOME)")
    p.set_defaults(fn=cmd_install_zeppelin)
    sub.add_parser("status", help="what the running hub serves").set_defaults(fn=cmd_status)
    p = sub.add_parser("catalogs", help="catalogs for new kernels")
    p.add_argument("catalogs", nargs="?", default="")
    p.set_defaults(fn=cmd_catalogs)
    args = ap.parse_args(argv)
    args.fn(args)


if __name__ == "__main__":
    main()
