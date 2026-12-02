"""Kernelspecs "watsonx.data Spark · <lab> (<engine>)" – one per running Spark lab.

Shared by the JupyterLab server extension and the standalone `wxd-hub` (for Zeppelin and other Jupyter
clients). The kernels themselves (remote_kernel.py) run through whichever lab hub is serving.
"""
from __future__ import annotations

import json
import shutil
import sys
from pathlib import Path

from . import labsession as L


def kernels_dir() -> Path:
    from jupyter_core.paths import jupyter_data_dir

    return Path(jupyter_data_dir()) / "kernels"


def lab_kernel_name(lab: str) -> str:
    return L.LAB_KERNEL_PREFIX + "".join(ch for ch in lab.lower() if ch.isalnum())[:12]


ALIAS = "wxd-lab"  # stable kernel name for the default lab (wxd-hub serve --lab), used by Zeppelin's %wxd


def write_lab_spec(engine: str, engine_name: str, lab: str, name: str, kernel: str | None = None) -> str:
    kernel = kernel or lab_kernel_name(lab)
    spec = {"argv": [sys.executable, "-m", "jupyterlab_wxd.remote_kernel", "-f", "{connection_file}",
                     "--engine", engine, "--lab", lab],
            "display_name": f"{L.LAB_KERNEL_TITLE} · {name} ({engine_name})"
                            + (" – default" if kernel == ALIAS else ""), "language": "python",
            "interrupt_mode": "message",  # interrupts travel to the lab over the control channel
            "metadata": {"debugger": False, "wxd": {"engine": engine, "lab": lab}}}
    path = kernels_dir() / kernel / "kernel.json"
    text = json.dumps(spec, indent=1)
    if not path.exists() or path.read_text() != text:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    return kernel


def sync(client, engines: list[dict], previous: dict, log=None, default_lab: str | None = None) -> dict:
    """Write a kernelspec per running lab (client given) and remove the others; returns
    {kernel name: {engine, engine_name, id, name, root}}. With client None, removes them all.
    default_lab (a lab id or name; "" = the only running lab): also keep the alias kernel "wxd-lab" for it."""
    wanted: dict[str, dict] = {}
    if client is not None:
        for e in engines:
            try:
                labs = client.list_labs(e["id"])
            except Exception:  # noqa: BLE001 - e.g. no permission, or a blip: keep what we had
                wanted.update({k: v for k, v in previous.items() if v["engine"] == e["id"]})
                continue
            for x in labs:
                if L.is_running(x):
                    lab = L.lab_id(x)
                    kernel = write_lab_spec(e["id"], e["name"], lab, L.lab_name(x))
                    wanted[kernel] = {"engine": e["id"], "engine_name": e["name"], "id": lab,
                                      "name": L.lab_name(x), "root": previous.get(kernel, {}).get("root")}
    if default_lab is not None and wanted:
        labs = list(wanted.values())
        target = next((v for v in labs if default_lab in (v["id"], v["name"])), None) if default_lab else \
            (labs[0] if len(labs) == 1 else None)
        if target:
            write_lab_spec(target["engine"], target["engine_name"], target["id"], target["name"], kernel=ALIAS)
            wanted[ALIAS] = {**target, "alias": True}
        elif log:
            log.warning("no default lab for the %s kernel: %s", ALIAS,
                        f"{default_lab!r} is not running" if default_lab else "several labs are running – pass --lab")
    d = kernels_dir()
    if d.exists():
        for p in d.iterdir():
            if (p.name == L.LAB_KERNEL_PREFIX.rstrip("-") or p.name.startswith(L.LAB_KERNEL_PREFIX)) \
                    and p.name not in wanted:
                shutil.rmtree(p, ignore_errors=True)
                if log:
                    log.info("wxd: removed kernelspec %s", p.name)
    return wanted
