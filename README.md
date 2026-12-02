# jupyterlab-wxd

watsonx.data for **any** JupyterLab 4: a *watsonx.data* sidebar that connects to an instance with an
IBM Cloud API key + instance CRN, lists its catalogs, Spark engines and Spark labs, and runs your
notebook on a Spark lab with `spark` connected to the catalogs you tick.

```bash
pip install git+https://github.com/rkarthik29/jupyterlab_wxd.git     # JupyterLab 4.x
jupyter lab
```

or from a clone: `pip install .`. The sidebar is prebuilt (`labextension/`), so Node.js isn't needed to install.

1. Click the database icon in the left bar.
2. Enter the API key and instance CRN → **Connect** (the base URL comes from the CRN's region). With
   **Remember on this computer** (on by default) the connection is saved in `~/.wxd/connections.json` – folder
   and file readable only by your user, key in plain text there, never sent to the browser – and next time you
   pick it under *Saved connections* and click **Connect**. **Forget** deletes it from the file
   (`WXD_CONNECTIONS_FILE` sets another location).
3. Pick a Spark engine and a running Spark lab (or create one), tick catalogs.
   - **➕ Create a new engine…** in the engine list: name, Spark version, home storage and capacity –
     *on-demand* (node flavour + cores/memory limit) or *dedicated* (flavour + min/max nodes, with the RU cost).
     watsonx.data ignores capacity at create time, so it is applied right after the engine is created.
   - **➕ Create a new lab…** in the lab list: driver size, executor size (the cpu/memory pairs the instance
     allows, from `GET /v3/spark_engines/spark_tshirt_sizes`) and number of executors, with the total shown.
   - **Capacity** next to the engine: see its capacities, change the on-demand limit or add dedicated capacity.
   - Both need the matching permissions on the instance; without them watsonx.data's 401/403 is shown in the
     sidebar. Creating anything asks for a confirmation tick first.
4. **Launch Spark for this notebook** – the notebook switches to that lab's kernel. `spark` is ready for the
   ticked catalogs (none ticked = all) and starts on first use; `wxd.catalogs()`, `wxd.connect(...)` work as in
   the lab. The sidebar's *Notebook* section adds catalogs later.

**Kernels per lab.** While connected, every running lab is also in the kernel list (launcher, *Kernel ▸ Change
Kernel*) as **watsonx.data Spark · &lt;lab&gt; (&lt;engine&gt;)** – just pick it. The list follows the labs (checked
every 30 s): labs that start appear, labs that stop disappear.

**One Spark session per lab.** A lab pins the Spark driver's ports (`spark.driver.port 6067`), so only one
notebook in a lab can have a running SparkSession; a second driver would get other ports its executors can't
reach. Several notebooks can be open on a lab, but the second one to use `spark` gets a clear error – shut down
the first notebook's kernel, or use another lab.

## Zeppelin (and other Jupyter clients)

Zeppelin runs these kernels too – no JupyterLab needed – through a `%wxd` interpreter, so paragraphs don't need
a prefix. Install the package into the Python that Zeppelin's Jupyter interpreter uses (it already needs
`jupyter-client`, `grpcio`, `protobuf`, `ipykernel`), add the interpreter, and run the lab hub as the same user
as Zeppelin:

```bash
pip install git+https://github.com/rkarthik29/jupyterlab_wxd.git
wxd-hub install-zeppelin /opt/zeppelin      # as the owner of the Zeppelin install; then restart Zeppelin
wxd-hub login                               # API key + instance CRN, saved in ~/.wxd/connections.json
wxd-hub serve --catalogs iceberg_demo       # keep running (--lab NAME when several labs run)
```

Create a note with **wxd** as its default interpreter and write plain Python – it runs in the Spark lab:

```
spark.sql("SHOW TABLES IN iceberg_demo.tpcds_sf10").show()
```

(`%wxd` works in other notes.) The interpreter's kernel is its setting `wxd.kernel` (Interpreter → wxd): the
default `wxd-lab` is the hub's default lab – the only running lab, or `--lab NAME` – and `wxd-lab-<lab id>`
picks a specific one (`wxd-hub status` lists them; `%jupyter(kernel=wxd-lab-<lab id>)` also works). `spark` is
ready for the `--catalogs` (default: all; change with `wxd-hub catalogs a,b`); `wxd.catalogs()` and
`wxd.connect(...)` work as in JupyterLab.

`%wxd` is a 10-line subclass of Zeppelin's own Jupyter kernel interpreter (`zeppelin/src`, prebuilt in
`jupyterlab_wxd/zeppelin/wxd-zeppelin.jar` for Zeppelin 0.12 / Java 11). The same kernels work from VS Code,
`jupyter console` or any Jupyter client; `wxd-hub serve` also takes `WXD_API_KEY` / `WXD_INSTANCE_CRN` instead of
a saved connection. Like the sidebar, the hub keeps one connection per lab, so don't use the same lab from
JupyterLab's sidebar and `wxd-hub` at the same time. The hub listens on `~/.wxd/hub.sock` (owner-only); set
`WXD_BROKER` for both the hub and Zeppelin to use another path.

Tested with the `apache/zeppelin:0.12.0` image (Python 3.9).

## How it works

```
JupyterLab (browser) ──/wxd/api──▶ Jupyter server extension ──REST──▶ watsonx.data
        │ ZMQ                              (API key in memory)
        ▼
 "watsonx.data Spark (lab)" kernel process ──WebSocket gateway + SSH──▶ Spark lab
   (local ports, relayed over SSH)                                       └ ipykernel + wxd helper + Spark
```

- The server extension makes the IBM Cloud calls (browsers can't, because of CORS). The connection lives in
  the Jupyter server's memory (and in `~/.wxd/connections.json` if remembered). In the lab the key is only in
  the kernel's environment.
- **One connection per lab.** watsonx.data's lab gateway keeps only the newest connection to a lab alive (an
  older one stops carrying data about 30 s after another opens). So the Jupyter server holds one connection per
  lab (`hub.py`) and every kernel on that lab goes through it; it reconnects if the connection drops (kernels
  keep running in the lab, a request in flight at that moment can be lost). Don't open the same lab from the
  Streamlit app's embedded JupyterLab, or a second JupyterLab, at the same time – they take the connection over.
- A kernel process asks the hub (over a private unix socket) to start `ipykernel` in the lab with the notebook's
  connection key; the hub forwards its five ports. When the kernel process exits or is killed, the hub stops
  that kernel and its Spark driver; a heartbeat watchdog in the lab does the same if the Jupyter server goes away.
- Catalog access uses the Spark conf only (metastore over HTTPS + bucket access signed by watsonx.data) –
  nothing is associated with the engine.
- Code runs in the lab: paths like `open("data.csv")` refer to the lab's files (`/home/spark/shared`).
- A Spark lab is a small standalone cluster: one running SparkSession takes its executors.

Inside a Spark lab's own JupyterLab (as started by the
[watsonx.data dynamic Spark demo](https://github.com/rkarthik29/watsonx_data_dynamic_spark_engine) app) the same
sidebar shows only the notebook section, working with the lab's *watsonx.data Spark* kernels.

## Build

Needs Node.js. The labextension is prebuilt in `labextension/`; to rebuild it:

```bash
pip install jupyterlab==4.6.4 jupyter_builder==1.3.0
npm install && npx tsc && jupyter labextension build .
```
