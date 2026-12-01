Shared modules, copied from the watsonx.data dynamic Spark demo
(https://github.com/rkarthik29/watsonx_data_dynamic_spark_engine):

- `wxd_client.py` – watsonx.data REST client (catalogs, engines, labs, capacity)
- `wxd_conf.py` – Spark conf for catalog access (metastore over HTTPS, bucket access via watsonx.data)
- `wxd_lab.py` – Spark lab gateway (WebSocket ⇄ SSH) and remote commands
- `wxd_kernel.py` – the `wxd` helper copied into each lab and loaded by the lab kernels

They are imported as top-level modules (`jupyterlab_wxd/__init__.py` puts this folder on `sys.path`).
