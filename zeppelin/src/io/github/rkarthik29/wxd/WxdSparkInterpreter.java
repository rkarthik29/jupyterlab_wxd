package io.github.rkarthik29.wxd;

import java.util.Properties;

import org.apache.zeppelin.jupyter.JupyterKernelInterpreter;

/**
 * %wxd – Zeppelin's Jupyter kernel interpreter with the kernel taken from the interpreter setting
 * "wxd.kernel" (default "wxd-lab", the alias `wxd-hub serve` keeps for your Spark lab), so paragraphs
 * don't need %jupyter(kernel=...). Everything else is Zeppelin's own JupyterKernelInterpreter.
 */
public class WxdSparkInterpreter extends JupyterKernelInterpreter {

  public WxdSparkInterpreter(Properties properties) {
    // the parent keeps the kernel name in a field that its gRPC client reads too, so set it here
    super(kernel(properties), properties);
  }

  private static String kernel(Properties properties) {
    String k = properties.getProperty("wxd.kernel");
    return k == null || k.trim().isEmpty() ? "wxd-lab" : k.trim();
  }
}
