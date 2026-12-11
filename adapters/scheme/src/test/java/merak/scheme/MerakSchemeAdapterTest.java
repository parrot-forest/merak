package merak.scheme;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import merak.agent.ToolCall;
import merak.api.Values;
import merak.graph.TaskReference;
import org.junit.jupiter.api.Test;
import parrot.lang.scheme.Engine;
import parrot.lang.scheme.NativeLibrary;
import parrot.lang.scheme.ResourceLimits;

class MerakSchemeAdapterTest {

  @Test
  void merakJsonLibraryRoundTripsCrossLanguagePayloads() {
    String program = ""
        + "(import (rnrs) (merak json))\n"
        + "(let* ((parsed (json->scheme \"{\\\"machineId\\\":\\\"orders\\\",\\\"amount\\\":120,\\\"ok\\\":true,\\\"tags\\\":[\\\"a\\\",\\\"b\\\"]}\"))\n"
        + "       (reencoded (scheme->json parsed)))\n"
        + "  (list (cdr (assoc \"machineId\" parsed))\n"
        + "        (cdr (assoc \"amount\" parsed))\n"
        + "        (vector-length (cdr (assoc \"tags\" parsed)))\n"
        + "        reencoded))\n";
    try (Engine engine = new Engine(text -> {}, Map.of(), List.of(MerakJsonLibrary.SHARED), ResourceLimits.DEFAULT)) {
      Engine.Result res = engine.evaluate("json-test.ss", program);
      String rendered = Engine.write(res.value);
      assertTrue(rendered.startsWith("(\"orders\" 120 2 "));
      assertTrue(rendered.contains("machineId"));
    }
  }

  @Test
  void schemeBuildsAndRunsMixedSchemeAndJavaGraphAsynchronously() throws Exception {
    try (MerakRuntimeHolder holder = new MerakRuntimeHolder()) {
      // Register a Java node alongside Scheme nodes
      holder.registerJavaNode("java-enrich", () -> ctx -> {
        long amt = ((Number) ctx.input("validate").get("validated-amount").orElse(0L)).longValue();
        ctx.setOutput("vip", amt >= 100);
        ctx.setOutput("amount", amt);
      });
      holder.registerAgent("pricing-agent", input ->
          CompletableFuture.completedFuture(Map.of("agent-reply", "quoted:" + input.get("sku"))));

      NativeLibrary merakLib = MerakSchemeLibrary.create(holder);
      String program = ""
          + "(import (rnrs) (merak))\n"
          + "(define validate-src\n"
          + "  \"(import (rnrs))\n"
          + "   (define (execute-node ctx inputs)\n"
          + "     `((validated-amount . ,(cdr (assoc 'amount inputs)))))\")\n"
          + "(define price-src\n"
          + "  \"(import (rnrs))\n"
          + "   (define (execute-node ctx inputs)\n"
          + "     (let* ((amt (cdr (assoc 'amount inputs)))\n"
          + "            (vip (cdr (assoc 'vip inputs))))\n"
          + "       `((final-amount . ,(if vip (- amt 20) amt)))))\")\n"
          + "(let* ((b (merak-graph-builder \"order-pipeline\"))\n"
          + "       (b (merak-add-node b \"validate\" validate-src))\n"
          + "       (b (merak-add-node b \"enrich\" '((type . java-node) (ref . \"java-enrich\"))))\n"
          + "       (b (merak-add-node b \"price\" price-src))\n"
          + "       (b (merak-add-edge b \"validate\" \"enrich\"))\n"
          + "       (b (merak-add-edge b \"enrich\" \"price\"))\n"
          + "       (g (merak-build-graph b))\n"
          + "       (res (merak-graph-run g '((amount . 200)) 5000))\n"
          + "       (outs (cdr (assoc 'outputs res)))\n"
          + "       (price-out (cdr (assoc 'price outs)))\n"
          + "       (agent (merak-agent-lookup \"pricing-agent\"))\n"
          + "       (agent-res (merak-agent-invoke agent '((sku . \"SKU-9\")) 3000)))\n"
          + "  (list (cdr (assoc 'status res))\n"
          + "        (cdr (assoc 'final-amount price-out))\n"
          + "        (cdr (assoc 'agent-reply agent-res))))\n";

      try (Engine engine = new Engine(text -> {}, Map.of(), List.of(merakLib), ResourceLimits.DEFAULT)) {
        Engine.Result res = engine.evaluate("graph-test.ss", program);
        assertEquals("(\"SUCCEEDED\" 180 \"quoted:SKU-9\")", Engine.write(res.value));
      }
    }
  }

  @Test
  void schemeToolClientExecutesBoundedSchemeTool() throws Exception {
    try (SchemeExecutionPool pool = new SchemeExecutionPool()) {
      String toolSource = ""
          + "(import (rnrs))\n"
          + "(define (execute-tool call ctx)\n"
          + "  (let* ((args (cdr (assoc 'arguments call)))\n"
          + "         (x (cdr (assoc 'x args))))\n"
          + "    `((doubled . ,(* x 2)))))\n";
      SchemeToolClient client = new SchemeToolClient("double.ss", toolSource, pool);
      ToolCall call = new ToolCall("call-1", new TaskReference("scheme.double", "1"), Values.of("x", 21));
      Values result = client.invoke(call, null).toCompletableFuture().get(5, TimeUnit.SECONDS);
      assertEquals(42L, result.get("doubled").orElseThrow());
    }
  }
}
