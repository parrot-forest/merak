package merak.scheme;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import merak.MerakEngine;
import merak.api.MerakJob;
import merak.api.Values;
import merak.graph.*;
import org.junit.jupiter.api.Test;

class Wave2SchemePlacementTest {

  @Test
  void schemeGraphDocumentCompilesAndDispatchesDeclarativeRemotePlacement() throws Exception {
    AtomicReference<NodePlacement> observedPlacement = new AtomicReference<>();
    TaskReference ref = new TaskReference("gpu.infer", "1");
    TaskRegistry registry =
        new TaskRegistry()
            .withRemoteDispatcher(
                (descriptor, placement, cfg) -> {
                  observedPlacement.set(placement);
                  return ctx -> {
                    int n = ((Number) ctx.parameters().require("n", Number.class)).intValue();
                    int bias = ((Number) cfg.require("bias", Number.class)).intValue();
                    ctx.setOutput("prediction", n * 10 + bias);
                    ctx.setOutput("pool", placement.workerPool());
                  };
                });
    registry.registerVersion(
        new TaskDescriptor(
            ref,
            ConfigurationSchema.anyObject(),
            TaskDescriptor.Effect.PURE,
            TaskDescriptor.Recovery.REPLAY_SAFE,
            TaskDescriptor.StopContract.NONE),
        cfg -> ctx -> ctx.setOutput("prediction", -1));

    String sexpDoc =
        """
        ((schemaVersion . 1)
         (nodes . (
           ((id . "infer")
            (placement . ((mode . "REMOTE")
                          (workerPool . "python.gpu")
                          (tags . ("a100" "fp16"))))
            (tasks . (
              ((type . "gpu.infer") (version . "1") (config . ((bias . 5)))))))))
         (outputMapping . (
           (prediction . ((from . "output") (node . "infer") (key . "prediction")))
           (pool       . ((from . "output") (node . "infer") (key . "pool"))))))
        """;

    ActorAgentGraph graph = new SchemeGraphParser(registry).parseDatum(sexpDoc);

    try (MerakEngine engine = MerakEngine.createAndStart()) {
      var res = engine.submit(MerakJob.of("scheme-remote-dag", graph).withParameters(Values.of("n", 4))).await();
      assertTrue(res.isSucceed(), () -> String.valueOf(res.cause()));
      assertNotNull(observedPlacement.get());
      assertEquals(NodePlacement.Mode.REMOTE, observedPlacement.get().mode());
      assertEquals("python.gpu", observedPlacement.get().workerPool());
      assertTrue(observedPlacement.get().tags().contains("a100"));
      assertEquals(45, ((Number) res.result().require("prediction", Number.class)).intValue());
      assertEquals("python.gpu", res.result().require("pool", String.class));
    }
  }
}
