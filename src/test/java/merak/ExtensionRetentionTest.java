package merak;

import merak.core.dsl.DSLParser;
import merak.core.dsl.MerakDSLParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.lang.ref.ReferenceQueue;
import java.lang.ref.WeakReference;
import java.util.concurrent.atomic.AtomicReference;
import static org.junit.jupiter.api.Assertions.*;

class ExtensionRetentionTest {
    private record Probe(
            MerakEngine engine,
            WeakReference<ExtensionRegistry> source,
            WeakReference<DSLParser> instance) {}

    @Test
    @Timeout(20)
    void runningEngineOnlyRetainsItsSnapshotAndCompletedFactoryInstancesCanBeCollected()
            throws Exception {
        var queue = new ReferenceQueue<Object>();
        var probe = start(queue);
        try (var engine = probe.engine()) {
            for (int attempt = 0;
                    attempt < 30
                            && (probe.source().get() != null || probe.instance().get() != null);
                    attempt++) {
                System.gc();
                queue.remove(100);
            }
            assertNull(probe.instance().get(), "历史工厂实例不得被身份登记或编译线程保留");
            assertNull(probe.source().get(), "引擎启动后只持有快照，不得保留可变源注册表及其未来登记");
            assertTrue(engine.extensions().hasParser("ephemeral"));
            assertEquals(0, engine.activeJobCount());
        }
    }

    private static Probe start(ReferenceQueue<Object> queue) throws Exception {
        var instance = new AtomicReference<WeakReference<DSLParser>>();
        var source =
                new ExtensionRegistry()
                        .registerParserFactory(
                                "ephemeral",
                                () -> {
                                    var parser = new MerakDSLParser();
                                    instance.set(new WeakReference<>(parser, queue));
                                    return parser;
                                });
        var engine = MerakEngine.createAndStart(new MerakConfigurator(1, 8, 2), source);
        try {
            var job = MerakEngineTest.job(engine, MerakEngineTest.DoubleValue.TASK_TYPE, 21);
            job.setDslParserType("ephemeral");
            assertEquals(42, engine.runJob(job).getInteger("answer").get());
            source.registerParser("future", dsl -> dsl.getDag());
            assertFalse(engine.extensions().hasParser("future"));
            return new Probe(engine, new WeakReference<>(source, queue), instance.get());
        } catch (Throwable failure) {
            engine.close();
            throw failure;
        }
    }
}
