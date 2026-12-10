package merak.internal;

import merak.metrics.Metrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

/** 每运行最多32条debug事件；只输出元信息，不保留日志缓冲或业务对象。 */
final class DiagnosticLog {
    private final Logger logger;
    private final UUID run;
    private final Metrics metrics;
    private final AtomicInteger count = new AtomicInteger();

    DiagnosticLog(UUID run, Metrics metrics) {
        this(run, metrics, LoggerFactory.getLogger("merak.execution"));
    }

    DiagnosticLog(UUID run, Metrics metrics, Logger logger) {
        this.run = run;
        this.metrics = metrics;
        this.logger = logger;
    }

    void event(String node, String phase, long nanos) {
        try {
            if (!logger.isDebugEnabled()) return;
            if (count.getAndUpdate(value -> value < 32 ? value + 1 : value) >= 32) {
                metrics.onDiagnosticDrop();
                return;
            }
            logger.debug(
                    "run={} node={} phase={} elapsedNanos={}",
                    run,
                    node.substring(0, Math.min(64, node.length())),
                    phase.substring(0, Math.min(32, phase.length())),
                    nanos);
        } catch (RuntimeException failure) {
            metrics.onDiagnosticDrop();
        }
    }
}
