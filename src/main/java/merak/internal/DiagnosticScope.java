package merak.internal;

import org.slf4j.MDC;
import org.slf4j.spi.MDCAdapter;
import java.util.Map;
import java.util.UUID;

/** 恢复进入前的完整MDC，防止业务代码在复用线程留下关联信息。 */
public final class DiagnosticScope implements AutoCloseable {
    private final MDCAdapter adapter;
    private final Map<String, String> previous;
    private boolean closed;

    DiagnosticScope(MDCAdapter adapter, UUID run, String node) {
        this.adapter = adapter;
        previous = adapter.getCopyOfContextMap();
        if (run != null) adapter.put("merak.runId", run.toString());
        if (node != null)
            adapter.put("merak.nodeId", node.substring(0, Math.min(64, node.length())));
    }

    public static DiagnosticScope enter(UUID run, String node) {
        return new DiagnosticScope(MDC.getMDCAdapter(), run, node);
    }

    public static DiagnosticScope preserve() {
        return enter(null, null);
    }

    @Override
    public void close() {
        if (closed) return;
        closed = true;
        if (previous == null) adapter.clear();
        else adapter.setContextMap(previous);
    }
}
