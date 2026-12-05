package merak.core.engine;

import merak.api.MerakJobResourceType;
import lombok.Data;

@Data
public class MerakBaseJob {
    @lombok.EqualsAndHashCode.Exclude
    private final java.util.concurrent.atomic.AtomicBoolean running =
            new java.util.concurrent.atomic.AtomicBoolean();

    public boolean tryBeginRun() {
        return running.compareAndSet(false, true);
    }

    public void endRun() {
        releaseRunMarker();
    }

    /** 框架终态清理不调用宿主覆写的生命周期方法。 */
    public final void releaseRunMarker() {
        running.set(false);
    }

    private MerakJobResourceType jobResourceType;
    private String executorType;
    private String dagSchedulerType;
    private String dslParserType;
}
