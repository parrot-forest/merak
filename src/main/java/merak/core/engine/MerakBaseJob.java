package merak.core.engine;

import merak.api.MerakJobResourceType;
import lombok.Data;


@Data
public class MerakBaseJob {
    private final java.util.concurrent.atomic.AtomicBoolean running = new java.util.concurrent.atomic.AtomicBoolean();
    public boolean tryBeginRun() { return running.compareAndSet(false, true); }
    public void endRun() { running.set(false); }
    private MerakJobResourceType jobResourceType;
    private String executorType;
    private String dagSchedulerType;
    private String dslParserType;
}
