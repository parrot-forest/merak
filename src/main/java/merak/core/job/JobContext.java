package merak.core.job;

import lombok.Data;
import lombok.NoArgsConstructor;
import merak.ApplicationInfo;
import merak.ExtData;
import merak.MerakConfigurator;
import merak.core.engine.EngineApi;
import merak.core.store.StoreApi;
import merak.metrics.Metrics;

/** 策略适配上下文，实际调度统一由 MerakEngine 完成。 */
@Data
@NoArgsConstructor
public class JobContext {
    private JobInfo jobInfo;
    private MerakConfigurator conf;
    private ApplicationInfo appInfo;
    private JobParameter param;
    private Metrics metrics;
    private ExtData extData;
    private StoreApi storeApi;
    private EngineApi engineApi;

    public JobContext(
            JobInfo info,
            MerakConfigurator config,
            ApplicationInfo app,
            Metrics metrics,
            ExtData ext,
            StoreApi store,
            EngineApi engine) {
        this.jobInfo = info;
        this.conf = config == null ? null : config.toBuilder().build();
        this.appInfo = app;
        this.metrics = metrics;
        this.extData = ext;
        this.storeApi = store;
        this.engineApi = engine;
    }
}
