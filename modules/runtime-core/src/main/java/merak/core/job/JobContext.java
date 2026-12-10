package merak.core.job;

import lombok.Data;
import lombok.NoArgsConstructor;
import merak.ExtData;
import merak.MerakConfigurator;
import merak.metrics.Metrics;

/** 策略适配上下文，实际调度统一由 MerakEngine 完成。 */
@Data
@NoArgsConstructor
public class JobContext {
    private JobInfo jobInfo;
    private MerakConfigurator conf;
    private JobParameter param;
    private Metrics metrics;
    private ExtData extData;

    public JobContext(JobInfo info, MerakConfigurator config, Metrics metrics, ExtData ext) {
        this.jobInfo = info;
        this.conf = config;
        this.metrics = metrics;
        this.extData = ext;
    }
}
