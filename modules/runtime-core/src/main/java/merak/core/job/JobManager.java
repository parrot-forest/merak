package merak.core.job;

import merak.MerakConfigurator;

/** 策略上下文中的任务元数据；不再拥有独立 Actor 或执行入口。 */
public final class JobManager {
    private final String jobManagerId;
    private final MerakConfigurator conf;

    public JobManager(MerakConfigurator conf, String id) {
        this.conf = java.util.Objects.requireNonNull(conf, "configuration");
        this.jobManagerId = id;
    }

    public String getJobManagerId() {
        return jobManagerId;
    }

    public MerakConfigurator getConf() {
        return conf;
    }
}
