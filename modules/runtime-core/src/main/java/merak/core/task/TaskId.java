package merak.core.task;

import java.util.concurrent.atomic.AtomicLong;

import static merak.constant.MerakConstant.NAME_RESERVED_WORD;

public class TaskId {
    private static AtomicLong taskCount = new AtomicLong(0);
    private final String jobName;
    private final String taskType;
    private String taskId = null;

    /** 重置测试展示编号；不能在生产并发运行中调用，也不是运行UUID或尝试身份。 */
    public static void reset() {
        TaskId.taskCount = new AtomicLong(0);
    }

    public TaskId(String jobName, String taskType) {
        this.jobName = jobName;
        this.taskType = taskType;
    }

    public long taskCountIncAndGet() {
        return taskCount.incrementAndGet();
    }

    public void createTaskId() {
        taskId =
                jobName + NAME_RESERVED_WORD + taskType + NAME_RESERVED_WORD + taskCountIncAndGet();
    }

    public String toString() {
        return taskId;
    }
}
