package merak.core.task.systemtask;

import merak.annotation.RegisterTask;
import merak.api.MerakJob;
import merak.core.task.Task;
import merak.api.MerakTaskContext;
import merak.core.task.TaskInputs;
import merak.core.task.TaskOutput;
import io.vavr.control.Try;

@RegisterTask
public class EndTask extends Task {
    public static final String TASK_TYPE = "system_end_task";

    public EndTask() {
        super();
    }

    public EndTask(MerakJob job) {
        super(job);
    }

    @Override
    public String taskId() {
        return getTaskId().toString();
    }

    @Override
    public Task initTask() {
        return this;
    }

    @Override
    public <T> void onSendExecuteTaskOutput(MerakTaskContext ctx, TaskOutput<T> output) {}

    @Override
    public <T> void onReceiveTaskInputs(MerakTaskContext ctx, TaskInputs<T> inputs) {}

    @Override
    public boolean preExecute(MerakTaskContext ctx) {
        return true;
    }

    @Override
    public void postExecute(MerakTaskContext ctx) {}

    @Override
    public void execute(MerakTaskContext ctx) {}

    public void onEnd(MerakTaskContext ctx) {}

    @Override
    public Try<Void> verifyBeforeAddPipeline() {
        return Try.success(null);
    }

    @Override
    public Try<Void> verifyBeforeAddJobInfo() {
        return Try.success(null);
    }

    @Override
    public Try<Void> verifyBeforeExecute() {
        return Try.success(null);
    }
}
