package merak.exception;

public class AlreadyRegisterTaskException  extends RuntimeException {
    public AlreadyRegisterTaskException(String taskType) {
        super("already register task, taskType: " + taskType);
    }
}
