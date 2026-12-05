package merak.exception;

public interface TaskpipelineCheckException {
    class TaskpipelineAlreadyExistException extends CheckException {
        public TaskpipelineAlreadyExistException(String exist, String newId) {
            super(
                    String.format(
                            "taskpipeline Tasks that already exist. exist pipeline:%s new pipline:%s",
                            exist, newId));
        }
    }
}
