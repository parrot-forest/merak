package merak.api;

/** 循环声明、输入或控制输出不符合合同，不作为自动重试的临时故障。 */
public final class InvalidLoopRequestException extends IllegalArgumentException {
    private static final long serialVersionUID = 1L;

    public InvalidLoopRequestException(String message) {
        super(message);
    }
}
