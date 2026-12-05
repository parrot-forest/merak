package merak.api;

/** 明确耗尽循环硬预算；禁止隐式重新开始循环。 */
public final class LoopLimitExceededException extends IllegalStateException {
    private static final long serialVersionUID = 1L;

    public LoopLimitExceededException(String message) {
        super(message);
    }
}
