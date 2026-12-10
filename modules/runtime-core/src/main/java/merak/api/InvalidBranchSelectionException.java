package merak.api;

/** 受控出口声明违反：永久合同错误，不触发业务重试。 */
public final class InvalidBranchSelectionException extends IllegalArgumentException {
    private static final long serialVersionUID = 1L;

    public InvalidBranchSelectionException(String message) {
        super(message);
    }
}
