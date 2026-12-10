package merak.store;

import java.util.Optional;

/** 不附带可能含连接地址、凭证或载荷的驱动异常消息/原因。 */
public final class RunStoreException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public enum Code {
        UNAVAILABLE,
        INCOMPATIBLE_SCHEMA,
        CORRUPT_DATA,
        LIMIT_EXCEEDED,
        UNSUPPORTED_DATABASE,
        UNSUPPORTED_DATABASE_VERSION
    }

    private final Code code;
    private final String sqlState;

    RunStoreException(Code code) {
        this(code, null);
    }

    RunStoreException(Code code, String sqlState) {
        super("Run store operation failed: " + code);
        this.code = java.util.Objects.requireNonNull(code);
        this.sqlState = sqlState != null && sqlState.matches("[A-Z0-9]{5}") ? sqlState : null;
    }

    public Code code() {
        return code;
    }

    public Optional<String> sqlState() {
        return Optional.ofNullable(sqlState);
    }
}
