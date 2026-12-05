package merak.exception;

import static merak.constant.MerakConstant.NAME_RESERVED_WORD;

public class CheckNameException extends CheckException {
    private static final String error =
            "name: (%s) error, the name can not contain \"" + NAME_RESERVED_WORD + "\"";

    public CheckNameException(String errorName) {
        super(String.format(error, errorName));
    }
}
