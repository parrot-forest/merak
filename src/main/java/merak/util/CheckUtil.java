package merak.util;

import static merak.constant.MerakConstant.NAME_RESERVED_WORD;

import merak.exception.CheckException;
import merak.exception.CheckNameException;
import io.vavr.control.Try;


public class CheckUtil {
    public static Try<Void> checkName(String name) {
        if (name.contains(NAME_RESERVED_WORD)) {
            return Try.failure(new CheckNameException(name));
        }
        return Try.success(null);
    }
}
