package merak.util;

public class EnumUtil {

    /*  get enum from enum value string
     *  public E fromString(String str) {
     *    return EnumUtil.parseIgnoreCase(E.class, str);
     *  }
     */
    public static <E extends Enum<E>> E parseIgnoreCase(Class<E> clz, String str) {
        E[] constants = clz.getEnumConstants();
        if (str == null) {
            return null;
        }
        for (E e : constants) {
            if (e.name().equalsIgnoreCase(str)) {
                return e;
            }
        }
        throw new IllegalArgumentException(
                String.format(
                        "Illegal type='%s'. Supported type values: %s",
                        str,
                        java.util.Arrays.stream(constants)
                                .map(String::valueOf)
                                .collect(java.util.stream.Collectors.joining(", "))));
    }
}
