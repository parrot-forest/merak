package merak.scheme;

import java.math.BigInteger;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import parrot.lang.scheme.NativeLibrary;
import parrot.lang.scheme.Value;

/**
 * Stateless Scheme library {@code (merak json)} providing {@code json->scheme} and
 * {@code scheme->json} for cross-language Parrot Wire 1.0 JSON payloads (G5).
 */
public final class MerakJsonLibrary {
  public static final String LIBRARY_NAME = "merak json";
  public static final NativeLibrary SHARED = create();

  private MerakJsonLibrary() {}

  public static NativeLibrary create() {
    Map<String, NativeLibrary.Function> fns = new LinkedHashMap<>();
    fns.put(
        "json->scheme",
        new NativeLibrary.Function(
            1,
            1,
            (args, span) -> {
              if (!(args.get(0) instanceof Value.Str s)) {
                throw new IllegalArgumentException("json->scheme expects a JSON string");
              }
              return List.of(SchemeValueCodec.jsonToScheme(s.text()));
            }));
    fns.put(
        "scheme->json",
        new NativeLibrary.Function(
            1,
            1,
            (args, span) -> List.of(new Value.Str(SchemeValueCodec.schemeToJson(args.get(0)), false))));
    return new NativeLibrary(LIBRARY_NAME, List.of(BigInteger.ONE), fns);
  }
}
