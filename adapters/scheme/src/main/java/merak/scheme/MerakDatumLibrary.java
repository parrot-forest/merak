package merak.scheme;

import java.math.BigInteger;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import parrot.lang.scheme.EngineSecurityPolicy;
import parrot.lang.scheme.NativeLibrary;
import parrot.lang.scheme.Printer;
import parrot.lang.scheme.Reader;
import parrot.lang.scheme.Value;

/**
 * Stateless Scheme library {@code (merak datum)} providing L0 pure-data {@code datum->string} and
 * {@code string->datum} conversions without invoking {@code eval}.
 */
public final class MerakDatumLibrary {
  public static final String LIBRARY_NAME = "merak datum";
  public static final NativeLibrary SHARED = create();

  private MerakDatumLibrary() {}

  public static NativeLibrary create() {
    Map<String, NativeLibrary.Function> fns = new LinkedHashMap<>();
    fns.put(
        "datum->string",
        new NativeLibrary.Function(
            1,
            1,
            (args, span) -> List.of(new Value.Str(Printer.render(args.get(0), false), false))));
    fns.put(
        "string->datum",
        new NativeLibrary.Function(
            1,
            1,
            (args, span) -> {
              if (!(args.get(0) instanceof Value.Str s)) {
                throw new IllegalArgumentException("string->datum expects a string");
              }
              return List.of(
                  Reader.readDatum(
                      "merak-datum", s.text(), EngineSecurityPolicy.dataOnly().resourceLimits()));
            }));
    return new NativeLibrary(LIBRARY_NAME, List.of(BigInteger.ONE), fns);
  }
}
