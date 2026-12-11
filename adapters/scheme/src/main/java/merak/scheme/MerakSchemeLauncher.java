package merak.scheme;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import parrot.lang.scheme.Engine;
import parrot.lang.scheme.NativeLibrary;
import parrot.lang.scheme.ResourceLimits;

/** Zero-Java CLI launcher running a pure Scheme script with {@code (merak)} and {@code (merak json)}. */
public final class MerakSchemeLauncher {
  private MerakSchemeLauncher() {}

  public static void main(String[] args) throws Exception {
    if (args.length < 1) {
      System.err.println("Usage: MerakSchemeLauncher <entry.ss>");
      System.exit(2);
      return;
    }
    Path entry = Path.of(args[0]);
    String source = Files.readString(entry, StandardCharsets.UTF_8);
    try (MerakRuntimeHolder holder = new MerakRuntimeHolder()) {
      NativeLibrary merakLib = MerakSchemeLibrary.create(holder);
      try (Engine engine =
          new Engine(
              System.out::print,
              Map.of(),
              List.of(merakLib, MerakJsonLibrary.SHARED),
              ResourceLimits.DEFAULT)) {
        engine.evaluate(entry.getFileName().toString(), source);
      }
    }
  }
}
