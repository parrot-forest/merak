package merak.scheme;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import parrot.lang.scheme.Source;

@Timeout(30)
class Wave1SchemeSecurityRedTeamTest {

  @Test
  void schemeExecutionPoolBlocksAllHostIoFilesPortsProgramsEvalEvenViaCompositeRnrs() {
    try (SchemeExecutionPool pool = new SchemeExecutionPool()) {
      // Direct dangerous R6RS library imports denied
      for (String dangerousLib :
          List.of("(rnrs files)", "(rnrs io ports)", "(rnrs io simple)", "(rnrs programs)", "(rnrs eval)")) {
        String src = "(import " + dangerousLib + ") (define (execute-node c i) '((ok . #t)))";
        Source.Error err =
            assertThrows(
                Source.Error.class,
                () -> pool.invoke("evil.ss", src, "execute-node", List.of(), 1, Duration.ofSeconds(2)),
                "Must block library " + dangerousLib);
        assertEquals("security:library-denied", err.code, "Wrong error code for " + dangerousLib);
      }

      // Composite (import (rnrs)) must strip all host/file/program/eval bindings!
      for (String dangerousCall :
          List.of(
              "(file-exists? \"/etc/passwd\")",
              "(open-file-input-port \"/etc/passwd\")",
              "(delete-file \"/tmp/nope\")",
              "(exit 1)",
              "(command-line)")) {
        String src = "(import (rnrs)) (define (execute-node c i) " + dangerousCall + ")";
        assertThrows(
            RuntimeException.class,
            () -> pool.invoke("evil-rnrs.ss", src, "execute-node", List.of(), 1, Duration.ofSeconds(2)),
            "Composite (rnrs) must block " + dangerousCall);
      }
    }
  }

  @Test
  void schemeExecutionPoolReallyCancelsInfiniteLoopInVmAndReleasesThread() {
    try (SchemeExecutionPool pool = new SchemeExecutionPool()) {
      String spin = "(import (rnrs base)) (define (spin) (let loop () (loop)))";
      AtomicBoolean cancelled = new AtomicBoolean(false);
      long t0 = System.nanoTime();
      RuntimeException ex =
          assertThrows(
              RuntimeException.class,
              () -> pool.invoke("spin.ss", spin, "spin", List.of(), 1, Duration.ofMillis(150), cancelled));
      long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
      assertTrue(cancelled.get(), "Timeout must flip VM cancellation flag");
      assertTrue(elapsedMs < 3000, "VM cancellation took too long: " + elapsedMs + "ms");
      assertNotNull(ex.getMessage());

      // Pool must remain healthy and responsive immediately after cancellation
      var ok = pool.invoke(
          "ok.ss", "(import (rnrs base)) (define (f) 42)", "f", List.of(), 1, Duration.ofSeconds(2));
      assertEquals(42L, SchemeValueCodec.toJava(ok));
    }
  }

  @Test
  void schemeFileConfinedAndGraphConfigValidationRejectsTraversalSymlinksDuplicatesAndDanglingEdges(
      @TempDir Path dir) throws Exception {
    Path allowed = dir.resolve("allowed");
    Path outside = dir.resolve("outside");
    Files.createDirectories(allowed);
    Files.createDirectories(outside);
    Path secret = outside.resolve("secret.ss");
    Files.writeString(secret, "(import (rnrs base)) (define (execute-node c i) '((x . 1)))", StandardCharsets.UTF_8);
    Path symlink = allowed.resolve("evil-link.ss");
    Files.createSymbolicLink(symlink, secret);
    Path good = allowed.resolve("good.ss");
    Files.writeString(good, "(import (rnrs base)) (define (execute-node c i) '((x . 9)))", StandardCharsets.UTF_8);

    try (MerakRuntimeHolder holder = new MerakRuntimeHolder()) {
      // 1) scheme-file disabled by default for untrusted string config
      String fileSpec =
          "((name . \"g\") (nodes . (((id . \"n1\") (type . \"scheme-file\") (path . \""
              + good.toAbsolutePath() + "\")))))";
      assertThrows(IllegalArgumentException.class, () -> SchemeGraphConfigLoader.loadDatum("s.sexp", fileSpec, holder));

      // 2) Even after opting into allowedScriptDirectory, traversal and symlink escape MUST fail
      holder.allowScriptDirectory(allowed);
      String escapeSpec =
          "((name . \"g\") (nodes . (((id . \"n1\") (type . \"scheme-file\") (path . \"../outside/secret.ss\")))))";
      assertThrows(IllegalArgumentException.class, () -> SchemeGraphConfigLoader.loadDatum("s.sexp", escapeSpec, holder));

      String symlinkSpec =
          "((name . \"g\") (nodes . (((id . \"n1\") (type . \"scheme-file\") (path . \"evil-link.ss\")))))";
      assertThrows(IllegalArgumentException.class, () -> SchemeGraphConfigLoader.loadDatum("s.sexp", symlinkSpec, holder));

      // Confined regular file succeeds
      assertNotNull(SchemeGraphConfigLoader.loadDatum("ok.sexp", fileSpec, holder));

      // 3) Duplicate node IDs, dangling edges, self-loops, improper list tails rejected
      String dupNodes =
          "((name . \"g\") (nodes . (((id . \"a\") (type . \"scheme\") (source . \"(import (rnrs base))\"))"
              + " ((id . \"a\") (type . \"scheme\") (source . \"(import (rnrs base))\")))))";
      assertThrows(IllegalArgumentException.class, () -> SchemeGraphConfigLoader.loadDatum("dup.sexp", dupNodes, holder));

      String danglingEdge =
          "((name . \"g\") (nodes . (((id . \"a\") (type . \"scheme\") (source . \"(import (rnrs base))\"))))"
              + " (edges . (((from . \"a\") (to . \"missing\")))))";
      assertThrows(IllegalArgumentException.class, () -> SchemeGraphConfigLoader.loadDatum("dangling.sexp", danglingEdge, holder));

      String selfLoop =
          "((name . \"g\") (nodes . (((id . \"a\") (type . \"scheme\") (source . \"(import (rnrs base))\"))))"
              + " (edges . (((from . \"a\") (to . \"a\")))))";
      assertThrows(IllegalArgumentException.class, () -> SchemeGraphConfigLoader.loadDatum("loop.sexp", selfLoop, holder));

      String dottedNodes =
          "((name . \"g\") (nodes . (((id . \"a\") (type . \"scheme\") (source . \"(import (rnrs base))\")) . 1)))";
      assertThrows(IllegalArgumentException.class, () -> SchemeGraphConfigLoader.loadDatum("dotted.sexp", dottedNodes, holder));
    }
  }
}
