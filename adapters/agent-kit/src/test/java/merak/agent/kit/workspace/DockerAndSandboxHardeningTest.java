package merak.agent.kit.workspace;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Verifies {@link DockerCommandSandbox} async stdout/stderr pipe-flood draining, strict timeout
 * termination (zero hang), and real Docker container isolation when a Docker daemon is available.
 */
@Timeout(45)
class DockerAndSandboxHardeningTest {

    @Test
    void execArgvKillsHangingProcessWithinTimeoutAndHandlesConcurrentPipeFlood() throws Exception {
        // 1) Hanging process must be terminated cleanly by timeout (previously hung forever!)
        long startNs = System.nanoTime();
        WorkspaceSandbox.CommandResult timedOut =
                DockerCommandSandbox.execArgv(
                        List.of("/bin/sh", "-c", "echo started; sleep 10"),
                        Duration.ofMillis(200),
                        4096);
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
        assertTrue(timedOut.timedOut(), "Hanging process must time out");
        assertTrue(elapsedMs < 4000, "Timeout kill took too long: " + elapsedMs + "ms");

        // 2) Concurrent 128 KiB stdout + 128 KiB stderr flood must NOT deadlock OS pipe buffers!
        String floodCmd =
                "python3 -c \"import sys; sys.stdout.write('O'*131072); sys.stderr.write('E'*131072); sys.stdout.flush(); sys.stderr.flush()\"";
        WorkspaceSandbox.CommandResult flood =
                DockerCommandSandbox.execArgv(
                        List.of("/bin/sh", "-c", floodCmd), Duration.ofSeconds(5), 4096);
        assertFalse(flood.timedOut());
        assertEquals(0, flood.exitCode());
        assertTrue(flood.truncated(), "Output exceeding 4096 bytes must set truncated=true");
        assertEquals(4096, flood.stdout().length());
        assertEquals(4096, flood.stderr().length());
    }

    @Test
    void realDockerContainerEnforcesWorkspaceMountReadOnlyRootNoNetworkAndTimeoutCleanup(
            @TempDir Path dir) throws Exception {
        String image = System.getProperty("merak.docker.test.image", "ubuntu:24.04");
        Assumptions.assumeTrue(
                isDockerImageAvailable(image),
                "Skipping real Docker test: daemon or image unavailable (" + image + ")");

        Path ws = dir.resolve("workspace");
        Files.createDirectories(ws);
        Files.writeString(ws.resolve("input.txt"), "hello-from-host", StandardCharsets.UTF_8);

        WorkspacePolicy policy = WorkspacePolicy.builder().requireApprovalForShell(false).build();
        DockerCommandSandbox docker =
                new DockerCommandSandbox(ws, policy, image, "256m", "1.0", true, true);

        // 1) Bind mount works: read host file and write result back inside /workspace
        var ok =
                docker.exec(
                        "cat /workspace/input.txt && echo ok-from-container > /workspace/out.txt",
                        Duration.ofSeconds(10),
                        8192);
        assertFalse(ok.timedOut());
        assertEquals(0, ok.exitCode(), () -> "stderr=" + ok.stderr());
        assertTrue(ok.stdout().contains("hello-from-host"));
        assertEquals("ok-from-container", Files.readString(ws.resolve("out.txt")).trim());

        // 2) --read-only blocks writing outside /workspace
        var roAttempt = docker.exec("touch /etc/evil-write", Duration.ofSeconds(10), 4096);
        assertNotEquals(0, roAttempt.exitCode(), "--read-only rootfs must reject write to /etc");

        // 3) --network=none prevents external routing
        var netAttempt =
                docker.exec(
                        "cat /proc/net/route | wc -l", Duration.ofSeconds(10), 4096);
        assertEquals(0, netAttempt.exitCode());
        // With --network=none only header line (1 line) exists in /proc/net/route
        assertEquals("1", netAttempt.stdout().trim());

        // 4) Hanging container is killed on timeout and cleaned up (zero orphan containers!)
        var killed = docker.exec("sleep 30", Duration.ofMillis(1500), 4096);
        assertTrue(killed.timedOut(), "Hanging container must time out");

        Process ps =
                new ProcessBuilder("docker", "ps", "-q", "--filter", "name=merak-sb-").start();
        String orphans = new String(ps.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
        ps.waitFor(5, TimeUnit.SECONDS);
        assertTrue(orphans.isEmpty(), "Expected zero orphan containers after timeout, found: " + orphans);
    }

    private static boolean isDockerImageAvailable(String image) {
        try {
            Process p = new ProcessBuilder("docker", "image", "inspect", image).start();
            return p.waitFor(5, TimeUnit.SECONDS) && p.exitValue() == 0;
        } catch (Exception err) {
            return false;
        }
    }
}
