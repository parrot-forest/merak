package merak.agent.kit.workspace;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;

/**
 * Docker container workspace sandbox that jails file operations via {@link LocalDirectorySandbox}
 * and executes commands inside an ephemeral, network-isolated, resource-capped container.
 *
 * <p>Drains stdout and stderr concurrently on daemon threads with bounded byte limits prior to
 * {@link Process#waitFor(long, TimeUnit)} so neither hanging commands nor full OS pipe buffers can
 * deadlock the caller. On timeout, forcibly kills both the CLI process and the named container
 * ({@code docker rm -f}) to avoid orphan background containers.
 */
public final class DockerCommandSandbox implements WorkspaceSandbox {
    private final LocalDirectorySandbox fileJail;
    private final String image;
    private final String memoryLimit;
    private final String cpuLimit;
    private final boolean disableNetwork;
    private final boolean readOnlyRootFs;

    public DockerCommandSandbox(
            Path rootDir,
            WorkspacePolicy policy,
            String image,
            String memoryLimit,
            String cpuLimit,
            boolean disableNetwork,
            boolean readOnlyRootFs)
            throws IOException {
        this.fileJail = new LocalDirectorySandbox(rootDir, policy);
        if (image == null || image.isBlank()) {
            throw new IllegalArgumentException("Docker image required");
        }
        this.image = image;
        this.memoryLimit = memoryLimit == null ? "512m" : memoryLimit;
        this.cpuLimit = cpuLimit == null ? "1.0" : cpuLimit;
        this.disableNetwork = disableNetwork;
        this.readOnlyRootFs = readOnlyRootFs;
    }

    @Override
    public Path root() {
        return fileJail.root();
    }

    @Override
    public Path resolveJailed(String relativePath) throws IOException {
        return fileJail.resolveJailed(relativePath);
    }

    /** Builds the hardened {@code docker run} argv vector (testable without a Docker daemon). */
    public List<String> buildDockerCommand(String command) {
        return buildDockerCommand(command, null);
    }

    /** Builds hardened {@code docker run} argv with an optional explicit ephemeral container name. */
    public List<String> buildDockerCommand(String command, String containerName) {
        fileJail.validateCommand(command);
        List<String> argv = new ArrayList<>();
        argv.add("docker");
        argv.add("run");
        argv.add("--rm");
        if (containerName != null && !containerName.isBlank()) {
            argv.add("--name");
            argv.add(containerName);
        }
        if (disableNetwork) {
            argv.add("--network=none");
        }
        if (readOnlyRootFs) {
            argv.add("--read-only");
        }
        argv.add("--memory=" + memoryLimit);
        argv.add("--cpus=" + cpuLimit);
        argv.add("--pids-limit=128");
        argv.add("-v");
        argv.add(fileJail.root().toAbsolutePath() + ":/workspace");
        argv.add("-w");
        argv.add("/workspace");
        argv.add(image);
        argv.add("/bin/sh");
        argv.add("-c");
        argv.add(command);
        return List.copyOf(argv);
    }

    @Override
    public CommandResult exec(String command, Duration timeout, int maxOutputBytes)
            throws IOException, InterruptedException {
        String containerName = "merak-sb-" + UUID.randomUUID().toString().substring(0, 12);
        List<String> argv = buildDockerCommand(command, containerName);
        CommandResult result = execArgv(argv, timeout, maxOutputBytes);
        if (result.timedOut()) {
            bestEffortRemoveContainer(containerName);
        }
        return result;
    }

    /**
     * Executes an arbitrary argv with concurrent bounded stdout/stderr draining and strict wall-time
     * timeout kill. Package-private for direct pipe-deadlock and timeout verification.
     */
    static CommandResult execArgv(List<String> argv, Duration timeout, int maxOutputBytes)
            throws IOException, InterruptedException {
        int cap = Math.max(1, maxOutputBytes);
        ProcessBuilder pb = new ProcessBuilder(argv);
        Process proc = pb.start();
        BoundedCollector outBuf = new BoundedCollector(cap);
        BoundedCollector errBuf = new BoundedCollector(cap);
        Thread tOut = new Thread(() -> outBuf.drain(proc.getInputStream()), "merak-docker-stdout");
        Thread tErr = new Thread(() -> errBuf.drain(proc.getErrorStream()), "merak-docker-stderr");
        tOut.setDaemon(true);
        tErr.setDaemon(true);
        tOut.start();
        tErr.start();

        boolean finished = proc.waitFor(Math.max(1L, timeout.toMillis()), TimeUnit.MILLISECONDS);
        if (!finished) {
            proc.destroyForcibly();
            proc.waitFor(2, TimeUnit.SECONDS);
        }
        tOut.join(1000);
        tErr.join(1000);

        return new CommandResult(
                finished ? proc.exitValue() : -1,
                outBuf.text(),
                errBuf.text(),
                !finished,
                outBuf.truncated || errBuf.truncated);
    }

    private static void bestEffortRemoveContainer(String containerName) {
        try {
            Process rm = new ProcessBuilder("docker", "rm", "-f", containerName).start();
            rm.waitFor(3, TimeUnit.SECONDS);
        } catch (Exception ignored) {
            // Container may already have exited cleanly
        }
    }

    private static final class BoundedCollector {
        private final int maxBytes;
        private final ByteArrayOutputStream out = new ByteArrayOutputStream();
        private volatile boolean truncated;

        BoundedCollector(int maxBytes) {
            this.maxBytes = maxBytes;
        }

        void drain(InputStream in) {
            byte[] buf = new byte[4096];
            try {
                int n;
                while ((n = in.read(buf)) != -1) {
                    int remaining = maxBytes - out.size();
                    if (remaining > 0) {
                        out.write(buf, 0, Math.min(n, remaining));
                    }
                    if (n > remaining) {
                        truncated = true;
                    }
                }
            } catch (IOException ignored) {
                // Stream closed on process termination
            }
        }

        String text() {
            return out.toString(StandardCharsets.UTF_8);
        }
    }
}
