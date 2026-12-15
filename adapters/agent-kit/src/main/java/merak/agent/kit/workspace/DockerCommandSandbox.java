package merak.agent.kit.workspace;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

/**
 * Docker container workspace sandbox that jails file operations via {@link LocalDirectorySandbox}
 * and executes commands inside an ephemeral, non-root, capability-dropped, network-isolated,
 * resource-capped container.
 *
 * <p>Drains stdout and stderr concurrently on daemon threads with synchronized, UTF-8-safe bounded
 * byte limits prior to {@link Process#waitFor(long, TimeUnit)} so neither hanging commands nor full
 * OS pipe buffers can deadlock the caller. Always removes the ephemeral container in a {@code
 * try/finally} block on timeout, error, or interruption so zero orphan containers leak.
 */
public final class DockerCommandSandbox implements WorkspaceSandbox {
    private static final Pattern SAFE_LIMIT = Pattern.compile("^[0-9]+(\\.[0-9]+)?[kKmMgGbB]?$");
    private static final Pattern SAFE_IMAGE = Pattern.compile("^[a-zA-Z0-9][a-zA-Z0-9._/:@-]{0,254}$");
    private static final Pattern SAFE_CONTAINER_NAME = Pattern.compile("^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}$");

    private final LocalDirectorySandbox fileJail;
    private final String image;
    private final String memoryLimit;
    private final String cpuLimit;
    private final boolean disableNetwork;
    private final boolean readOnlyRootFs;
    private final String containerUser;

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
        String hostPath = fileJail.root().toAbsolutePath().toString();
        if (hostPath.indexOf(':') >= 0 || hostPath.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("Workspace path must not contain ':' or NUL for Docker bind mount: " + hostPath);
        }
        if (image == null || image.isBlank() || image.startsWith("-") || !SAFE_IMAGE.matcher(image).matches()) {
            throw new IllegalArgumentException("Invalid Docker image name: " + image);
        }
        String mem = memoryLimit == null ? "512m" : memoryLimit;
        String cpu = cpuLimit == null ? "1.0" : cpuLimit;
        if (!SAFE_LIMIT.matcher(mem).matches()) {
            throw new IllegalArgumentException("Invalid Docker memory limit: " + mem);
        }
        if (!SAFE_LIMIT.matcher(cpu).matches()) {
            throw new IllegalArgumentException("Invalid Docker CPU limit: " + cpu);
        }
        this.image = image;
        this.memoryLimit = mem;
        this.cpuLimit = cpu;
        this.disableNetwork = disableNetwork;
        this.readOnlyRootFs = readOnlyRootFs;
        this.containerUser = resolveNonRootContainerUser(fileJail.root());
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
        fileJail.validateCommand(command, false);
        if (containerName != null && !containerName.isBlank()
                && !SAFE_CONTAINER_NAME.matcher(containerName).matches()) {
            throw new IllegalArgumentException("Invalid container name: " + containerName);
        }
        List<String> argv = new ArrayList<>();
        argv.add("docker");
        argv.add("run");
        argv.add("--rm");
        if (containerName != null && !containerName.isBlank()) {
            argv.add("--name");
            argv.add(containerName);
        }
        argv.add("--user");
        argv.add(containerUser);
        argv.add("--cap-drop=ALL");
        argv.add("--security-opt=no-new-privileges:true");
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
        boolean completedCleanly = false;
        try {
            CommandResult result = execArgv(argv, timeout, maxOutputBytes);
            completedCleanly = !result.timedOut();
            return result;
        } finally {
            if (!completedCleanly) {
                bestEffortRemoveContainer(containerName);
            }
        }
    }

    /**
     * Executes an arbitrary argv with concurrent bounded stdout/stderr draining and strict wall-time
     * timeout kill. Package-private for direct pipe-deadlock and timeout verification.
     */
    static CommandResult execArgv(List<String> argv, Duration timeout, int maxOutputBytes)
            throws IOException, InterruptedException {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative() || timeout.isZero()) {
            throw new IllegalArgumentException("timeout must be positive");
        }
        int cap = Math.max(1, maxOutputBytes);
        ProcessBuilder pb = new ProcessBuilder(argv);
        Process proc = pb.start();
        LocalDirectorySandbox.BoundedCollector outBuf = new LocalDirectorySandbox.BoundedCollector(cap);
        LocalDirectorySandbox.BoundedCollector errBuf = new LocalDirectorySandbox.BoundedCollector(cap);
        Thread tOut = new Thread(() -> outBuf.drain(proc.getInputStream()), "merak-docker-stdout");
        Thread tErr = new Thread(() -> errBuf.drain(proc.getErrorStream()), "merak-docker-stderr");
        tOut.setDaemon(true);
        tErr.setDaemon(true);
        tOut.start();
        tErr.start();

        boolean finished = false;
        try {
            finished = proc.waitFor(timeout.toNanos(), TimeUnit.NANOSECONDS);
            if (!finished) {
                LocalDirectorySandbox.killProcessTree(proc);
            }
        } catch (InterruptedException interrupted) {
            LocalDirectorySandbox.killProcessTree(proc);
            Thread.currentThread().interrupt();
            throw interrupted;
        } finally {
            if (!finished && proc.isAlive()) {
                LocalDirectorySandbox.killProcessTree(proc);
            }
        }
        tOut.join(1000);
        tErr.join(1000);

        return new CommandResult(
                finished ? proc.exitValue() : -1,
                outBuf.text(),
                errBuf.text(),
                !finished,
                outBuf.isTruncated() || errBuf.isTruncated());
    }

    /**
     * Selects a guaranteed non-root {@code uid:gid} for the container: uses the workspace owner's
     * POSIX uid:gid when non-root (so bind-mounted workspace writes succeed cleanly without
     * root-owned artifacts), falling back to {@code 65534:65534} (nobody) whenever uid is 0 or
     * POSIX attributes are unavailable.
     */
    private static String resolveNonRootContainerUser(Path workspaceDir) {
        try {
            Object uid = Files.getAttribute(workspaceDir, "unix:uid");
            Object gid = Files.getAttribute(workspaceDir, "unix:gid");
            if (uid instanceof Number u && gid instanceof Number g && u.intValue() > 0 && g.intValue() > 0) {
                return u.intValue() + ":" + g.intValue();
            }
        } catch (Throwable ignored) {
            // Non-POSIX filesystem
        }
        return "65534:65534";
    }

    private static void bestEffortRemoveContainer(String containerName) {
        try {
            Process rm = new ProcessBuilder("docker", "rm", "-f", containerName).start();
            rm.waitFor(3, TimeUnit.SECONDS);
        } catch (Exception ignored) {
            // Container may already have exited cleanly
        }
    }
}
