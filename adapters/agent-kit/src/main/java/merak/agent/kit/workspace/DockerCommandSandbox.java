package merak.agent.kit.workspace;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;

/**
 * Docker container workspace sandbox that jails file operations via {@link LocalDirectorySandbox}
 * and executes commands inside an ephemeral, network-isolated, resource-capped container.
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
        if (image == null || image.isBlank()) throw new IllegalArgumentException("Docker image required");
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
        fileJail.validateCommand(command);
        List<String> argv = new ArrayList<>();
        argv.add("docker");
        argv.add("run");
        argv.add("--rm");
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
        List<String> argv = buildDockerCommand(command);
        ProcessBuilder pb = new ProcessBuilder(argv);
        Process proc = pb.start();
        byte[] stdout = proc.getInputStream().readNBytes(maxOutputBytes);
        byte[] stderr = proc.getErrorStream().readNBytes(maxOutputBytes);
        boolean finished = proc.waitFor(timeout.toMillis(), java.util.concurrent.TimeUnit.MILLISECONDS);
        if (!finished) {
            proc.destroyForcibly();
        }
        return new CommandResult(
                finished ? proc.exitValue() : -1,
                new String(stdout, java.nio.charset.StandardCharsets.UTF_8),
                new String(stderr, java.nio.charset.StandardCharsets.UTF_8),
                !finished,
                stdout.length >= maxOutputBytes || stderr.length >= maxOutputBytes);
    }
}
