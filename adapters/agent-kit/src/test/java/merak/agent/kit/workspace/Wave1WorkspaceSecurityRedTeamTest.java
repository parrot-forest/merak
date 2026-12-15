package merak.agent.kit.workspace;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import merak.agent.ToolCall;
import merak.agent.ToolRegistry;
import merak.agent.kit.skills.SkillRegistry;
import merak.api.Values;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(30)
class Wave1WorkspaceSecurityRedTeamTest {

    @Test
    void localSandboxBlocksDanglingSymlinkShellInjectionAndScrubsEnv(@TempDir Path dir) throws Exception {
        Path ws = dir.resolve("ws");
        Path outside = dir.resolve("outside");
        Files.createDirectories(ws);
        Files.createDirectories(outside);

        // Dangling symlink pointing to non-existent file OUTSIDE jail must be rejected!
        Path danglingTarget = outside.resolve("never-create-me.txt");
        Files.createSymbolicLink(ws.resolve("dangle.txt"), danglingTarget);

        WorkspacePolicy policy =
                WorkspacePolicy.builder()
                        .requireApprovalForShell(false)
                        .allowedCommandPrefixes(Set.of("echo", "env"))
                        .build();
        LocalDirectorySandbox sandbox = new LocalDirectorySandbox(ws, policy);

        assertThrows(SecurityException.class, () -> sandbox.resolveJailed("dangle.txt"));
        assertThrows(SecurityException.class, () -> sandbox.resolveJailed("sub\0evil.txt"));

        // Shell metacharacter & subshell injection bypass attempts MUST ALL fail!
        for (String evil :
                List.of(
                        "echo ok; id",
                        "echo ok && id",
                        "echo ok | cat",
                        "echo $(id)",
                        "echo `id`",
                        "echo ok\nid",
                        "sh -c 'echo pwn'",
                        "/bin/sh -c id")) {
            assertThrows(
                    SecurityException.class,
                    () -> sandbox.exec(evil, Duration.ofSeconds(2), 4096),
                    "Must block shell injection: " + evil);
        }

        // Scrubbed environment only exposes safe minimal keys
        WorkspaceSandbox.CommandResult envRes = sandbox.exec("env", Duration.ofSeconds(2), 4096);
        assertEquals(0, envRes.exitCode());
        assertTrue(envRes.stdout().contains("HOME=" + sandbox.root()));
        assertFalse(envRes.stdout().contains("SSH_AUTH_SOCK="));
    }

    @Test
    void dockerSandboxEnforcesNonRootCapDropNoNewPrivsAndRejectsFlagInjection(@TempDir Path dir)
            throws Exception {
        Path ws = dir.resolve("ws");
        Files.createDirectories(ws);
        WorkspacePolicy policy =
                WorkspacePolicy.builder()
                        .allowedCommandPrefixes(Set.of("echo"))
                        .build();

        // Reject bad image / memory / cpu flag injection
        assertThrows(
                IllegalArgumentException.class,
                () -> new DockerCommandSandbox(ws, policy, "--privileged", "256m", "1.0", true, true));
        assertThrows(
                IllegalArgumentException.class,
                () -> new DockerCommandSandbox(ws, policy, "ubuntu:24.04", "256m --privileged", "1.0", true, true));

        DockerCommandSandbox docker =
                new DockerCommandSandbox(ws, policy, "ubuntu:24.04", "256m", "1.0", true, true);
        List<String> argv = docker.buildDockerCommand("echo safe");
        assertTrue(argv.contains("--user"));
        int userIdx = argv.indexOf("--user");
        assertFalse(argv.get(userIdx + 1).startsWith("0:"), "Container must never run as root");
        assertTrue(argv.contains("--cap-drop=ALL"));
        assertTrue(argv.contains("--security-opt=no-new-privileges:true"));
        assertTrue(argv.contains("--network=none"));
        assertTrue(argv.contains("--read-only"));

        // allowedCommandPrefixes cannot be bypassed via ';' even in Docker!
        assertThrows(SecurityException.class, () -> docker.buildDockerCommand("echo ok; rm -rf /workspace"));
    }

    @Test
    void workspaceToolkitBlocksRedosSymlinkWalkAndSkillRegistryHardening(@TempDir Path dir)
            throws Exception {
        Path ws = dir.resolve("ws");
        Path outside = dir.resolve("outside");
        Files.createDirectories(ws);
        Files.createDirectories(outside);

        Files.writeString(outside.resolve("secret.txt"), "TOP_SECRET_VALUE\n", StandardCharsets.UTF_8);
        Files.createSymbolicLink(ws.resolve("leak.txt"), outside.resolve("secret.txt"));
        Files.writeString(ws.resolve("redos.txt"), "a".repeat(32) + "!\n", StandardCharsets.UTF_8);

        WorkspacePolicy policy = WorkspacePolicy.defaults();
        LocalDirectorySandbox sandbox = new LocalDirectorySandbox(ws, policy);
        ToolRegistry tools = new ToolRegistry();
        WorkspaceToolkit.registerAll(tools, sandbox, policy);

        // fs.glob must NOT return symlink pointing outside
        Values globOut =
                tools.resolve(WorkspaceToolkit.FS_GLOB)
                        .client()
                        .invoke(new ToolCall("g1", WorkspaceToolkit.FS_GLOB, Values.of("pattern", "*.txt")), null)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
        List<?> files = (List<?>) globOut.require("files", List.class);
        assertFalse(files.contains("leak.txt"), "fs.glob must skip symlinks");
        assertTrue(files.contains("redos.txt"));

        // fs.grep must NOT read symlinked outside file
        Values grepSecret =
                tools.resolve(WorkspaceToolkit.FS_GREP)
                        .client()
                        .invoke(new ToolCall("gr1", WorkspaceToolkit.FS_GREP, Values.of("pattern", "TOP_SECRET")), null)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
        assertTrue(((List<?>) grepSecret.require("matches", List.class)).isEmpty());

        // fs.grep must abort catastrophic backtracking ReDoS rapidly
        long t0 = System.nanoTime();
        assertThrows(
                IllegalArgumentException.class,
                () -> tools.resolve(WorkspaceToolkit.FS_GREP)
                        .client()
                        .invoke(new ToolCall("gr2", WorkspaceToolkit.FS_GREP, Values.of("pattern", "(a+){1,100}b")), null));
        assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0) < 3000, "ReDoS guard too slow");

        // SkillRegistry rejects symlink SKILL.md, duplicate name overwrite, and parses anchored ---
        Path skillDir = dir.resolve("skills");
        Path s1 = skillDir.resolve("alpha");
        Path s2 = skillDir.resolve("beta");
        Files.createDirectories(s1);
        Files.createDirectories(s2);
        Files.writeString(
                s1.resolve("SKILL.md"),
                "---\nname: dup-skill\ndescription: First\n---\nBody with --- inside\n",
                StandardCharsets.UTF_8);
        Files.writeString(
                s2.resolve("SKILL.md"),
                "---\nname: dup-skill\ndescription: Second\n---\nEvil override\n",
                StandardCharsets.UTF_8);

        SkillRegistry reg = new SkillRegistry();
        reg.registerSkillFile(s1.resolve("SKILL.md"));
        assertTrue(reg.find("dup-skill").orElseThrow().body().contains("--- inside"));
        assertThrows(IllegalArgumentException.class, () -> reg.registerSkillFile(s2.resolve("SKILL.md")));

        Path symSkill = dir.resolve("sym-skill.md");
        Files.createSymbolicLink(symSkill, s1.resolve("SKILL.md"));
        assertThrows(SecurityException.class, () -> reg.registerSkillFile(symSkill));
    }
}
