package merak.qualification;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.*;

class AggregateCoverageGateTest {
    @TempDir Path directory;

    private static String counters(int lines, int branches) {
        return "<counter type=\"LINE\" missed=\""
                + (100 - lines)
                + "\" covered=\""
                + lines
                + "\"/><counter type=\"BRANCH\" missed=\""
                + (100 - branches)
                + "\" covered=\""
                + branches
                + "\"/>";
    }

    private Path report(String body) throws Exception {
        var path = directory.resolve("jacoco.xml");
        Files.writeString(
                path,
                "<?xml version=\"1.0\"?>"
                        + "<!DOCTYPE report SYSTEM \"file:///missing/report.dtd\">"
                        + "<report name=\"fixture\">"
                        + body
                        + "</report>");
        return path;
    }

    private static String group(String name, int lines, int branches) {
        return "<group name=\""
                + name
                + "\"><package name=\"merak\"><class name=\"Sample\"/>"
                + "</package>"
                + counters(lines, branches)
                + "</group>";
    }

    @Test
    void currentJdkProfilesRequireBothBackendsAndTheOptionalVirtualModule() {
        assertEquals(
                Set.of("merak-runtime-core", "merak-runtime-akka", "merak-runtime-executor"),
                AggregateCoverageGate.productionModules(17));
        assertEquals(
                Set.of(
                        "merak-runtime-core",
                        "merak-runtime-akka",
                        "merak-runtime-executor",
                        "merak-dispatch-virtual"),
                AggregateCoverageGate.productionModules(21));
        assertThrows(
                IllegalArgumentException.class, () -> AggregateCoverageGate.productionModules(16));
    }

    @Test
    void exactThresholdPassesWithoutResolvingExternalDtd() throws Exception {
        var path = report(group("core", 85, 75) + counters(85, 75));
        AggregateCoverageGate.verify(path, Set.of("core"));
    }

    @Test
    void eachThresholdRejectsAnInsufficientRatio() throws Exception {
        for (int[] counts : new int[][] {{84, 100}, {100, 74}}) {
            var path = report(group("core", counts[0], counts[1]) + counters(counts[0], counts[1]));
            assertThrows(
                    IllegalStateException.class,
                    () -> AggregateCoverageGate.verify(path, Set.of("core")));
        }
    }

    @Test
    void emptyMissingOrDuplicateModulesCannotPass() throws Exception {
        var missing = report(group("core", 100, 100) + counters(100, 100));
        assertThrows(
                IllegalStateException.class,
                () -> AggregateCoverageGate.verify(missing, Set.of("core", "backend")));
        var duplicate =
                report(group("core", 100, 100) + group("core", 100, 100) + counters(100, 100));
        assertThrows(
                IllegalArgumentException.class,
                () -> AggregateCoverageGate.verify(duplicate, Set.of("core")));
        var empty =
                report(
                        "<group name=\"core\">"
                                + counters(100, 100)
                                + "</group>"
                                + counters(100, 100));
        assertThrows(
                IllegalStateException.class,
                () -> AggregateCoverageGate.verify(empty, Set.of("core")));
    }

    @Test
    void rootCountersMustMatchActualModuleCounters() throws Exception {
        var path = report(group("core", 50, 50) + counters(100, 100));
        assertThrows(
                IllegalStateException.class,
                () -> AggregateCoverageGate.verify(path, Set.of("core")));
    }

    @Test
    void invalidCountersAndMissingReportsFailClosed() throws Exception {
        var path =
                report(
                        group("core", 100, 100)
                                + counters(100, 100).replace("covered=\"100\"", "covered=\"-1\""));
        assertThrows(
                IllegalArgumentException.class,
                () -> AggregateCoverageGate.verify(path, Set.of("core")));
        var noBranch =
                report(
                        group("core", 100, 100)
                                + "<counter type=\"LINE\" missed=\"0\" covered=\"100\"/>");
        assertThrows(
                IllegalArgumentException.class,
                () -> AggregateCoverageGate.verify(noBranch, Set.of("core")));
        assertThrows(
                Exception.class,
                () ->
                        AggregateCoverageGate.verify(
                                directory.resolve("missing.xml"), Set.of("core")));
    }
}
