package merak;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import java.nio.file.Files;
import java.nio.file.Path;
import static org.junit.jupiter.api.Assertions.*;

/** 每个来源文件都必须有保留实现或明确的合并目标，保留类型必须可加载。 */
class MigrationCompletenessTest {
    @Test
    void everyOriginalSourceAndTestHasAnImplementationOrMergedReplacement() throws Exception {
        JsonNode inventory =
                new ObjectMapper().readTree(Path.of("migration-inventory.json").toFile());
        assertEquals(103, inventory.get("mainSourceCount").intValue());
        assertEquals(19, inventory.get("testSourceCount").intValue());
        assertEquals(122, inventory.get("files").size());
        for (JsonNode file : inventory.get("files")) {
            assertTrue(file.get("originalSha256").textValue().matches("[a-f0-9]{64}"));
            String target = file.get("target").textValue();
            if ("merged".equals(file.path("disposition").asText())) {
                for (JsonNode replacement : file.get("replacements")) {
                    assertTrue(
                            Files.isRegularFile(Path.of(replacement.textValue())),
                            "遗漏合并目标: " + replacement);
                }
                continue;
            }
            assertTrue(Files.isRegularFile(Path.of(target)), "遗漏文件: " + target);
            String name =
                    "merak."
                            + file.get("relativePath")
                                    .textValue()
                                    .replace('/', '.')
                                    .replaceFirst("\\.java$", "");
            assertNotNull(
                    Class.forName(name, false, getClass().getClassLoader()), "遗漏编译类型: " + name);
        }
    }
}
