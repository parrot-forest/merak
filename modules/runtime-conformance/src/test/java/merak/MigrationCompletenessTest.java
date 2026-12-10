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
            String disposition = file.path("disposition").asText();
            assertTrue(java.util.Set.of("retained", "merged", "removed").contains(disposition));
            String name =
                    "merak."
                            + file.get("relativePath")
                                    .textValue()
                                    .replace('/', '.')
                                    .replaceFirst("\\.java$", "");
            if (!"retained".equals(disposition)) {
                assertTrue(file.path("replacements").size() > 0, "缺少迁移或删除验证目标");
                for (JsonNode replacement : file.get("replacements")) {
                    assertTrue(
                            Files.isRegularFile(Path.of(replacement.textValue())),
                            "遗漏合并目标: " + replacement);
                }
                if ("removed".equals(disposition)) {
                    assertFalse(file.path("reason").asText().isBlank(), "缺少明确删除理由");
                    assertFalse(Files.exists(Path.of(target)), "删除类型仍有源文件");
                    assertThrows(
                            ClassNotFoundException.class,
                            () -> Class.forName(name, false, getClass().getClassLoader()));
                }
                continue;
            }
            assertTrue(Files.isRegularFile(Path.of(target)), "遗漏文件: " + target);
            assertNotNull(
                    Class.forName(name, false, getClass().getClassLoader()), "遗漏编译类型: " + name);
        }
    }
}
