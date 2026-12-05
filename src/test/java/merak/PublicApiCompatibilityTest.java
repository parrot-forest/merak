package merak;

import org.junit.jupiter.api.Test;
import org.w3c.dom.Element;
import javax.xml.parsers.DocumentBuilderFactory;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Set;
import java.util.stream.Collectors;
import static org.junit.jupiter.api.Assertions.*;

/** 固定公开签名合同，新增API允许，移除或更改必须显式更新迁移裁定。 */
class PublicApiCompatibilityTest {
    @Test
    void baselinePublicConstructorsMethodsAndFieldsRemainAvailable() throws Exception {
        var parser = DocumentBuilderFactory.newInstance();
        parser.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
        var types =
                parser.newDocumentBuilder()
                        .parse(Path.of("docs/analysis/current-public-api.xml").toFile())
                        .getDocumentElement()
                        .getChildNodes();
        int checked = 0;
        for (int index = 0; index < types.getLength(); index++) {
            if (!(types.item(index) instanceof Element entry)) continue;
            Class<?> type =
                    Class.forName(entry.getAttribute("name"), false, getClass().getClassLoader());
            Set<String> methods =
                    Arrays.stream(type.getMethods())
                            .map(
                                    method ->
                                            contractSignature(method.toGenericString())
                                                    .replace(
                                                            " "
                                                                    + method.getDeclaringClass()
                                                                            .getName()
                                                                    + ".",
                                                            " owner."))
                            .collect(Collectors.toSet());
            Set<String> constructors =
                    Arrays.stream(type.getConstructors())
                            .map(value -> value.toGenericString())
                            .collect(Collectors.toSet());
            Set<String> fields =
                    Arrays.stream(type.getFields())
                            .map(value -> value.toGenericString())
                            .collect(Collectors.toSet());
            var members = entry.getChildNodes();
            for (int memberIndex = 0; memberIndex < members.getLength(); memberIndex++) {
                if (!(members.item(memberIndex) instanceof Element member)) continue;
                Set<String> available =
                        switch (member.getTagName()) {
                            case "method" -> methods;
                            case "constructor" -> constructors;
                            case "field" -> fields;
                            default -> throw new AssertionError(member.getTagName());
                        };
                String expected = contractSignature(member.getAttribute("signature"));
                if (member.getTagName().equals("method")) {
                    expected =
                            expected.replace(
                                    " " + member.getAttribute("declared-by") + ".", " owner.");
                }
                assertTrue(
                        available.contains(expected),
                        () -> "API兼容变化需明确裁定: " + member.getAttribute("signature"));
                checked++;
            }
        }
        assertTrue(checked > 0, "兼容清单不得为空");
    }

    private static String contractSignature(String signature) {
        // native/synchronized是实现标志，不改变调用描述符；final/访问性仍严格比较。
        return signature.replace(" native ", " ").replace(" synchronized ", " ");
    }
}
