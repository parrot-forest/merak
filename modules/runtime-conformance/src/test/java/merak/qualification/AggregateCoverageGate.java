package merak.qualification;

import java.io.StringReader;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import javax.xml.XMLConstants;
import javax.xml.parsers.DocumentBuilderFactory;
import org.w3c.dom.Element;
import org.xml.sax.InputSource;

/** 校验实际聚合报告，避免只检查没有生产代码的合同测试模块。 */
public final class AggregateCoverageGate {
    private AggregateCoverageGate() {}

    record Counter(long missed, long covered) {
        Counter {
            if (missed < 0 || covered < 0) {
                throw new IllegalArgumentException("Negative coverage counter");
            }
            Math.addExact(missed, covered);
        }

        long total() {
            return missed + covered;
        }

        Counter plus(Counter other) {
            return new Counter(
                    Math.addExact(missed, other.missed), Math.addExact(covered, other.covered));
        }

        void require(BigDecimal minimum, String type) {
            if (total() == 0
                    || BigDecimal.valueOf(covered)
                                    .compareTo(BigDecimal.valueOf(total()).multiply(minimum))
                            < 0) {
                throw new IllegalStateException(
                        type
                                + " coverage below "
                                + minimum
                                + ": covered="
                                + covered
                                + ", missed="
                                + missed);
            }
        }
    }

    public static void main(String[] arguments) throws Exception {
        if (arguments.length != 1) {
            throw new IllegalArgumentException("Expected aggregate jacoco.xml path");
        }
        verify(Path.of(arguments[0]), productionModules(Runtime.version().feature()));
    }

    static Set<String> productionModules(int javaFeature) {
        if (javaFeature < 17) {
            throw new IllegalArgumentException("Runtime conformance requires Java 17 or later");
        }
        return javaFeature >= 21
                ? Set.of(
                        "merak-runtime-core",
                        "merak-runtime-akka",
                        "merak-runtime-executor",
                        "merak-dispatch-virtual")
                : Set.of("merak-runtime-core", "merak-runtime-akka", "merak-runtime-executor");
    }

    static void verify(Path report, Set<String> expectedModules) throws Exception {
        if (expectedModules.isEmpty()) {
            throw new IllegalArgumentException("Expected production modules must not be empty");
        }
        var factory = DocumentBuilderFactory.newInstance();
        factory.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true);
        factory.setFeature("http://xml.org/sax/features/external-general-entities", false);
        factory.setFeature("http://xml.org/sax/features/external-parameter-entities", false);
        factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_DTD, "");
        factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_SCHEMA, "");
        var builder = factory.newDocumentBuilder();
        builder.setEntityResolver((publicId, systemId) -> new InputSource(new StringReader("")));
        var root = builder.parse(report.toFile()).getDocumentElement();
        if (!root.getTagName().equals("report")) {
            throw new IllegalArgumentException("Not a JaCoCo report");
        }
        var modules = new HashSet<String>();
        var totals = new HashMap<String, Counter>();
        var children = root.getChildNodes();
        for (int index = 0; index < children.getLength(); index++) {
            if (!(children.item(index) instanceof Element group)
                    || !group.getTagName().equals("group")) {
                continue;
            }
            if (!modules.add(group.getAttribute("name"))) {
                throw new IllegalArgumentException("Duplicate production module");
            }
            var counters = counters(group);
            if (counters.get("LINE").total() == 0
                    || group.getElementsByTagName("class").getLength() == 0) {
                throw new IllegalStateException("Production module has no measured code");
            }
            counters.forEach((type, counter) -> totals.merge(type, counter, Counter::plus));
        }
        if (!modules.equals(expectedModules)) {
            throw new IllegalStateException("Incomplete production module coverage: " + modules);
        }
        var actual = counters(root);
        if (!actual.equals(totals)) {
            throw new IllegalStateException("Aggregate and module counters disagree");
        }
        actual.get("LINE").require(new BigDecimal("0.85"), "LINE");
        actual.get("BRANCH").require(new BigDecimal("0.75"), "BRANCH");
        System.out.println("Aggregate coverage passed: " + actual);
    }

    private static Map<String, Counter> counters(Element element) {
        var result = new HashMap<String, Counter>();
        var children = element.getChildNodes();
        for (int index = 0; index < children.getLength(); index++) {
            if (children.item(index) instanceof Element counter
                    && counter.getTagName().equals("counter")) {
                String type = counter.getAttribute("type");
                if (result.putIfAbsent(
                                type,
                                new Counter(
                                        Long.parseLong(counter.getAttribute("missed")),
                                        Long.parseLong(counter.getAttribute("covered"))))
                        != null) {
                    throw new IllegalArgumentException("Duplicate coverage counter: " + type);
                }
            }
        }
        if (!result.keySet().containsAll(Set.of("LINE", "BRANCH"))) {
            throw new IllegalArgumentException("Missing line or branch coverage counter");
        }
        return result;
    }
}
