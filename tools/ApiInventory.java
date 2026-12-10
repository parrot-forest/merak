import org.w3c.dom.Document;
import org.w3c.dom.Element;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.transform.OutputKeys;
import javax.xml.transform.TransformerFactory;
import javax.xml.transform.dom.DOMSource;
import javax.xml.transform.stream.StreamResult;
import java.lang.reflect.Modifier;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Comparator;
import java.util.jar.JarFile;

/** 登记实际制品 API，包括继承、Lombok 生成和编译器桥接方法。 */
public final class ApiInventory {
    public static void main(String[] arguments) throws Exception {
        Document document = DocumentBuilderFactory.newInstance().newDocumentBuilder().newDocument();
        Element inventory = document.createElement("public-api");
        document.appendChild(inventory);
        int methods = 0;
        try (JarFile jar = new JarFile(arguments[0])) {
            for (String name :
                    jar.stream()
                            .map(entry -> entry.getName())
                            .filter(name -> name.endsWith(".class") && name.startsWith("merak/"))
                            .map(name -> name.substring(0, name.length() - 6).replace('/', '.'))
                            .sorted()
                            .toList()) {
                Class<?> type = Class.forName(name, false, ApiInventory.class.getClassLoader());
                if (!Modifier.isPublic(type.getModifiers())) continue;
                var loaded =
                        Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI())
                                .toRealPath();
                if (!loaded.equals(Path.of(arguments[0]).toRealPath())) {
                    throw new IllegalStateException(
                            "Public API class was loaded from another candidate: " + name);
                }
                Element entry = document.createElement("type");
                entry.setAttribute("name", name);
                entry.setAttribute(
                        "superclass",
                        type.getSuperclass() == null ? "" : type.getSuperclass().getName());
                entry.setAttribute("interfaces", Arrays.toString(type.getGenericInterfaces()));
                inventory.appendChild(entry);
                for (var constructor :
                        Arrays.stream(type.getConstructors())
                                .sorted(Comparator.comparing(Object::toString))
                                .toList()) {
                    Element member = document.createElement("constructor");
                    member.setAttribute("signature", constructor.toGenericString());
                    entry.appendChild(member);
                }
                for (var method :
                        Arrays.stream(type.getMethods())
                                .sorted(Comparator.comparing(Object::toString))
                                .toList()) {
                    Element member = document.createElement("method");
                    member.setAttribute("signature", method.toGenericString());
                    member.setAttribute("declared-by", method.getDeclaringClass().getName());
                    member.setAttribute(
                            "inherited", String.valueOf(method.getDeclaringClass() != type));
                    member.setAttribute("synthetic", String.valueOf(method.isSynthetic()));
                    member.setAttribute("bridge", String.valueOf(method.isBridge()));
                    entry.appendChild(member);
                    methods++;
                }
                for (var field :
                        Arrays.stream(type.getFields())
                                .sorted(Comparator.comparing(Object::toString))
                                .toList()) {
                    Element member = document.createElement("field");
                    member.setAttribute("signature", field.toGenericString());
                    member.setAttribute("declared-by", field.getDeclaringClass().getName());
                    entry.appendChild(member);
                }
            }
        }
        var transformer = TransformerFactory.newInstance().newTransformer();
        transformer.setOutputProperty(OutputKeys.INDENT, "yes");
        transformer.transform(
                new DOMSource(document), new StreamResult(Path.of(arguments[1]).toFile()));
        System.out.println(
                "public types="
                        + inventory.getChildNodes().getLength()
                        + ", visible method entries="
                        + methods);
    }
}
