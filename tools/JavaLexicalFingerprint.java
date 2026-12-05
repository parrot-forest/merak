import com.sun.tools.javac.parser.ScannerFactory;
import com.sun.tools.javac.parser.Tokens.TokenKind;
import com.sun.tools.javac.util.Context;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;

/** 排版校验：使用JDK词法器对原始token文本逐项计算摘要，不忽略字符串内部空白。 */
public final class JavaLexicalFingerprint {
    private JavaLexicalFingerprint() {}

    public static void main(String[] args) throws Exception {
        for (String name : args) {
            String source = Files.readString(Path.of(name), StandardCharsets.UTF_8);
            var scanner = ScannerFactory.instance(new Context()).newScanner(source, false);
            var digest = MessageDigest.getInstance("SHA-256");
            int count = 0;
            scanner.nextToken();
            while (scanner.token().kind != TokenKind.EOF) {
                var token = scanner.token();
                if (token.kind == TokenKind.ERROR) {
                    throw new IllegalArgumentException("Invalid Java token: " + name);
                }
                byte[] kind = token.kind.name().getBytes(StandardCharsets.UTF_8);
                byte[] text =
                        source.substring(token.pos, token.endPos).getBytes(StandardCharsets.UTF_8);
                digest.update(ByteBuffer.allocate(4).putInt(kind.length).array());
                digest.update(kind);
                digest.update(ByteBuffer.allocate(4).putInt(text.length).array());
                digest.update(text);
                count++;
                scanner.nextToken();
            }
            System.out.println(
                    name + "\t" + HexFormat.of().formatHex(digest.digest()) + "\t" + count);
        }
    }
}
