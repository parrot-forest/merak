package merak.store;

import merak.api.Values;
import java.io.*;
import java.time.Instant;
import java.util.*;
import java.util.zip.*;

/** 有界且可校验的终态快照归档；只读恢复用于审计，不撤销墓碑或重放业务。 */
public final class RunArchive {
    private final StoredRun run;
    private final long lastSequence, touchedMillis;
    private final byte[] encoded;
    private final RunArchiveReceipt receipt;

    private RunArchive(
            StoredRun run, long lastSequence, long touchedMillis, byte[] payload, byte[] encoded) {
        if (!run.state().terminal() || lastSequence < 0) throw RunDocuments.corrupt();
        this.run = run;
        this.lastSequence = lastSequence;
        this.touchedMillis = touchedMillis;
        this.encoded = encoded;
        receipt =
                new RunArchiveReceipt(
                        run.runId(),
                        run.revision(),
                        run.ownerEpoch(),
                        lastSequence,
                        RunDocuments.hash(payload),
                        RunDocuments.hash(encoded));
    }

    static RunArchive create(StoredRun run, long sequence, long touchedMillis, byte[] payload) {
        var manifest = new LinkedHashMap<String, Object>();
        manifest.put("formatVersion", 1);
        manifest.put("runId", run.runId().toString());
        manifest.put("revision", run.revision());
        manifest.put("ownerEpoch", run.ownerEpoch());
        manifest.put("lastSequence", sequence);
        manifest.put("touchedMillis", touchedMillis);
        manifest.put("payloadSha256", RunDocuments.hash(payload));
        var buffer = new ByteArrayOutputStream();
        try (var zip = new ZipOutputStream(buffer)) {
            entry(zip, "manifest.json", StoreEncoding.encode(Values.copyOf(manifest), 4096));
            entry(zip, "run.json", payload);
        } catch (IOException failure) {
            throw new RunStoreException(RunStoreException.Code.UNAVAILABLE);
        }
        return new RunArchive(run, sequence, touchedMillis, payload, buffer.toByteArray());
    }

    private static void entry(ZipOutputStream zip, String name, byte[] bytes) throws IOException {
        var crc = new CRC32();
        crc.update(bytes);
        var entry = new ZipEntry(name);
        entry.setMethod(ZipEntry.STORED);
        entry.setTime(0);
        entry.setSize(bytes.length);
        entry.setCompressedSize(bytes.length);
        entry.setCrc(crc.getValue());
        zip.putNextEntry(entry);
        zip.write(bytes);
        zip.closeEntry();
    }

    public StoredRun run() {
        return run;
    }

    public long lastSequence() {
        return lastSequence;
    }

    public Instant touchedAt() {
        return Instant.ofEpochMilli(touchedMillis);
    }

    public RunArchiveReceipt receipt() {
        return receipt;
    }

    public byte[] encoded() {
        return encoded.clone();
    }

    public static RunArchive read(byte[] bytes, String expectedSha256, int maxPayloadBytes) {
        if (maxPayloadBytes < 256 || maxPayloadBytes > 16_777_216)
            throw new IllegalArgumentException("Invalid archive byte limit");
        if (bytes == null || bytes.length > maxPayloadBytes + 8192) throw RunDocuments.corrupt();
        byte[] encoded = bytes.clone();
        if (expectedSha256 == null
                || !expectedSha256.matches("[a-f0-9]{64}")
                || !RunDocuments.hash(encoded).equals(expectedSha256)) throw RunDocuments.corrupt();
        try (var zip = new ZipInputStream(new ByteArrayInputStream(encoded))) {
            var manifest = StoreEncoding.decode(read(zip, "manifest.json", 4096), 4096);
            var payload = read(zip, "run.json", maxPayloadBytes);
            if (zip.getNextEntry() != null
                    || !manifest.asMap()
                            .keySet()
                            .equals(
                                    Set.of(
                                            "formatVersion",
                                            "runId",
                                            "revision",
                                            "ownerEpoch",
                                            "lastSequence",
                                            "touchedMillis",
                                            "payloadSha256"))
                    || manifest.require("formatVersion", Integer.class) != 1
                    || !RunDocuments.hash(payload)
                            .equals(manifest.require("payloadSha256", String.class)))
                throw RunDocuments.corrupt();
            var run =
                    RunDocuments.parse(
                            UUID.fromString(manifest.require("runId", String.class)),
                            manifest.require("revision", Long.class),
                            manifest.require("ownerEpoch", Long.class),
                            StoreEncoding.decode(payload, maxPayloadBytes));
            var archive =
                    create(
                            run,
                            manifest.require("lastSequence", Long.class),
                            manifest.require("touchedMillis", Long.class),
                            payload);
            if (!Arrays.equals(encoded, archive.encoded)) throw RunDocuments.corrupt();
            return archive;
        } catch (IOException | RuntimeException failure) {
            throw RunDocuments.corrupt();
        }
    }

    private static byte[] read(ZipInputStream zip, String expected, int maximum)
            throws IOException {
        var entry = zip.getNextEntry();
        if (entry == null
                || !entry.getName().equals(expected)
                || entry.getMethod() != ZipEntry.STORED
                || entry.getSize() < 0
                || entry.getSize() > maximum) throw RunDocuments.corrupt();
        byte[] bytes = zip.readNBytes(maximum + 1);
        if (bytes.length > maximum || bytes.length != entry.getSize()) throw RunDocuments.corrupt();
        return bytes;
    }

    @Override
    public String toString() {
        return "RunArchive{runId="
                + run.runId()
                + ", revision="
                + run.revision()
                + ", ownerEpoch="
                + run.ownerEpoch()
                + '}';
    }
}
