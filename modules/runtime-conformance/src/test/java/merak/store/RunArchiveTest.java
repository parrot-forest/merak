package merak.store;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.io.*;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.*;
import java.util.zip.*;
import static org.junit.jupiter.api.Assertions.*;

class RunArchiveTest {
    private static StoredRun run(RunState state) {
        return new StoredRun(
                UUID.randomUUID(),
                8,
                4,
                new GraphReference("graph", "v2", 1, "a".repeat(64), "handler"),
                new TaskReference("codec", "1"),
                Instant.parse("2026-11-30T00:00:00.123456789Z"),
                Optional.empty(),
                state,
                false,
                Values.copyOf(
                        Map.of("integer", 7, "long", 7L, "decimal", new BigDecimal("1.000"))));
    }

    private static byte[] payload(StoredRun run) {
        return StoreEncoding.encode(RunDocuments.document(run), 4096);
    }

    private static RunArchive archive() {
        var run = run(RunState.SUCCEEDED);
        return RunArchive.create(run, 17, 1000, payload(run));
    }

    private static Values manifest(RunArchive archive) {
        return Values.copyOf(
                Map.of(
                        "formatVersion",
                        1,
                        "runId",
                        archive.run().runId().toString(),
                        "revision",
                        archive.run().revision(),
                        "ownerEpoch",
                        archive.run().ownerEpoch(),
                        "lastSequence",
                        archive.lastSequence(),
                        "touchedMillis",
                        archive.touchedAt().toEpochMilli(),
                        "payloadSha256",
                        archive.receipt().payloadSha256()));
    }

    private static byte[] zip(
            String firstName, byte[] manifest, byte[] payload, boolean extra, boolean compressed)
            throws IOException {
        var output = new ByteArrayOutputStream();
        try (var zip = new ZipOutputStream(output)) {
            entry(zip, firstName, manifest, compressed);
            entry(zip, "run.json", payload, compressed);
            if (extra) entry(zip, "third", new byte[] {1}, compressed);
        }
        return output.toByteArray();
    }

    private static void entry(ZipOutputStream zip, String name, byte[] bytes, boolean compressed)
            throws IOException {
        var entry = new ZipEntry(name);
        entry.setTime(0);
        if (!compressed) {
            var crc = new CRC32();
            crc.update(bytes);
            entry.setMethod(ZipEntry.STORED);
            entry.setSize(bytes.length);
            entry.setCompressedSize(bytes.length);
            entry.setCrc(crc.getValue());
        }
        zip.putNextEntry(entry);
        zip.write(bytes);
        zip.closeEntry();
    }

    @Test
    void archiveIsDeterministicAndDefensiveAndRetainsExactNumericTypes() {
        var archive = archive();
        var second = RunArchive.create(archive.run(), 17, 1000, payload(archive.run()));
        assertArrayEquals(archive.encoded(), second.encoded());
        var encoded = archive.encoded();
        encoded[0] = 0;
        var read = RunArchive.read(archive.encoded(), archive.receipt().archiveSha256(), 4096);
        assertEquals(archive.receipt(), read.receipt());
        assertEquals(archive.run(), read.run());
        assertInstanceOf(Integer.class, read.run().checkpoint().asMap().get("integer"));
        assertInstanceOf(Long.class, read.run().checkpoint().asMap().get("long"));
        assertEquals(new BigDecimal("1.000"), read.run().checkpoint().asMap().get("decimal"));
        assertFalse(read.toString().contains("decimal"));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "revision",
                "ownerEpoch",
                "lastSequence",
                "touchedMillis",
                "payloadSha256",
                "runId",
                "formatVersion",
                "extraField",
                "terminal"
            })
    void malformedTypedManifestAndNonterminalSnapshotFailExplicitly(String kind) throws Exception {
        var archive = archive();
        var fields = new LinkedHashMap<>(manifest(archive).asMap());
        byte[] payload = payload(archive.run());
        if (kind.equals("extraField")) fields.put("private", "private-value");
        else if (kind.equals("terminal")) {
            payload = payload(run(RunState.RUNNING));
            fields.put("payloadSha256", RunDocuments.hash(payload));
        } else fields.put(kind, List.of("private-value"));
        var encoded =
                zip(
                        "manifest.json",
                        StoreEncoding.encode(Values.copyOf(fields), 4096),
                        payload,
                        false,
                        false);
        assertCorrupt(encoded, RunDocuments.hash(encoded), 4096);
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "extraEntry",
                "path",
                "compression",
                "crc",
                "truncated",
                "trailing",
                "digest",
                "limit",
                "oversizedManifest",
                "oversizedPayload"
            })
    void archiveBoundsAndFixedZipStructureAreEnforced(String kind) throws Exception {
        var archive = archive();
        byte[] manifest = StoreEncoding.encode(manifest(archive), 4096),
                payload = payload(archive.run());
        if (kind.equals("oversizedManifest")) manifest = new byte[4097];
        if (kind.equals("oversizedPayload")) payload = new byte[4097];
        byte[] bytes =
                zip(
                        kind.equals("path") ? "../manifest.json" : "manifest.json",
                        manifest,
                        payload,
                        kind.equals("extraEntry"),
                        kind.equals("compression"));
        if (kind.equals("truncated")) bytes = Arrays.copyOf(bytes, bytes.length - 22);
        if (kind.equals("trailing")) bytes = Arrays.copyOf(bytes, bytes.length + 1);
        if (kind.equals("crc")) bytes[bytes.length / 2] ^= 1;
        assertCorrupt(
                bytes,
                kind.equals("digest") ? "0".repeat(64) : RunDocuments.hash(bytes),
                kind.equals("limit") ? 256 : 4096);
    }

    @Test
    void invalidPublicLimitsAndReceiptsAreRejected() {
        var archive = archive();
        assertThrows(
                IllegalArgumentException.class,
                () -> RunArchive.read(archive.encoded(), archive.receipt().archiveSha256(), 255));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new RunArchiveReceipt(
                                UUID.randomUUID(), -1, 1, 0, "a".repeat(64), "b".repeat(64)));
        assertCorrupt(null, "0".repeat(64), 4096);
        assertCorrupt(archive.encoded(), null, 4096);
    }

    private static void assertCorrupt(byte[] bytes, String digest, int maximum) {
        var error =
                assertThrows(
                        RunStoreException.class, () -> RunArchive.read(bytes, digest, maximum));
        assertEquals(RunStoreException.Code.CORRUPT_DATA, error.code());
        assertNull(error.getCause());
        assertFalse(error.toString().contains("private-value"));
    }
}
