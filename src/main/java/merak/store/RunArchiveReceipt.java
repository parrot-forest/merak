package merak.store;

import java.util.*;

/** 绑定确切快照与归档摘要；调用者负责先可靠保存归档及已确认outbox，不是外部存储证明。 */
public record RunArchiveReceipt(
        UUID runId,
        long revision,
        long ownerEpoch,
        long lastSequence,
        String payloadSha256,
        String archiveSha256) {
    public RunArchiveReceipt {
        Objects.requireNonNull(runId);
        if (revision < 0
                || ownerEpoch < 1
                || lastSequence < 0
                || payloadSha256 == null
                || !payloadSha256.matches("[a-f0-9]{64}")
                || archiveSha256 == null
                || !archiveSha256.matches("[a-f0-9]{64}"))
            throw new IllegalArgumentException("Invalid run archive receipt");
    }
}
