package merak.store;

import merak.api.Values;
import java.util.Base64;

/** Test-only bridge compiled against each runtime's own closed typed storage codec. */
public final class HistoricalCheckpointEncoding {
    private HistoricalCheckpointEncoding() {}

    public static String encode(Values data) {
        return Base64.getEncoder().encodeToString(StoreEncoding.encode(data, 16_777_216));
    }

    public static Values decode(String data) {
        return StoreEncoding.decode(Base64.getDecoder().decode(data), 16_777_216);
    }
}
