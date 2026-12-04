package merak.core.store;

/** @deprecated 仅为兼容保留的无行为类型，不提供存储、提交或恢复能力。 */
@Deprecated(since = "1.0", forRemoval = false)
public class StoreApi {
    public static StoreApi create() {
        return new StoreApi();
    }
}
