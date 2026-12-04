package merak.core.engine;

/** @deprecated 仅为兼容保留的无行为类型；执行入口使用 {@link merak.MerakEngine}。 */
@Deprecated(since = "1.0", forRemoval = false)
public class EngineApi {
    public static EngineApi create() {
        return new EngineApi();
    }
}
