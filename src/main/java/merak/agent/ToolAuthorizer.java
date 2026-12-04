package merak.agent;

/** 宿主在原worker上实时裁定；只能进一步限制会话权限，不授予未声明范围。 */
@FunctionalInterface
public interface ToolAuthorizer {
    boolean authorize(ToolAuthorizationRequest request) throws Exception;
}
