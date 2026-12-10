package merak.runtime;

/** 节点业务执行资源；与协调后端独立。原生异步只在准备和续接时占用worker。 */
public enum ExecutionMode {
    PLATFORM,
    NATIVE_ASYNC,
    VIRTUAL
}
