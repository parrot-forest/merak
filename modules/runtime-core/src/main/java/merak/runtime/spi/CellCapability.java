package merak.runtime.spi;

/** 协调后端必须提供的承载合同；图、Agent和预算语义由共享内核实现。 */
public enum CellCapability {
    SERIAL_OWNER,
    ORDERED_MESSAGES,
    KEYED_TIMERS,
    CHILD_STOP_WATCH,
    STRUCTURED_TERMINATION
}
