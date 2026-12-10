package merak.runtime.spi;

/** 撤销请求不保证消息尚未进入邮箱，处理器仍须验证信号身份。 */
@FunctionalInterface
public interface ScheduledSignal {
    boolean cancel();
}
