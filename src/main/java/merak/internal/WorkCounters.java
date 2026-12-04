package merak.internal;

import java.util.concurrent.atomic.AtomicInteger;

/** 只统计登记到本运行时的工作，借入宿主线程池时不混入其它应用任务。 */
final class WorkCounters {
    final AtomicInteger running = new AtomicInteger();
    final AtomicInteger queued = new AtomicInteger();
}
