package merak.internal;

import java.lang.ref.ReferenceQueue;
import java.lang.ref.WeakReference;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;

/** 工厂身份登记不调用业务equals/hashCode，不强引用历史实例。 */
final class FactoryInstances {
    private static final ReferenceQueue<Object> COLLECTED = new ReferenceQueue<>();
    private static final Set<Identity> USED = new HashSet<>();
    private static final Map<Identity, ReentrantLock> LOCKS = new HashMap<>();

    private FactoryInstances() {}

    static synchronized boolean claim(Object value) {
        drain();
        return USED.add(new Identity(value));
    }

    static synchronized ReentrantLock sharedLock(Object value) {
        drain();
        return LOCKS.computeIfAbsent(new Identity(value), ignored -> new ReentrantLock());
    }

    private static void drain() {
        Identity old;
        while ((old = (Identity) COLLECTED.poll()) != null) {
            USED.remove(old);
            LOCKS.remove(old);
        }
    }

    private static final class Identity extends WeakReference<Object> {
        private final int hash;

        Identity(Object object) {
            super(java.util.Objects.requireNonNull(object, "instance"), COLLECTED);
            hash = System.identityHashCode(object);
        }

        @Override
        public int hashCode() {
            return hash;
        }

        @Override
        public boolean equals(Object other) {
            return this == other
                    || other instanceof Identity identity
                            && get() != null
                            && get() == identity.get();
        }
    }
}
