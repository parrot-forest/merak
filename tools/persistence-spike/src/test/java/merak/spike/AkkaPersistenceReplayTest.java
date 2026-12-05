package merak.spike;

import akka.actor.testkit.typed.javadsl.ActorTestKit;
import akka.persistence.typed.PersistenceId;
import akka.persistence.typed.javadsl.*;
import akka.persistence.testkit.PersistenceTestKitPlugin;
import akka.persistence.testkit.javadsl.PersistenceTestKit;
import com.typesafe.config.ConfigFactory;
import org.junit.jupiter.api.*;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;

/** 验证现用Apache许可版本的事件恢复模型；testkit不是耐久日志。 */
@Timeout(20)
class AkkaPersistenceReplayTest {
    interface Command {}

    record Add(int delta, CompletableFuture<Integer> reply) implements Command {}

    record Read(CompletableFuture<Integer> reply) implements Command {}

    static final class Counter extends EventSourcedBehavior<Command, Integer, Integer> {
        Counter(String id) {
            super(PersistenceId.ofUniqueId(id));
        }

        @Override
        public Integer emptyState() {
            return 0;
        }

        @Override
        public CommandHandler<Command, Integer, Integer> commandHandler() {
            return newCommandHandlerBuilder()
                    .forAnyState()
                    .onCommand(
                            Add.class,
                            (state, command) ->
                                    Effect()
                                            .persist(command.delta())
                                            .thenRun(next -> command.reply().complete(next)))
                    .onCommand(
                            Read.class,
                            (state, command) -> {
                                command.reply().complete(state);
                                return Effect().none();
                            })
                    .build();
        }

        @Override
        public EventHandler<Integer, Integer> eventHandler() {
            return (state, event) -> state + event;
        }
    }

    @Test
    void eventSourcedOwnerReplaysJournalAfterActorRestart() throws Exception {
        var testkit =
                ActorTestKit.create(
                        PersistenceTestKitPlugin.config().withFallback(ConfigFactory.load()));
        try {
            var journal = PersistenceTestKit.create(testkit.system());
            var first = testkit.spawn(new Counter("counter"));
            var accepted = new CompletableFuture<Integer>();
            first.tell(new Add(7, accepted));
            assertEquals(7, accepted.get(5, TimeUnit.SECONDS));
            journal.expectNextPersisted("counter", 7);
            testkit.stop(first);
            var restored = testkit.spawn(new Counter("counter"));
            var current = new CompletableFuture<Integer>();
            restored.tell(new Read(current));
            assertEquals(7, current.get(5, TimeUnit.SECONDS));
            assertEquals(java.util.List.of(7), journal.persistedInStorage("counter"));
        } finally {
            testkit.shutdownTestKit();
        }
    }

    @Test
    void differentActorSystemDoesNotRecoverTheTestPluginStorage() throws Exception {
        var config = PersistenceTestKitPlugin.config().withFallback(ConfigFactory.load());
        var first = ActorTestKit.create(config);
        try {
            var actor = first.spawn(new Counter("process-boundary"));
            var accepted = new CompletableFuture<Integer>();
            actor.tell(new Add(9, accepted));
            assertEquals(9, accepted.get(5, TimeUnit.SECONDS));
        } finally {
            first.shutdownTestKit();
        }
        var second = ActorTestKit.create(config);
        try {
            var actor = second.spawn(new Counter("process-boundary"));
            var current = new CompletableFuture<Integer>();
            actor.tell(new Read(current));
            assertEquals(0, current.get(5, TimeUnit.SECONDS));
        } finally {
            second.shutdownTestKit();
        }
    }
}
