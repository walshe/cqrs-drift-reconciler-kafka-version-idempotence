package example.cqrs;

import example.cqrs.command.ProductCommandHandler;
import example.cqrs.command.WriteStore;
import example.cqrs.messaging.DeadLetterPublisher;
import example.cqrs.messaging.FaultyHandler;
import example.cqrs.messaging.OutboxRelay;
import example.cqrs.messaging.ProductEventConsumer;
import example.cqrs.messaging.Topics;
import example.cqrs.query.ProductQueries;
import example.cqrs.query.Projector;
import example.cqrs.query.ReadStore;
import example.cqrs.reconcile.Reconciler;
import java.time.Clock;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.function.Function;

/** Wires the components together by hand. */
public final class Application implements AutoCloseable {

    public final Settings settings;
    public final Database writeDatabase;
    public final Database readDatabase;
    public final Topics topics;
    public final WriteStore writeStore;
    public final ReadStore readStore;
    public final ProductCommandHandler commands;
    public final ProductQueries queries;
    public final FaultyHandler projection;
    public final OutboxRelay relay;
    public final Reconciler reconciler;

    private final DeadLetterPublisher deadLetters;
    private ProductEventConsumer consumer;

    @FunctionalInterface
    private interface Resource {
        void close();
    }

    /** Closed in reverse order, so that nothing outlives what it depends on. */
    private final Deque<Resource> resources = new ArrayDeque<>();

    /** @throws InfrastructureException if a database or Kafka cannot be reached */
    public Application(Settings settings, Clock clock) {
        this(settings, clock, ReadStore::new);
    }

    /** Lets tests substitute a read store that misbehaves. */
    Application(Settings settings, Clock clock, Function<Database, ReadStore> readStoreFactory) {
        this.settings = settings;
        try {
            writeDatabase = Database.writeSide(settings.writeDatabase());
            resources.push(writeDatabase::close);
            readDatabase = Database.readSide(settings.readDatabase());
            resources.push(readDatabase::close);
            topics = new Topics(settings);
            resources.push(topics::close);
            topics.createMissing();

            writeStore = new WriteStore(writeDatabase);
            readStore = readStoreFactory.apply(readDatabase);
            commands = new ProductCommandHandler(writeStore, clock);
            queries = new ProductQueries(readStore);
            projection = new FaultyHandler(new Projector(readStore)::apply);
            reconciler = new Reconciler(writeStore, readStore, settings.gracePeriod(),
                    settings.reconcileBatchSize(), clock);
            relay = new OutboxRelay(writeStore, settings);
            resources.push(relay::close);
            deadLetters = new DeadLetterPublisher(settings);
            resources.push(deadLetters::close);
        } catch (RuntimeException e) {
            close();
            throw e;
        }
    }

    public void startConsumer() {
        if (consumer == null) {
            consumer = ProductEventConsumer.start(settings, projection, deadLetters);
        }
    }

    /** Returns once the consumer has committed its work and left the group. */
    public void stopConsumer() {
        if (consumer != null) {
            consumer.close();
            consumer = null;
        }
    }

    @Override
    public void close() {
        stopConsumer();
        while (!resources.isEmpty()) {
            resources.pop().close();
        }
    }
}
