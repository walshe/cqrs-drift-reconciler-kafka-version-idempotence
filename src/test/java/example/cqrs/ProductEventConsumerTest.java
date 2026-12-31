package example.cqrs;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.github.dockerjava.api.model.HostConfig;
import com.github.dockerjava.api.model.PortBinding;
import example.cqrs.command.ProductCommand.CreateProduct;
import example.cqrs.command.ProductCommand.DeleteProduct;
import example.cqrs.command.ProductCommand.UpdateProduct;
import example.cqrs.messaging.DeadLetterPublisher;
import example.cqrs.messaging.EventHandler;
import example.cqrs.messaging.ProductEvent;
import example.cqrs.messaging.ProductEventConsumer;
import example.cqrs.messaging.Topics;
import example.cqrs.query.ProductView;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;

class ProductEventConsumerTest {

    private final UUID id = UUID.randomUUID();
    private final UUID other = UUID.randomUUID();

    @Test
    void eventIsDeliveredAgainIfTheConsumerDiesBeforeCommitting() throws Exception {
        try (var app = new Application(TestInfrastructure.newSettings(), Clock.systemUTC());
             var deadLetters = new DeadLetterPublisher(app.settings)) {
            app.commands.handle(new CreateProduct(id, "Lamp", 1000, 5));
            app.relay.runOnce();

            List<ProductEvent> deliveries = new CopyOnWriteArrayList<>();
            EventHandler applyThenDie = event -> {
                app.projection.handle(event);
                deliveries.add(event);
                throw new SimulatedCrash();
            };
            try (var consumer = ProductEventConsumer.start(app.settings, applyThenDie, deadLetters)) {
                Await.until("the event is applied", () -> !deliveries.isEmpty());
            }
            List<ProductView> afterFirst = app.readStore.findAll();
            assertEquals(1, afterFirst.size());
            assertEquals(Map.of(), app.topics.committedOffsets());

            EventHandler recording = event -> {
                app.projection.handle(event);
                deliveries.add(event);
            };
            try (var consumer = ProductEventConsumer.start(app.settings, recording, deadLetters)) {
                Await.until("the offset is committed", app.topics::consumerHasCaughtUp);
            }
            assertEquals(2, deliveries.size());
            assertEquals(deliveries.get(0), deliveries.get(1));
            assertEquals(afterFirst, app.readStore.findAll());
        }
    }

    /** An Error, so that the consumer cannot treat it as a failed attempt. Prints no stack trace. */
    private static final class SimulatedCrash extends Error {
        SimulatedCrash() {
            super("Simulated crash", null, false, false);
        }
    }

    @Test
    void changesMadeWhileTheConsumerIsStoppedAreAppliedAfterRestart() throws Exception {
        try (var app = new Application(TestInfrastructure.newSettings(), Clock.systemUTC())) {
            app.startConsumer();
            app.commands.handle(new CreateProduct(id, "Lamp", 1000, 5));
            app.commands.handle(new CreateProduct(other, "Chair", 1000, 5));
            app.relay.runOnce();
            Await.until("both products are visible", () -> app.queries.all().size() == 2);

            app.stopConsumer();
            app.commands.handle(new UpdateProduct(id, "Lamp", 900, 5));
            app.commands.handle(new UpdateProduct(id, "Lamp", 800, 5));
            app.commands.handle(new DeleteProduct(other));
            app.relay.runOnce();
            assertEquals(2, app.queries.all().size());

            app.startConsumer();
            Await.until("the consumer has caught up", app.topics::consumerHasCaughtUp);
            assertEquals(List.of(new ProductView(id, "Lamp", 800, 5, 3, false)), app.queries.all());
        }
    }

    @Test
    void readStoreOutageDelaysEventsButDeadLettersNone() throws Exception {
        int port = freePort();
        try (var readDb = TestInfrastructure.newPostgres()) {
            // A fixed port, so that the address is the same after the restart.
            readDb.withCreateContainerCmdModifier(command -> command.withHostConfig(
                    HostConfig.newHostConfig().withPortBindings(PortBinding.parse("127.0.0.1:" + port + ":5432"))));
            readDb.start();
            Settings settings = TestInfrastructure.newSettings(
                    TestInfrastructure.newDatabase(TestInfrastructure.WRITE_DB),
                    TestInfrastructure.newDatabase(readDb),
                    TestInfrastructure.KAFKA.getBootstrapServers(), Duration.ZERO, 100);
            try (var app = new Application(settings, Clock.systemUTC());
                 var deadLetters = new DeadLetterPublisher(settings)) {
                var attempts = new AtomicInteger();
                EventHandler counting = event -> {
                    attempts.incrementAndGet();
                    app.projection.handle(event);
                };
                try (var consumer = ProductEventConsumer.start(settings, counting, deadLetters)) {
                    app.commands.handle(new CreateProduct(id, "Lamp", 1000, 5));
                    app.relay.runOnce();
                    Await.until("the consumer has caught up", app.topics::consumerHasCaughtUp);
                    Map<?, Long> committed = app.topics.committedOffsets();

                    readDb.getDockerClient().stopContainerCmd(readDb.getContainerId()).exec();
                    attempts.set(0);
                    app.commands.handle(new UpdateProduct(id, "Lamp", 900, 5));
                    for (int i = 0; i < 20; i++) {
                        app.commands.handle(new CreateProduct(UUID.randomUUID(), "Chair " + i, 1, 1));
                    }
                    app.relay.runOnce();
                    Await.until("there were more attempts than an ordinary failure gets",
                            () -> attempts.get() > settings.maxAttempts() + 1);
                    long before = committed.values().stream().mapToLong(Long::longValue).sum();
                    assertEquals(before, app.topics.committedOffsets().values().stream()
                            .mapToLong(Long::longValue).sum());

                    readDb.getDockerClient().startContainerCmd(readDb.getContainerId()).exec();
                    Await.until("the consumer has caught up", app.topics::consumerHasCaughtUp);
                }
                assertEquals(21, app.queries.all().size());
                assertEquals(900, app.queries.byId(id).orElseThrow().priceCents());
                assertEquals(0, app.topics.deadLetterCount());
            }
        }
    }

    @Test
    void malformedEventIsDeadLetteredAndLaterEventsAreApplied() throws Exception {
        try (var app = new Application(TestInfrastructure.newSettings(), Clock.systemUTC())) {
            sendRaw(app.settings, "some key", "not an event");
            app.commands.handle(new CreateProduct(id, "Lamp", 1000, 5));
            app.relay.runOnce();
            var original = TopicReader.readAll(app.settings, app.settings.topic()).stream()
                    .filter(record -> TopicReader.text(record.value()).equals("not an event"))
                    .findFirst().orElseThrow();

            app.startConsumer();
            Await.until("the consumer has caught up", app.topics::consumerHasCaughtUp);

            assertTrue(app.queries.byId(id).isPresent());
            var deadLetters = TopicReader.readAll(app.settings, app.settings.deadLetterTopic());
            assertEquals(1, deadLetters.size());
            var deadLetter = deadLetters.getFirst();
            assertEquals("some key", TopicReader.text(deadLetter.key()));
            assertEquals("not an event", TopicReader.text(deadLetter.value()));
            assertEquals(app.settings.topic(), TopicReader.header(deadLetter, DeadLetterPublisher.TOPIC));
            assertEquals(String.valueOf(original.partition()),
                    TopicReader.header(deadLetter, DeadLetterPublisher.PARTITION));
            assertEquals(String.valueOf(original.offset()),
                    TopicReader.header(deadLetter, DeadLetterPublisher.OFFSET));
            assertTrue(TopicReader.header(deadLetter, DeadLetterPublisher.ERROR).contains("Not a product event"));
        }
    }

    @Test
    void eventThatKeepsFailingIsDeadLetteredAfterItsLastAttempt() throws Exception {
        try (var app = new Application(TestInfrastructure.newSettings(), Clock.systemUTC());
             var deadLetters = new DeadLetterPublisher(app.settings)) {
            app.commands.handle(new CreateProduct(id, "Lamp", 1000, 5));
            app.commands.handle(new UpdateProduct(id, "Lamp", 900, 5));
            app.commands.handle(new CreateProduct(other, "Chair", 1000, 5));
            app.relay.runOnce();

            var attempts = new AtomicInteger();
            EventHandler failsForVersion1 = event -> {
                if (event.productId().equals(id) && event.version() == 1) {
                    attempts.incrementAndGet();
                    throw new IllegalStateException("Injected projection failure");
                }
                app.projection.handle(event);
            };
            try (var consumer = ProductEventConsumer.start(app.settings, failsForVersion1, deadLetters)) {
                Await.until("the consumer has caught up", app.topics::consumerHasCaughtUp);
            }

            assertEquals(app.settings.maxAttempts(), attempts.get());
            assertEquals(900, app.queries.byId(id).orElseThrow().priceCents()); // same partition, later offset
            assertTrue(app.queries.byId(other).isPresent());
            var records = TopicReader.readAll(app.settings, app.settings.deadLetterTopic());
            assertEquals(1, records.size());
            assertEquals(id.toString(), TopicReader.text(records.getFirst().key()));
            assertTrue(TopicReader.header(records.getFirst(), DeadLetterPublisher.ERROR)
                    .contains("Injected projection failure"));
        }
    }

    @Test
    void offsetIsNotCommittedUntilTheDeadLetterIsAcknowledged() throws Exception {
        try (var app = new Application(TestInfrastructure.newSettings(), Clock.systemUTC())) {
            // Same topic and group, but a dead-letter topic that does not exist yet.
            Settings s = app.settings;
            Settings broken = new Settings(s.writeDatabase(), s.readDatabase(), s.bootstrapServers(), s.topic(),
                    s.topic() + ".missing", s.consumerGroup(), s.maxAttempts(), s.retryPause(),
                    s.gracePeriod(), s.reconcileBatchSize());
            app.commands.handle(new CreateProduct(id, "Lamp", 1000, 5));
            app.relay.runOnce();

            var attempts = new AtomicInteger();
            EventHandler failing = event -> {
                attempts.incrementAndGet();
                throw new IllegalStateException("Injected projection failure");
            };
            try (var deadLetters = new DeadLetterPublisher(broken);
                 var consumer = ProductEventConsumer.start(broken, failing, deadLetters);
                 var topics = new Topics(broken)) {
                Await.until("the event is processed again", () -> attempts.get() > broken.maxAttempts());
                assertEquals(0, topics.committedOffsets().values().stream().mapToLong(Long::longValue).sum());

                topics.createMissing();
                Await.until("the consumer has caught up", topics::consumerHasCaughtUp);
                assertEquals(1, topics.deadLetterCount());
            }
        }
    }

    private static void sendRaw(Settings settings, String key, String value) throws Exception {
        try (var producer = new KafkaProducer<>(Map.of("bootstrap.servers", (Object) settings.bootstrapServers()),
                new ByteArraySerializer(), new ByteArraySerializer())) {
            producer.send(new ProducerRecord<>(settings.topic(), key.getBytes(StandardCharsets.UTF_8),
                    value.getBytes(StandardCharsets.UTF_8))).get();
        }
    }

    /** Stays below the range used for outgoing connections, which could take the port before Docker does. */
    private static int freePort() {
        while (true) {
            int port = ThreadLocalRandom.current().nextInt(20_000, 30_000);
            try (var socket = new ServerSocket(port)) {
                return port;
            } catch (IOException e) {
                // In use; try another.
            }
        }
    }
}
