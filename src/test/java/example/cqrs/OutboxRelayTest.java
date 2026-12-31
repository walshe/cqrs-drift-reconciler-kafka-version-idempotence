package example.cqrs;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import example.cqrs.command.ProductCommand.CreateProduct;
import example.cqrs.command.ProductCommand.UpdateProduct;
import example.cqrs.command.WriteStore;
import example.cqrs.messaging.OutboxEntry.Status;
import example.cqrs.messaging.OutboxRelay;
import java.time.Clock;
import java.time.Duration;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

class OutboxRelayTest {

    private final UUID id = UUID.randomUUID();
    private final UUID other = UUID.randomUUID();

    @Test
    void acknowledgedEventsAreKeyedByProductAndMarkedPublished() {
        try (var app = new Application(TestInfrastructure.newSettings(), Clock.systemUTC())) {
            app.commands.handle(new CreateProduct(id, "Lamp", 1000, 5));

            app.relay.runOnce();

            ConsumerRecord<byte[], byte[]> record = published(app).getFirst();
            assertEquals(id.toString(), TopicReader.text(record.key()));
            assertTrue(TopicReader.text(record.value()).contains("\"name\":\"Lamp\""));
            assertEquals(Map.of(Status.PUBLISHED, 1L), outbox(app));

            app.relay.runOnce();
            assertEquals(1, published(app).size());
        }
    }

    @Test
    void eventsOfOneProductShareAPartitionInOrder() {
        try (var app = new Application(TestInfrastructure.newSettings(), Clock.systemUTC())) {
            List<UUID> ids = List.of(id, other, UUID.randomUUID(), UUID.randomUUID());
            for (UUID product : ids) {
                app.commands.handle(new CreateProduct(product, "v1", 1, 1));
            }
            for (int version = 2; version <= 5; version++) {
                for (UUID product : ids) {
                    app.commands.handle(new UpdateProduct(product, "v" + version, 1, 1));
                }
                if (version == 3) {
                    app.relay.runOnce(); // spread the events over two runs
                }
            }
            app.relay.runOnce();

            var byKey = published(app).stream().collect(Collectors.groupingBy(r -> TopicReader.text(r.key())));
            assertEquals(4, byKey.size());
            byKey.values().forEach(records -> {
                assertEquals(5, records.size());
                assertEquals(1, records.stream().map(ConsumerRecord::partition).distinct().count());
                for (int i = 0; i < 5; i++) {
                    assertTrue(TopicReader.text(records.get(i).value()).contains("\"name\":\"v" + (i + 1) + "\""));
                }
            });
        }
    }

    @Test
    void crashBeforeMarkingCausesOnlyAHarmlessDuplicate() throws Exception {
        Settings settings = TestInfrastructure.newSettings();
        try (var app = new Application(settings, Clock.systemUTC())) {
            app.commands.handle(new CreateProduct(id, "Lamp", 1000, 5));
            var crashing = new WriteStore(app.writeDatabase) {
                @Override
                public void markEvent(long seq, Status status) {
                    throw new IllegalStateException("Simulated crash");
                }
            };
            try (var relay = new OutboxRelay(crashing, settings)) {
                assertThrows(IllegalStateException.class, relay::runOnce);
            }
            assertEquals(Map.of(Status.PENDING, 1L), outbox(app));

            app.relay.runOnce();
            assertEquals(2, published(app).size());
            assertEquals(Map.of(Status.PUBLISHED, 1L), outbox(app));

            app.startConsumer();
            Await.until("both copies are consumed", app.topics::consumerHasCaughtUp);
            assertEquals(1, app.readStore.findAll().size());
            assertEquals(1, app.queries.byId(id).orElseThrow().version());
        }
    }

    @Test
    void eventTooLargeForTheClientFailsWithoutBlockingOthers() {
        try (var app = new Application(TestInfrastructure.newSettings(), Clock.systemUTC())) {
            app.commands.handle(new CreateProduct(id, "x".repeat(2_000_000), 1, 1));
            app.commands.handle(new CreateProduct(other, "Chair", 1, 1));

            app.relay.runOnce();

            assertOnlyTheOtherEventWasPublished(app);
        }
    }

    @Test
    void eventRejectedByTheBrokerFailsWithoutBlockingOthers() throws Exception {
        Settings settings = TestInfrastructure.newSettings();
        try (var admin = Admin.create(Map.of("bootstrap.servers", settings.bootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(settings.topic(), 1, (short) 1)
                    .configs(Map.of("max.message.bytes", "2000")))).all().get();
        }
        try (var app = new Application(settings, Clock.systemUTC())) {
            app.commands.handle(new CreateProduct(id, "x".repeat(5_000), 1, 1));
            app.commands.handle(new CreateProduct(other, "Chair", 1, 1));

            // The rejected event may take its neighbours' batch down with it; they are simply sent again.
            Await.until("no events are pending", () -> {
                app.relay.runOnce();
                return app.writeStore.pendingEvents(1).isEmpty();
            });

            assertOnlyTheOtherEventWasPublished(app);
        }
    }

    private void assertOnlyTheOtherEventWasPublished(Application app) {
        assertEquals(Map.of(Status.FAILED, 1L, Status.PUBLISHED, 1L), outbox(app));
        assertEquals(List.of(other.toString()),
                published(app).stream().map(record -> TopicReader.text(record.key())).toList());
    }

    @Test
    void eventsStayPendingDuringAKafkaOutageAndArePublishedAfterwards() throws Exception {
        try (var kafka = TestInfrastructure.newKafka()) {
            kafka.start();
            Settings settings = TestInfrastructure.newSettings(
                    TestInfrastructure.newDatabase(TestInfrastructure.WRITE_DB),
                    TestInfrastructure.newDatabase(TestInfrastructure.READ_DB),
                    kafka.getBootstrapServers(), Duration.ZERO, 100);
            try (var app = new Application(settings, Clock.systemUTC())) {
                app.startConsumer();
                app.commands.handle(new CreateProduct(UUID.randomUUID(), "Before", 1, 1));
                app.relay.runOnce();
                assertEquals(Map.of(Status.PUBLISHED, 1L), outbox(app));

                // Paused rather than stopped, because a restarted container would get a different port.
                kafka.getDockerClient().pauseContainerCmd(kafka.getContainerId()).exec();
                try {
                    app.commands.handle(new CreateProduct(id, "Lamp", 1000, 5));
                    for (int run = 0; run < 4; run++) { // more often than the sibling project's three attempts
                        app.relay.runOnce();
                        assertEquals(Map.of(Status.PUBLISHED, 1L, Status.PENDING, 1L), outbox(app));
                    }
                    app.commands.handle(new CreateProduct(other, "Chair", 1000, 5));
                } finally {
                    kafka.getDockerClient().unpauseContainerCmd(kafka.getContainerId()).exec();
                }

                Await.until("the events are published", () -> {
                    app.relay.runOnce();
                    return outbox(app).equals(Map.of(Status.PUBLISHED, 3L));
                });
                Await.until("the events are projected", () -> app.queries.all().size() == 3);
            }
        }
    }

    private static List<ConsumerRecord<byte[], byte[]>> published(Application app) {
        return TopicReader.readAll(app.settings, app.settings.topic());
    }

    private static Map<Status, Long> outbox(Application app) {
        return app.writeDatabase.inTransaction(connection -> {
            try (var select = connection.prepareStatement("SELECT status, count(*) FROM outbox GROUP BY status");
                 var rows = select.executeQuery()) {
                var counts = new EnumMap<Status, Long>(Status.class);
                while (rows.next()) {
                    counts.put(Status.valueOf(rows.getString(1)), rows.getLong(2));
                }
                return counts;
            }
        });
    }
}
