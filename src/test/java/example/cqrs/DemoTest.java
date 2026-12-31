package example.cqrs;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import example.cqrs.Settings.DatabaseSettings;
import example.cqrs.query.ProductView;
import example.cqrs.query.ReadStore;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.time.Clock;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class DemoTest {

    /** Port 1 is reserved and never in use, so connections are refused at once. */
    private static final DatabaseSettings NO_DATABASE =
            new DatabaseSettings("jdbc:postgresql://127.0.0.1:1/none", "nobody", "nothing");
    private static final String NO_KAFKA = "127.0.0.1:1";

    private final Settings settings = TestInfrastructure.newSettings(Duration.ofMillis(300), 100);
    private final ByteArrayOutputStream output = new ByteArrayOutputStream();
    private final PrintStream out = new PrintStream(output, true);

    @Test
    void demoRepairsEveryFailureAndCanBeRepeated() throws Exception {
        for (int run = 1; run <= 2; run++) {
            output.reset();
            assertEquals(0, Main.run(settings, out), output::toString);

            assertPrinted("Keyboard MISSED_UPDATE, read v1, write v2 -> REPAIRED");
            assertPrinted("Mouse MISSED_DELETE, read v1, write v2 -> REPAIRED");
            assertPrinted("Keyboard MISSED_UPDATE, read v2, write v3 -> REPAIRED");
            assertPrinted("Keyboard CORRUPTED, read v3, write v3 -> REPAIRED");
            assertPrinted("OK: the stores match (" + 2 * run + " products compared");
        }
    }

    @Test
    void demoFailsIfTheStoresStillDiffer() throws Exception {
        try (var app = new Application(settings, Clock.systemUTC(), database -> new ReadStore(database) {
            @Override
            public boolean replaceIfAtVersion(ProductView view, long observedVersion) {
                return false; // existing rows can never be repaired
            }
        })) {
            assertEquals(1, new Demo(app, out, Duration.ofSeconds(10)).run());
        }
        assertPrinted("Mouse MISSED_DELETE, read v1, write v2 -> DETECTED");
        assertPrinted("FAILED: the stores still differ.");
    }

    @Test
    void missingDatabaseIsExplained() throws Exception {
        assertEquals(2, Main.run(with(settings.writeDatabase(), NO_DATABASE, settings.bootstrapServers()), out));
        assertPrinted("Cannot connect to " + NO_DATABASE.url());
        assertPrinted("docker compose up -d --wait");
    }

    @Test
    void missingKafkaIsExplained() throws Exception {
        assertEquals(2, Main.run(with(settings.writeDatabase(), settings.readDatabase(), NO_KAFKA), out));
        assertPrinted("Cannot connect to Kafka at " + NO_KAFKA);
        assertPrinted("docker compose up -d --wait");
    }

    private Settings with(DatabaseSettings write, DatabaseSettings read, String bootstrapServers) {
        return TestInfrastructure.newSettings(write, read, bootstrapServers, Duration.ZERO, 100);
    }

    private void assertPrinted(String text) {
        assertTrue(output.toString().contains(text), () -> "Expected \"" + text + "\" in:\n" + output);
    }
}
