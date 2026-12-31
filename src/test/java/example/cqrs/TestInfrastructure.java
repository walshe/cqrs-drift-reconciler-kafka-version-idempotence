package example.cqrs;

import example.cqrs.Settings.DatabaseSettings;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.UUID;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * One set of containers for the whole test run, removed by Testcontainers when the JVM exits. Tests
 * stay independent because each gets its own databases, topics and consumer group.
 */
public final class TestInfrastructure {

    public static final PostgreSQLContainer WRITE_DB = newPostgres();
    public static final PostgreSQLContainer READ_DB = newPostgres();
    public static final KafkaContainer KAFKA = newKafka();

    static {
        Startables.deepStart(WRITE_DB, READ_DB, KAFKA).join();
    }

    private TestInfrastructure() {
    }

    public static PostgreSQLContainer newPostgres() {
        return new PostgreSQLContainer("postgres:18.7");
    }

    public static KafkaContainer newKafka() {
        return new KafkaContainer("apache/kafka:4.4.0")
                .withEnv("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
                .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false");
    }

    public static Settings newSettings() {
        return newSettings(Duration.ZERO, 100);
    }

    public static Settings newSettings(Duration gracePeriod, int reconcileBatchSize) {
        return newSettings(newDatabase(WRITE_DB), newDatabase(READ_DB), KAFKA.getBootstrapServers(),
                gracePeriod, reconcileBatchSize);
    }

    public static Settings newSettings(DatabaseSettings write, DatabaseSettings read, String bootstrapServers,
                                       Duration gracePeriod, int reconcileBatchSize) {
        String suffix = UUID.randomUUID().toString();
        return new Settings(write, read, bootstrapServers, "changes-" + suffix, "changes-" + suffix + ".dlt",
                "group-" + suffix, 3, Duration.ofMillis(50), gracePeriod, reconcileBatchSize);
    }

    public static DatabaseSettings newDatabase(PostgreSQLContainer container) {
        String name = "test_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = DriverManager.getConnection(
                container.getJdbcUrl(), container.getUsername(), container.getPassword());
             var statement = connection.createStatement()) {
            statement.execute("CREATE DATABASE " + name);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
        return new DatabaseSettings("jdbc:postgresql://" + container.getHost() + ":"
                + container.getMappedPort(5432) + "/" + name, container.getUsername(), container.getPassword());
    }
}
