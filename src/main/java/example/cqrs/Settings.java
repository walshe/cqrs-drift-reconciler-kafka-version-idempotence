package example.cqrs;

import java.time.Duration;

/** Everything that differs between the demo and the tests. */
public record Settings(
        DatabaseSettings writeDatabase,
        DatabaseSettings readDatabase,
        String bootstrapServers,
        String topic,
        String deadLetterTopic,
        String consumerGroup,
        /** Attempts at applying one event before it is dead-lettered. Read store outages do not count. */
        int maxAttempts,
        /** Pause between those attempts, and between checks during an outage. */
        Duration retryPause,
        /** How long a change may take to arrive before the reconciler calls it missing. */
        Duration gracePeriod,
        /** Rows per store that the reconciler compares at a time. */
        int reconcileBatchSize) {

    public record DatabaseSettings(String url, String user, String password) {
    }

    /** Matches docker-compose.yml. The grace period is short to keep the demo quick. */
    public static Settings local() {
        return new Settings(
                new DatabaseSettings("jdbc:postgresql://127.0.0.1:15432/write", "cqrs", "cqrs"),
                new DatabaseSettings("jdbc:postgresql://127.0.0.1:15433/read", "cqrs", "cqrs"),
                "127.0.0.1:19092",
                "product-changes",
                "product-changes.dlt",
                "product-view",
                3,
                Duration.ofMillis(200),
                Duration.ofMillis(300),
                100);
    }
}
