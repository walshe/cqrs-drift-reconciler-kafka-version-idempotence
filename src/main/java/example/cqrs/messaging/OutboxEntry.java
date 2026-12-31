package example.cqrs.messaging;

/** An event waiting in the outbox. */
public record OutboxEntry(long seq, ProductEvent event) {

    public enum Status {
        PENDING,
        /** Acknowledged by Kafka. */
        PUBLISHED,
        /** Can never be published, for example because it is too large. */
        FAILED
    }
}
