package example.cqrs.messaging;

import example.cqrs.Settings;
import example.cqrs.command.WriteStore;
import example.cqrs.messaging.OutboxEntry.Status;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Publishes events from the outbox to Kafka, at least once each. */
public final class OutboxRelay implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(OutboxRelay.class);
    private static final int BATCH_SIZE = 100;
    private static final int MAX_REQUEST_BYTES = 1024 * 1024; // the broker's default limit

    private final WriteStore store;
    private final Producer<byte[], byte[]> producer;
    private final String topic;

    public OutboxRelay(WriteStore store, Settings settings) {
        this.store = store;
        this.producer = Producers.create(settings.bootstrapServers(), MAX_REQUEST_BYTES);
        this.topic = settings.topic();
    }

    private record Sent(OutboxEntry entry, Future<?> acknowledgement) {
    }

    /** Publishes up to one batch. Anything Kafka does not acknowledge stays pending for the next run. */
    public void runOnce() {
        List<Sent> batch = new ArrayList<>();
        for (OutboxEntry entry : store.pendingEvents(BATCH_SIZE)) {
            Sent sent = new Sent(entry, send(entry.event()));
            batch.add(sent);
            if (sent.acknowledgement().isDone() && failure(sent) != null && !isPermanent(failure(sent))) {
                break; // Kafka is unavailable; every further send would block until it timed out too
            }
        }

        Throwable outage = null;
        for (Sent sent : batch) {
            Throwable failure = failure(sent);
            if (failure == null) {
                // A crash just before this line causes a duplicate, which the projection ignores.
                store.markEvent(sent.entry().seq(), Status.PUBLISHED);
            } else if (isPermanent(failure)) {
                LOG.error("Event {} can never be published: {}", sent.entry().seq(), failure.getMessage());
                store.markEvent(sent.entry().seq(), Status.FAILED);
            } else {
                outage = failure;
            }
        }
        if (outage != null) {
            LOG.warn("Kafka did not accept all events; they stay pending: {}", outage.toString());
        }
    }

    private Future<?> send(ProductEvent event) {
        try {
            // Keying by product keeps one product's events in one partition, and so normally in order.
            byte[] key = event.productId().toString().getBytes(StandardCharsets.UTF_8);
            return producer.send(new ProducerRecord<>(topic, key, EventJson.write(event)));
        } catch (KafkaException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    /** Waits for the outcome. Returns null if Kafka acknowledged the event. */
    private static Throwable failure(Sent sent) {
        try {
            sent.acknowledgement().get();
            return null;
        } catch (ExecutionException e) {
            return e.getCause();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return e;
        }
    }

    /** True if the event itself is the problem. Everything else is treated as an outage. */
    private static boolean isPermanent(Throwable failure) {
        return failure instanceof RecordTooLargeException || failure instanceof SerializationException;
    }

    @Override
    public void close() {
        producer.close(Duration.ofSeconds(5));
    }
}
