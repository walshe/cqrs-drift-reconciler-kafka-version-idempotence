package example.cqrs.messaging;

import example.cqrs.Database.DatabaseException;
import example.cqrs.Settings;
import example.cqrs.messaging.EventJson.MalformedEventException;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Applies events from Kafka to the read store on its own thread. An offset is committed only after its
 * event has been applied or dead-lettered, so a crash causes repeats but never a loss.
 */
public final class ProductEventConsumer implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(ProductEventConsumer.class);
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(200);

    private final Consumer<byte[], byte[]> consumer;
    private final EventHandler handler;
    private final DeadLetterPublisher deadLetters;
    private final Settings settings;
    private final CountDownLatch stopping = new CountDownLatch(1);
    private final Thread thread = new Thread(this::run, "product-event-consumer");

    private ProductEventConsumer(Settings settings, EventHandler handler, DeadLetterPublisher deadLetters) {
        this.settings = settings;
        this.handler = handler;
        this.deadLetters = deadLetters;
        // Values stay bytes here: a failure inside a Kafka deserializer would block poll() on that record.
        this.consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, settings.bootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, settings.consumerGroup(),
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false,
                // Small batches keep the time between polls well below max.poll.interval.ms.
                ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100,
                ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 10_000,
                ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000,
                ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 5_000),
                new ByteArrayDeserializer(), new ByteArrayDeserializer());
        thread.setDaemon(true);
    }

    public static ProductEventConsumer start(Settings settings, EventHandler handler,
                                             DeadLetterPublisher deadLetters) {
        var consumer = new ProductEventConsumer(settings, handler, deadLetters);
        consumer.thread.start();
        return consumer;
    }

    private void run() {
        try (consumer) { // closing leaves the group at once, and commits nothing
            consumer.subscribe(List.of(settings.topic()));
            while (!isStopping()) {
                try {
                    process(consumer.poll(POLL_TIMEOUT));
                } catch (KafkaException e) {
                    // Safe to continue: process() has already moved the position back to any unhandled event.
                    LOG.warn("Kafka error, will retry: {}", e.toString());
                    pause();
                }
            }
        }
    }

    private void process(ConsumerRecords<byte[], byte[]> records) {
        if (records.isEmpty()) {
            return;
        }
        // The next offset to handle in each partition.
        Map<TopicPartition, Long> next = new HashMap<>();
        for (TopicPartition partition : records.partitions()) {
            next.put(partition, records.records(partition).getFirst().offset());
        }

        boolean finished = handleInOrder(records, next);
        if (!finished) {
            // poll() has moved past the whole batch, so go back to what was not handled.
            next.forEach(consumer::seek);
        }
        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        next.forEach((partition, offset) -> offsets.put(partition, new OffsetAndMetadata(offset)));
        consumer.commitSync(offsets);
        if (!finished) {
            pause();
        }
    }

    /** Returns false if it had to stop early; {@code next} says how far it got. */
    private boolean handleInOrder(ConsumerRecords<byte[], byte[]> records, Map<TopicPartition, Long> next) {
        for (TopicPartition partition : records.partitions()) {
            for (ConsumerRecord<byte[], byte[]> record : records.records(partition)) {
                if (isStopping() || !handle(record)) {
                    return false;
                }
                next.put(partition, record.offset() + 1);
            }
        }
        return true;
    }

    /** Returns true once the event is applied or dead-lettered, false if it must be delivered again. */
    private boolean handle(ConsumerRecord<byte[], byte[]> record) {
        ProductEvent event;
        try {
            event = EventJson.read(record.value());
        } catch (MalformedEventException e) {
            return deadLetter(record, e);
        }
        for (int attempt = 1; ; attempt++) {
            try {
                handler.handle(event);
                return true;
            } catch (RuntimeException e) {
                if (e instanceof DatabaseException database && database.isUnavailable()) {
                    // Not the event's fault. Dead-lettering here would empty the topic during an outage.
                    LOG.warn("Read store unavailable, will retry: {}", e.getMessage());
                    return false;
                }
                if (attempt >= settings.maxAttempts()) {
                    return deadLetter(record, e);
                }
            }
            if (pause()) {
                return false;
            }
        }
    }

    private boolean deadLetter(ConsumerRecord<byte[], byte[]> record, RuntimeException error) {
        String position = record.topic() + "-" + record.partition() + "@" + record.offset();
        try {
            deadLetters.publish(record, error);
            LOG.warn("Dead-lettered {}: {}", position, error.toString());
            return true;
        } catch (KafkaException e) {
            LOG.warn("Could not dead-letter {}, will retry: {}", position, e.toString());
            return false;
        }
    }

    private boolean isStopping() {
        return stopping.getCount() == 0;
    }

    /** Waits before a retry. Returns true, without further delay, if the consumer is being stopped. */
    private boolean pause() {
        try {
            return stopping.await(settings.retryPause().toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            throw new IllegalStateException("The consumer thread is never interrupted", e);
        }
    }

    /** Finishes the current event, commits, and leaves the consumer group. */
    @Override
    public void close() {
        stopping.countDown();
        try {
            if (!thread.join(Duration.ofSeconds(30))) {
                LOG.warn("The consumer did not stop in time");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
