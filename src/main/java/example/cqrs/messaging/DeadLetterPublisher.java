package example.cqrs.messaging;

import example.cqrs.Settings;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.InterruptException;

/** Sets aside records that cannot be processed, with a note of where they came from and what went wrong. */
public final class DeadLetterPublisher implements AutoCloseable {

    public static final String TOPIC = "original-topic";
    public static final String PARTITION = "original-partition";
    public static final String OFFSET = "original-offset";
    public static final String ERROR = "error";

    private static final int MAX_ERROR_LENGTH = 1_000;

    private final Producer<byte[], byte[]> producer;
    private final String deadLetterTopic;

    public DeadLetterPublisher(Settings settings) {
        this.producer = Producers.create(settings.bootstrapServers(), Topics.DEAD_LETTER_MAX_BYTES);
        this.deadLetterTopic = settings.deadLetterTopic();
    }

    /** Returns once Kafka has acknowledged the record; throws if it does not. */
    void publish(ConsumerRecord<byte[], byte[]> original, Exception error) {
        var record = new ProducerRecord<>(deadLetterTopic, null, original.key(), original.value(), original.headers());
        addHeader(record, TOPIC, original.topic());
        addHeader(record, PARTITION, String.valueOf(original.partition()));
        addHeader(record, OFFSET, String.valueOf(original.offset()));
        String description = error.toString();
        addHeader(record, ERROR, description.substring(0, Math.min(description.length(), MAX_ERROR_LENGTH)));
        try {
            producer.send(record).get();
        } catch (ExecutionException e) {
            throw new KafkaException("Dead-letter record was not acknowledged: " + e.getCause().getMessage(), e.getCause());
        } catch (InterruptedException e) {
            throw new InterruptException(e);
        }
    }

    private static void addHeader(ProducerRecord<?, ?> record, String name, String value) {
        record.headers().add(name, value.getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public void close() {
        producer.close(Duration.ofSeconds(5));
    }
}
