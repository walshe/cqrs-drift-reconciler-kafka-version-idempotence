package example.cqrs.messaging;

import example.cqrs.InfrastructureException;
import example.cqrs.Settings;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicExistsException;

/** Creates the topics, and inspects or moves the consumer group's position in them. */
public final class Topics implements AutoCloseable {

    /** Twice the normal limit, so that any event still fits once the error headers are added. */
    static final int DEAD_LETTER_MAX_BYTES = 2 * 1024 * 1024;

    private static final int PARTITIONS = 3;
    private static final short REPLICAS = 1; // there is only one broker

    private final Settings settings;
    private final Admin admin;

    public Topics(Settings settings) {
        this.settings = settings;
        this.admin = Admin.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, settings.bootstrapServers(),
                AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 3_000,
                AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 5_000));
    }

    public void createMissing() {
        var changes = new NewTopic(settings.topic(), PARTITIONS, REPLICAS);
        var deadLetters = new NewTopic(settings.deadLetterTopic(), 1, REPLICAS).configs(Map.of(
                TopicConfig.MAX_MESSAGE_BYTES_CONFIG, String.valueOf(DEAD_LETTER_MAX_BYTES)));
        for (KafkaFuture<Void> creation : admin.createTopics(List.of(changes, deadLetters)).values().values()) {
            try {
                get(creation);
            } catch (TopicExistsException e) {
                // Created by an earlier run.
            } catch (TimeoutException e) {
                throw new InfrastructureException("Cannot connect to Kafka at " + settings.bootstrapServers(), e);
            }
        }
    }

    /** True once the consumer group has committed every record in the topic. */
    public boolean consumerHasCaughtUp() {
        Map<TopicPartition, Long> start = offsets(settings.topic(), OffsetSpec.earliest());
        Map<TopicPartition, Long> end = offsets(settings.topic(), OffsetSpec.latest());
        Map<TopicPartition, Long> committed = committedOffsets();
        // Records before the start have expired, so nobody can be waiting for them.
        return end.entrySet().stream().allMatch(e ->
                Math.max(committed.getOrDefault(e.getKey(), 0L), start.get(e.getKey())) >= e.getValue());
    }

    public Map<TopicPartition, Long> committedOffsets() {
        Map<TopicPartition, OffsetAndMetadata> committed = get(
                admin.listConsumerGroupOffsets(settings.consumerGroup()).partitionsToOffsetAndMetadata());
        return committed.entrySet().stream()
                .filter(e -> e.getValue() != null)
                .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().offset()));
    }

    /** Moves the group past everything it has not read. Kafka refuses this while a consumer is running. */
    public void skipToEnd() {
        Map<TopicPartition, OffsetAndMetadata> end = offsets(settings.topic(), OffsetSpec.latest()).entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> new OffsetAndMetadata(e.getValue())));
        get(admin.alterConsumerGroupOffsets(settings.consumerGroup(), end).all());
    }

    /** The number of records ever sent to the dead-letter topic. */
    public long deadLetterCount() {
        return offsets(settings.deadLetterTopic(), OffsetSpec.latest()).values().stream()
                .mapToLong(Long::longValue).sum();
    }

    private Map<TopicPartition, Long> offsets(String topic, OffsetSpec spec) {
        var partitions = get(admin.describeTopics(List.of(topic)).allTopicNames()).get(topic).partitions().stream()
                .map(partition -> new TopicPartition(topic, partition.partition()))
                .collect(Collectors.toMap(Function.identity(), partition -> spec));
        return get(admin.listOffsets(partitions).all()).entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().offset()));
    }

    private static <T> T get(KafkaFuture<T> future) {
        try {
            return future.get();
        } catch (ExecutionException e) {
            throw e.getCause() instanceof KafkaException cause ? cause : new KafkaException(e.getCause());
        } catch (InterruptedException e) {
            throw new InterruptException(e); // also restores the interrupt flag
        }
    }

    @Override
    public void close() {
        admin.close();
    }
}
