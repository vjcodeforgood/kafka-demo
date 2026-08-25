package com.example.kafka.config;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

/**
 * KafkaConfig wires up the enterprise resiliency infrastructure:
 *
 * <ol>
 *   <li>A {@link ConcurrentKafkaListenerContainerFactory} configured with
 *       manual immediate record-level acknowledgment.</li>
 *   <li>A {@link DefaultErrorHandler} combined with a
 *       {@link DeadLetterPublishingRecoverer} that publishes unprocessable
 *       records (after 3 retries, 2 s apart) to a {@code .DLT} topic.</li>
 *   <li>A bi-directional topic naming convention: records from
 *       {@code multi-type-topic} are routed to {@code multi-type-topic.DLT}.</li>
 * </ol>
 */
@Configuration
public class KafkaConfig {

    /** Source topic that the consumer reads from. */
    private static final String SOURCE_TOPIC = "multi-type-topic";

    /** Dead-letter target topic (Spring convention: source + ".DLT"). */
    private static final String DLT_TOPIC = "multi-type-topic.DLT";

    @Value("${spring.kafka.consumer.group-id:multi-type-group}")
    private String groupId;

    /**
     * Builds the main listener container factory with:
     *  - record-level manual ack (AckMode.RECORD)
     *  - retry/backoff: 3 attempts, 2 s between each
     *  - on exhaustion, the failed record is published to "multi-type-topic.DLT"
     *
     * @param consumerFactory auto-wired ConsumerFactory from Spring Boot autoconfig
     * @param kafkaTemplate   used by the DLT recoverer to publish failed records
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object> kafkaListenerContainerFactory(
            ConsumerFactory<String, Object> consumerFactory,
            KafkaTemplate<Object, Object> kafkaTemplate) {

        ConcurrentKafkaListenerContainerFactory<String, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();

        factory.setConsumerFactory(consumerFactory);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
        // Don't fail startup if a topic hasn't been created yet — the embedded
        // broker provisions topics, but this keeps it robust.
        factory.setMissingTopicsFatal(false);

        // DLT recoverer: takes the original source topic and publishes to <topic>.DLT
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                kafkaTemplate,
                (record, ex) -> new org.apache.kafka.common.TopicPartition(
                        record.topic() + ".DLT", record.partition()));

        // DefaultErrorHandler: 3 retries (initial + 2 retries = 3 attempts),
        // 2 second fixed backoff between attempts. After exhaustion, recoverer
        // forwards the record to the DLT.
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(
                recoverer,
                new FixedBackOff(2_000L, 2L)); // 2 s, 2 retries → 3 total attempts

        // Surface deserialization exceptions as non-fatal — let the recoverer
        // route them to the DLT instead of stopping the consumer.
        errorHandler.addNotRetryableExceptions(
                org.springframework.kafka.support.serializer.DeserializationException.class);

        factory.setCommonErrorHandler(errorHandler);

        return factory;
    }

    /**
     * Convenience accessor for the DLT topic — useful in tests / debug logs.
     */
    public static String dltTopic() {
        return DLT_TOPIC;
    }

    public static String sourceTopic() {
        return SOURCE_TOPIC;
    }
}
