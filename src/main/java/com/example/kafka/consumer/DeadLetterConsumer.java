package com.example.kafka.consumer;

import com.example.kafka.avro.AvroSerializer;
import org.apache.avro.specific.SpecificRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

/**
 * Separate listener that subscribes to the {@code .DLT} topic and flags
 * every poison-pill record that exhausted the retry pipeline in
 * {@link com.example.kafka.config.KafkaConfig}.
 *
 * <p>The {@code KafkaHeaders.DLT_*} family of headers are populated by
 * {@link org.springframework.kafka.listener.DeadLetterPublishingRecoverer}
 * when it republishes the failed record. Surfacing them here gives
 * operators a single place to observe the underlying cause.</p>
 */
@Component
public class DeadLetterConsumer {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterConsumer.class);

    @KafkaListener(
            topics = "multi-type-topic.DLT",
            groupId = "multi-type-dlt-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void handleDeadLetter(@Payload(required = false) SpecificRecord payload,
                                 @Header(value = KafkaHeaders.RECEIVED_KEY, required = false) String key,
                                 @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                                 @Header(KafkaHeaders.OFFSET) long offset,
                                 @Header(value = KafkaHeaders.DLT_EXCEPTION_MESSAGE, required = false)
                                 String dltExceptionMessage,
                                 @Header(value = KafkaHeaders.DLT_EXCEPTION_FQCN, required = false)
                                 String dltExceptionFqcn,
                                 @Header(value = KafkaHeaders.DLT_ORIGINAL_TOPIC, required = false)
                                 String originalTopic,
                                 @Header(value = AvroSerializer.TYPE_HEADER, required = false)
                                 String typeAlias) {
        log.error("[DLT] poison pill captured | topic=multi-type-topic.DLT partition={} offset={} " +
                        "key={} originalTopic={} alias={} payload={} | cause={} ({})",
                partition, offset, key, originalTopic, typeAlias, payload,
                dltExceptionMessage, dltExceptionFqcn);
    }
}
