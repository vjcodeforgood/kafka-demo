package com.example.kafka.consumer;

import com.example.kafka.avro.AvroSerializer;
import com.example.kafka.model.OrderEvent;
import com.example.kafka.model.PaymentEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

/**
 * Polymorphic, type-safe Avro consumer suite.
 *
 * <h3>How type-safety works via the Kafka headers</h3>
 * <p>The producer writes a short alias token into a Kafka header named
 * {@value AvroSerializer#TYPE_HEADER}. Its value is either
 * {@code "order"} or {@code "payment"} — registered in
 * {@link com.example.kafka.avro.AvroTypeRegistry}. The
 * {@link com.example.kafka.avro.AvroDeserializer} reads that header,
 * resolves the alias to a concrete {@link org.apache.avro.specific.SpecificRecord}
 * class, and decodes the binary body using the embedded writer schema.</p>
 *
 * <p>On the consumer side, Spring inspects each deserialized record's
 * concrete Java type and dispatches it to the matching
 * {@link KafkaHandler} method signature below.</p>
 */
@Component
@KafkaListener(
        topics = "multi-type-topic",
        groupId = "multi-type-group",
        containerFactory = "kafkaListenerContainerFactory"
)
public class MultiTypeEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(MultiTypeEventConsumer.class);

    @KafkaHandler
    public void handleOrder(@Payload OrderEvent order,
                            @Header(value = KafkaHeaders.RECEIVED_KEY, required = false) String key,
                            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                            @Header(KafkaHeaders.OFFSET) long offset,
                            @Header(value = AvroSerializer.TYPE_HEADER, required = false) String typeAlias) {
        log.info("[ORDER]   alias={} | partition={} offset={} key={} payload={}",
                typeAlias, partition, offset, key, order);
    }

    @KafkaHandler
    public void handlePayment(@Payload PaymentEvent payment,
                              @Header(value = KafkaHeaders.RECEIVED_KEY, required = false) String key,
                              @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                              @Header(KafkaHeaders.OFFSET) long offset,
                              @Header(value = AvroSerializer.TYPE_HEADER, required = false) String typeAlias) {
        log.info("[PAYMENT] alias={} | partition={} offset={} key={} payload={}",
                typeAlias, partition, offset, key, payment);
    }

    /**
     * Catch-all for any payload that does not match the explicit
     * {@link OrderEvent} / {@link PaymentEvent} handlers. This keeps
     * the consumer container alive even when the producer adds a new
     * type that has not been wired in here yet.
     */
    @KafkaHandler(isDefault = true)
    public void handleUnknown(@Payload Object payload,
                              @Header(value = KafkaHeaders.RECEIVED_KEY, required = false) String key,
                              @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                              @Header(KafkaHeaders.OFFSET) long offset,
                              @Header(value = AvroSerializer.TYPE_HEADER, required = false) String typeAlias) {
        log.warn("[UNKNOWN] alias={} | partition={} offset={} key={} payloadType={} payload={}",
                typeAlias, partition, offset, key,
                payload == null ? "null" : payload.getClass().getName(),
                payload);
    }
}
