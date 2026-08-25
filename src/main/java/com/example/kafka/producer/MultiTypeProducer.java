package com.example.kafka.producer;

import com.example.kafka.avro.AvroSerializer;
import com.example.kafka.avro.AvroTypeRegistry;
import com.example.kafka.model.OrderEvent;
import com.example.kafka.model.PaymentEvent;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * MultiTypeProducer publishes alternating OrderEvent and PaymentEvent
 * Avro records to {@code multi-type-topic} every 4 seconds.
 *
 * <h3>How type-safety is achieved with Avro</h3>
 * <ul>
 *   <li>The payload is a generated {@code SpecificRecord} subclass
 *       (e.g. {@link OrderEvent}) carrying an embedded writer schema.</li>
 *   <li>The record body is just the binary-encoded Avro bytes — compact
 *       and schema-driven.</li>
 *   <li>Polymorphic routing is achieved by attaching a small
 *       <strong>Kafka header</strong> ({@value AvroSerializer#TYPE_HEADER})
 *       whose value is the short alias token ({@code "order"} or
 *       {@code "payment"}) defined in {@link AvroTypeRegistry}.</li>
 *   <li>The consumer's {@link com.example.kafka.avro.AvroDeserializer}
 *       reads that header, looks up the target {@code SpecificRecord}
 *       class, and decodes the body.</li>
 * </ul>
 *
 * <p>The Kafka record key is the event ID, which guarantees that all
 * records with the same key land in the same partition — preserving
 * per-entity ordering.</p>
 */
@Component
public class MultiTypeProducer {

    private static final Logger log = LoggerFactory.getLogger(MultiTypeProducer.class);
    private static final String TOPIC = "multi-type-topic";

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final AtomicBoolean sendOrder = new AtomicBoolean(true);
    private final AtomicLong counter = new AtomicLong(0);

    public MultiTypeProducer(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    /**
     * Fires every 4 seconds (initial delay 2 s to give the embedded broker
     * time to come up and the consumer containers to subscribe).
     */
    @Scheduled(initialDelay = 2_000L, fixedRate = 4_000L)
    public void publish() {
        long seq = counter.incrementAndGet();
        if (sendOrder.get()) {
            OrderEvent event = OrderEvent.newBuilder()
                    .setOrderId("ORD-" + seq)
                    .setAmount(99.99 + seq)
                    .build();
            send("ORD-" + seq, event);
        } else {
            PaymentEvent event = PaymentEvent.newBuilder()
                    .setPaymentId("PAY-" + seq)
                    .setStatus("APPROVED")
                    .build();
            send("PAY-" + seq, event);
        }
        sendOrder.set(!sendOrder.get());
    }

    /**
     * Sends a record asynchronously, attaching the {@code avro.type}
     * Kafka header so the consumer can route to the correct
     * {@code SpecificRecord} subclass. Results are handled
     * non-blockingly through {@link CompletableFuture}.
     */
    private void send(String key, org.apache.avro.specific.SpecificRecord payload) {
        String alias = AvroTypeRegistry.requireAlias(payload.getClass());

        // Build the ProducerRecord manually so we can attach the alias
        // header up-front. KafkaTemplate's send(ProducerRecord) overload
        // is the only path that lets us mutate the record's headers
        // before serialization.
        ProducerRecord<String, Object> record = new ProducerRecord<>(TOPIC, key, payload);
        AvroSerializer.attachTypeHeader(record.headers(), alias);

        CompletableFuture<SendResult<String, Object>> future =
                kafkaTemplate.send(record);

        future.whenComplete((result, ex) -> {
            if (ex == null) {
                SendResult<String, Object> sr = result;
                log.info("Sent OK | topic={}, partition={}, offset={}, key={}, type={}, payload={}",
                        sr.getRecordMetadata().topic(),
                        sr.getRecordMetadata().partition(),
                        sr.getRecordMetadata().offset(),
                        key, alias, payload);
            } else {
                log.error("Send FAILED | key={}, type={}, payload={}, error={}",
                        key, alias, payload, ex.getMessage(), ex);
            }
        });
    }
}
