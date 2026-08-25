package com.example.kafka.avro;

import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.Serializer;

import java.io.ByteArrayOutputStream;
import java.util.Map;

/**
 * AvroSerializer — Kafka {@link Serializer} for {@link SpecificRecord} payloads.
 *
 * <h3>Header-based polymorphism</h3>
 * <p>Because a single topic carries multiple event types, the deserializer
 * must know which concrete {@link SpecificRecord} subclass to instantiate
 * for each record. Rather than embedding that information in the wire
 * payload, we set a tiny <strong>Kafka header</strong> named
 * {@value #TYPE_HEADER}. Its value is the short alias token
 * (e.g. {@code "order"}, {@code "payment"}) declared in
 * {@link AvroTypeRegistry}. The companion {@link AvroDeserializer}
 * reads this header and resolves it to a concrete class via the registry.</p>
 *
 * <p>The body of the Kafka record is just the binary-encoded Avro bytes —
 * compact, schema-driven, and forward/backward compatible.</p>
 */
public class AvroSerializer implements Serializer<SpecificRecord> {

    public static final String TYPE_HEADER = "avro.type";

    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {
        // No configuration needed — type resolution happens at runtime per-record.
    }

    @Override
    public byte[] serialize(String topic, SpecificRecord data) {
        if (data == null) {
            return null;
        }
        // Validate the record is registered; throws IllegalArgumentException
        // if not. Fail-fast at the producer beats garbage bytes downstream.
        String alias = AvroTypeRegistry.requireAlias(data.getClass());

        // The serializer API does not expose Headers; the producer attaches
        // the type header via MessagePostProcessor (see MultiTypeProducer).
        // This method only encodes the body.
        try {
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(baos, null);
            // getSchema() returns the writer schema embedded in the generated
            // SpecificRecord class. The deserializer resolves the reader
            // schema from the alias header + the registry.
            org.apache.avro.io.DatumWriter<SpecificRecord> writer =
                    new org.apache.avro.specific.SpecificDatumWriter<>(data.getSchema());
            writer.write(data, encoder);
            encoder.flush();
            return baos.toByteArray();
        } catch (Exception e) {
            throw new RuntimeException(
                    "Failed to serialize Avro record of type " + alias
                            + " for topic " + topic, e);
        }
    }

    @Override
    public void close() {
        // nothing to close
    }

    /**
     * Helper used by the producer's MessagePostProcessor to attach the
     * alias token as a Kafka header so the deserializer can route records.
     */
    public static void attachTypeHeader(Headers headers, String alias) {
        headers.add(TYPE_HEADER, alias.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }
}
