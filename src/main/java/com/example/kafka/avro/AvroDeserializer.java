package com.example.kafka.avro;

import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.specific.SpecificDatumReader;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.Deserializer;

import java.io.ByteArrayInputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * AvroDeserializer — Kafka {@link Deserializer} for {@link SpecificRecord} payloads.
 *
 * <h3>Header-based polymorphism</h3>
 * <ol>
 *   <li>Read the {@link AvroSerializer#TYPE_HEADER} Kafka header.</li>
 *   <li>Resolve the alias (e.g. {@code "order"}) to a concrete
 *       {@link SpecificRecord} class via {@link AvroTypeRegistry}.</li>
 *   <li>Decode the binary body using the class's embedded writer schema.</li>
 * </ol>
 *
 * <p>The header-based approach keeps the on-wire payload small and the
 * consumer decoupled from the producer's classpath: only the registry
 * needs to agree on the alias tokens.</p>
 */
public class AvroDeserializer implements Deserializer<SpecificRecord> {

    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {
        // No configuration needed.
    }

    @Override
    public SpecificRecord deserialize(String topic, byte[] data) {
        throw new UnsupportedOperationException(
                "AvroDeserializer requires the Kafka headers to resolve the record type. "
                        + "Use the record-aware overload via Header-aware deserialization, "
                        + "or wrap this deserializer with a Deserializer that calls "
                        + "deserialize(topic, headers, data).");
    }

    @Override
    public SpecificRecord deserialize(String topic, Headers headers, byte[] data) {
        if (data == null || data.length == 0) {
            return null;
        }

        // 1) Resolve the writer class from the alias header.
        String alias = readTypeHeader(headers);
        Class<? extends SpecificRecord> recordClass = AvroTypeRegistry.requireClass(alias);

        // 2) Build a DatumReader bound to the writer schema. The reader and
        // writer schema are identical here because we control both ends of
        // the pipeline; in real systems you would parse the writer schema
        // from a Schema Registry and pass it as the reader schema.
        org.apache.avro.Schema writerSchema = writerSchemaFor(recordClass);
        SpecificDatumReader<SpecificRecord> reader =
                new SpecificDatumReader<>(writerSchema);

        // 3) Decode the body.
        try {
            ByteArrayInputStream bais = new ByteArrayInputStream(data);
            BinaryDecoder decoder = DecoderFactory.get().binaryDecoder(bais, null);
            return reader.read(null, decoder);
        } catch (Exception e) {
            throw new RuntimeException(
                    "Failed to deserialize Avro record of type '" + alias
                            + "' on topic " + topic, e);
        }
    }

    private static String readTypeHeader(Headers headers) {
        if (headers == null) {
            throw new IllegalStateException(
                    "Missing Kafka headers — cannot resolve Avro type");
        }
        var header = headers.lastHeader(AvroSerializer.TYPE_HEADER);
        if (header == null || header.value() == null) {
            throw new IllegalStateException(
                    "Missing required Kafka header '" + AvroSerializer.TYPE_HEADER + "'");
        }
        ByteBuffer buf = ByteBuffer.wrap(header.value());
        // Header values are not guaranteed to have position 0 — flip defensively.
        if (buf.position() != 0) {
            buf.flip();
        }
        return StandardCharsets.UTF_8.decode(buf).toString();
    }

    private static org.apache.avro.Schema writerSchemaFor(Class<? extends SpecificRecord> cls) {
        try {
            // Generated SpecificRecord classes expose a static field named "SCHEMA$".
            var field = cls.getDeclaredField("SCHEMA$");
            return (org.apache.avro.Schema) field.get(null);
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Class " + cls.getName() + " has no SCHEMA$ field; "
                            + "is it a generated Avro SpecificRecord?", e);
        }
    }

    @Override
    public void close() {
        // nothing to close
    }
}
