package com.example.kafka.avro;

import org.apache.avro.specific.SpecificRecord;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * AvroTypeRegistry — central mapping between short alias tokens
 * (e.g. {@code "order"}) and concrete {@link SpecificRecord} classes.
 *
 * <p>This is the single source of truth for the polymorphic routing
 * performed by {@link AvroSerializer} (producer) and
 * {@link AvroDeserializer} (consumer). It is intentionally decoupled
 * from Spring so it is trivial to unit-test without booting a context.</p>
 *
 * <p>If you add a new event type, register it here and write a matching
 * {@code @KafkaHandler} method in {@code MultiTypeEventConsumer}.</p>
 */
public final class AvroTypeRegistry {

    /**
     * Alias -> SpecificRecord class. Populated eagerly in a static block
     * so a typo in any class name fails fast at class load.
     */
    private static final Map<String, Class<? extends SpecificRecord>> ALIAS_TO_CLASS;

    /**
     * Reverse lookup: SpecificRecord class -> alias.
     */
    private static final Map<Class<? extends SpecificRecord>, String> CLASS_TO_ALIAS;

    static {
        Map<String, Class<? extends SpecificRecord>> map = new HashMap<>();
        register(map, "order",   com.example.kafka.model.OrderEvent.class);
        register(map, "payment", com.example.kafka.model.PaymentEvent.class);
        ALIAS_TO_CLASS = Collections.unmodifiableMap(map);

        Map<Class<? extends SpecificRecord>, String> reverse = new HashMap<>();
        for (Map.Entry<String, Class<? extends SpecificRecord>> e : map.entrySet()) {
            reverse.put(e.getValue(), e.getKey());
        }
        CLASS_TO_ALIAS = Collections.unmodifiableMap(reverse);
    }

    private static void register(Map<String, Class<? extends SpecificRecord>> map,
                                 String alias,
                                 Class<? extends SpecificRecord> cls) {
        if (!SpecificRecord.class.isAssignableFrom(cls)) {
            throw new IllegalArgumentException(
                    cls.getName() + " is not a SpecificRecord");
        }
        map.put(alias, cls);
    }

    private AvroTypeRegistry() {
        // utility class
    }

    /**
     * Resolve an alias token to its concrete class.
     *
     * @throws IllegalArgumentException if the alias is not registered.
     */
    public static Class<? extends SpecificRecord> requireClass(String alias) {
        Class<? extends SpecificRecord> cls = ALIAS_TO_CLASS.get(alias);
        if (cls == null) {
            throw new IllegalArgumentException(
                    "Unknown Avro type alias '" + alias
                            + "'. Registered aliases: " + ALIAS_TO_CLASS.keySet());
        }
        return cls;
    }

    /**
     * Resolve a SpecificRecord subclass to its alias token.
     *
     * @throws IllegalArgumentException if the class is not registered.
     */
    public static String requireAlias(Class<? extends SpecificRecord> cls) {
        String alias = CLASS_TO_ALIAS.get(cls);
        if (alias == null) {
            throw new IllegalArgumentException(
                    "Class " + cls.getName() + " is not registered in AvroTypeRegistry. "
                            + "Registered classes: " + CLASS_TO_ALIAS.keySet());
        }
        return alias;
    }

    /** Read-only view of all registered aliases (useful in startup logs). */
    public static Iterable<String> aliases() {
        return ALIAS_TO_CLASS.keySet();
    }
}
