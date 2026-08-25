package com.example.kafka;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Application entry point.
 *
 * <p>Activates Spring's task scheduler via {@link EnableScheduling} so the
 * {@code @Scheduled} producer loop fires automatically. Programmatically
 * registers an {@link EmbeddedKafkaBroker} as a Spring bean so the broker
 * boots inside the same application context — there is no need for an
 * external Kafka cluster.</p>
 *
 * <p>The broker's dynamically allocated port is injected into the
 * {@code embedded.kafka.brokers} system property <strong>before</strong>
 * Spring's Kafka autoconfig resolves {@code spring.kafka.bootstrap-servers}.
 * This is done through {@link #embeddedKafkaBrokerBootstrapper()}, a
 * {@code BeanFactoryPostProcessor} that boots the broker eagerly and
 * publishes its bootstrap list as a system property.</p>
 */
@SpringBootApplication
@EnableScheduling
public class KafkaApplication {

    private static final Logger log = LoggerFactory.getLogger(KafkaApplication.class);

    public static void main(String[] args) {
        // Disable Kafka autoconfig from starting anything before our bootstrapper runs.
        // The bootstrapper below sets the embedded.kafka.brokers system property
        // and then autoconfig will see the correct bootstrap-servers.
        SpringApplication.run(KafkaApplication.class, args);
    }

    /**
     * Bootstrapper that boots the embedded KRaft broker <strong>before</strong>
     * Spring's Kafka autoconfig runs.
     *
     * <p>It implements {@code BeanFactoryPostProcessor}, the earliest Spring
     * extension point where application code can run prior to bean
     * instantiation. We allocate the broker, allocate its TCP port, and
     * publish the bootstrap list as the {@code embedded.kafka.brokers}
     * system property — which is referenced by
     * {@code spring.kafka.bootstrap-servers} via the
     * {@code ${embedded.kafka.brokers:localhost:9092}} placeholder in
     * application.yml.</p>
     *
     * <p>The same broker instance is then registered as a singleton bean so
     * the listener container factory can call
     * {@link EmbeddedKafkaBroker#addTopics(String...)} or otherwise interact
     * with it later if needed.</p>
     */
    @Bean
    public static EmbeddedKafkaBrokerBootstrapper embeddedKafkaBrokerBootstrapper() {
        return new EmbeddedKafkaBrokerBootstrapper();
    }

    /**
     * Expose the broker as a normal Spring bean so the rest of the
     * application can inject it if necessary.
     */
    @Bean
    public EmbeddedKafkaBroker embeddedKafkaBroker(EmbeddedKafkaBrokerBootstrapper bootstrapper) {
        return bootstrapper.getBroker();
    }

    /**
     * BeanFactoryPostProcessor that boots the embedded broker and publishes
     * its bootstrap address as a system property before any other bean is
     * instantiated.
     */
    public static class EmbeddedKafkaBrokerBootstrapper
            implements org.springframework.beans.factory.config.BeanFactoryPostProcessor {

        private EmbeddedKafkaKraftBroker broker;

        @Override
        public void postProcessBeanFactory(ConfigurableListableBeanFactory beanFactory) {
            try {
                broker = new EmbeddedKafkaKraftBroker(1, 1,
                        "multi-type-topic", "multi-type-topic.DLT");
                broker.afterPropertiesSet();

                String brokers = broker.getBrokersAsString();
                System.setProperty("embedded.kafka.brokers", brokers);
                log.info("EmbeddedKafkaBroker started at {}", brokers);
            } catch (Exception e) {
                throw new IllegalStateException("Failed to start EmbeddedKafkaBroker", e);
            }
        }

        public EmbeddedKafkaBroker getBroker() {
            return broker;
        }
    }
}
