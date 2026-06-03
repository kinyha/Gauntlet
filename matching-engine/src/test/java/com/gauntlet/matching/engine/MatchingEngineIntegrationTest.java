package com.gauntlet.matching.engine;

import com.gauntlet.common.Topics;
import com.gauntlet.common.events.Order;
import com.gauntlet.common.events.OrderType;
import com.gauntlet.common.events.Side;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Boots the matching engine against a real Kafka container, publishes two crossing
 * orders and asserts a real Execution lands on the executions topic.
 */
@SpringBootTest
@Testcontainers
class MatchingEngineIntegrationTest {

    @Container
    static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"));

    @DynamicPropertySource
    static void kafkaProps(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }

    @Autowired
    KafkaTemplate<String, Object> kafka;

    @Test
    void crossingOrdersProduceExecutionOnTopic() {
        try (Consumer<String, String> consumer = executionsConsumer()) {
            consumer.subscribe(List.of(Topics.EXECUTIONS));

            kafka.send(Topics.ORDERS, "GLT", order(Side.SELL, "100.00", 10));
            kafka.send(Topics.ORDERS, "GLT", order(Side.BUY, "100.00", 10));

            ConsumerRecord<String, String> exec = poll(consumer);
            assertThat(exec).isNotNull();
            assertThat(exec.value()).contains("\"instrument\":\"GLT\"");
            assertThat(exec.value()).contains("\"qty\":10");
        }
    }

    private Order order(Side side, String price, long qty) {
        return new Order(UUID.randomUUID().toString(), "test", "GLT", side, OrderType.LIMIT,
                new BigDecimal(price), qty, System.currentTimeMillis());
    }

    private Consumer<String, String> executionsConsumer() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "test-executions-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return new DefaultKafkaConsumerFactory<>(props, new StringDeserializer(), new StringDeserializer())
                .createConsumer();
    }

    private ConsumerRecord<String, String> poll(Consumer<String, String> consumer) {
        long deadline = System.currentTimeMillis() + Duration.ofSeconds(30).toMillis();
        while (System.currentTimeMillis() < deadline) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
            if (!records.isEmpty()) {
                return records.iterator().next();
            }
        }
        return null;
    }
}
