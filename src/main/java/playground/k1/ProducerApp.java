package playground.k1;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

public class ProducerApp {
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String TOPIC = "hello";

    public static void main(String[] args) throws Exception {
        String serializer = StringSerializer.class.getName();

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, serializer);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, serializer);

        try (var producer = new KafkaProducer<String, String>(props)) {
            while (true) {
                var metadata = producer.send(new ProducerRecord<>(TOPIC, null, "aliveNew")).get();
                System.out.printf("sent -> %s-%d offset=%d%n",
                        metadata.topic(), metadata.partition(), metadata.offset());
                Thread.sleep(10000);
            }
        }
    }
}
