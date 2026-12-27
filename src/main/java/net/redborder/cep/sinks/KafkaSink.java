package net.redborder.cep.sinks;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Map;
import java.util.Properties;

/** Sends the events to the topic of their output stream, as JSON. */
public class KafkaSink implements Sink {
    private static final Logger log = LogManager.getLogger(KafkaSink.class);
    private final ObjectMapper mapper = new ObjectMapper();
    private final KafkaProducer<String, String> producer;

    public KafkaSink(String brokers) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        props.put(ProducerConfig.LINGER_MS_CONFIG, "50");
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "redborder-cep");
        this.producer = new KafkaProducer<>(props);
    }

    @Override
    public void send(String ruleId, String stream, String topic, Map<String, Object> message) {
        try {
            producer.send(new ProducerRecord<>(topic, mapper.writeValueAsString(message)), (metadata, e) -> {
                if (e != null) log.warn("Could not send an event of the rule {} to {}: {}", ruleId, topic, e.getMessage());
            });
        } catch (JsonProcessingException e) {
            log.warn("Could not serialize an event of the rule {}: {}", ruleId, e.getMessage());
        }
    }

    @Override
    public void close() {
        producer.close();
    }
}
