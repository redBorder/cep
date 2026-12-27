package net.redborder.cep.kafka;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * Chooses the one engine of the cluster that reads the events. The state of the windows and
 * patterns lives in each engine, and the events have no key: with several engines in the same
 * consumer group each one would see part of the events of every host and the rules with windows
 * would not reach their thresholds (and the others would give one detection per engine).
 *
 * All the engines join the group {group}-leader on the topic rb_cep_leader, of one partition
 * (created here if it is not there). The one that has its partition 0 is the active engine; the
 * others wait with the same rules. When the active engine stops or does not answer, Kafka gives the
 * partition to another one (session.timeout.ms). Nothing is written to the topic.
 */
public class KafkaLeader implements AutoCloseable {
    private static final Logger log = LogManager.getLogger(KafkaLeader.class);
    public static final String TOPIC = "rb_cep_leader";
    private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);

    private final String brokers;
    private final KafkaConsumer<String, String> consumer;
    private final Consumer<Boolean> listener;
    private final Thread thread;
    private volatile boolean running = true;
    private volatile boolean active = false;

    /** listener: called with true when this engine becomes the active one, false when it stops being it. */
    public KafkaLeader(String brokers, String groupId, Consumer<Boolean> listener) {
        this.brokers = brokers;
        this.listener = listener;
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId + "-leader");
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, "redborder-cep-leader");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        // Another engine takes over 10 s after the active one stops answering
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "10000");
        props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, "3000");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        this.consumer = new KafkaConsumer<>(props);
        this.thread = new Thread(this::run, "kafka-leader");
    }

    public void start() {
        thread.start();
    }

    public boolean isActive() {
        return active;
    }

    private void run() {
        try {
            while (running && !createTopic()) sleep(10000);
            if (running) consumer.subscribe(List.of(TOPIC), rebalanceListener);
            while (running) {
                try {
                    consumer.poll(Duration.ofSeconds(1));
                } catch (WakeupException e) {
                    // close()
                }
            }
        } catch (RuntimeException e) {
            log.error("The election of the active engine stopped", e);
        } finally {
            setActive(false);
            consumer.close(Duration.ofSeconds(5));
        }
    }

    /** The topic of the election, of one partition. False if Kafka did not answer. */
    private boolean createTopic() {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        try (AdminClient admin = AdminClient.create(props)) {
            int brokersCount = admin.describeCluster().nodes().get(30, TimeUnit.SECONDS).size();
            short replicas = (short) Math.max(1, Math.min(3, brokersCount));
            admin.createTopics(List.of(new NewTopic(TOPIC, 1, replicas))).all().get(30, TimeUnit.SECONDS);
            log.info("Created the topic {} ({} replicas)", TOPIC, replicas);
            return true;
        } catch (ExecutionException e) {
            if (e.getCause() instanceof TopicExistsException) return true;
            log.warn("Cannot create the topic {}: {}", TOPIC, e.getCause() == null ? e.getMessage() : e.getCause().getMessage());
            return false;
        } catch (Exception e) {
            log.warn("Cannot create the topic {}: {}", TOPIC, e.getMessage());
            return false;
        }
    }

    /** Runs in the thread of the consumer (in poll). */
    private final ConsumerRebalanceListener rebalanceListener = new ConsumerRebalanceListener() {
        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
            if (partitions.contains(PARTITION)) setActive(false);
        }

        @Override
        public void onPartitionsLost(Collection<TopicPartition> partitions) {
            if (partitions.contains(PARTITION)) setActive(false);
        }

        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
            if (partitions.contains(PARTITION)) setActive(true);
        }
    };

    private synchronized void setActive(boolean value) {
        if (active == value) return;
        active = value;
        log.info(value ? "This engine is the active one: it reads the events" : "This engine is on standby: another one reads the events");
        listener.accept(value);
    }

    private void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            running = false;
        }
    }

    @Override
    public void close() {
        running = false;
        consumer.wakeup();
        try {
            thread.join(10000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
