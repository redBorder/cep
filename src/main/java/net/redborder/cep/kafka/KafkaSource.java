package net.redborder.cep.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import net.redborder.cep.engine.RuleEngine;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Reads the JSON events of the topics that the rules use (only those: the subscription follows the
 * rules), and the topics of their namespaces (<topic>_<namespace uuid>, see NamespaceTopics, also
 * the ones created later), and sends them to the engine with the topic without the namespace.
 *
 * Only live events: the windows of the rules are on the clock of the engine, so the events kept
 * in Kafka while the engine was stopped (or did not read a topic) would all fall in the same
 * window and give false detections (a port scan from the flows of an hour). A partition starts at
 * its end; the committed offsets of the group are not used. A partition that the engine was
 * reading and gets back in a rebalance goes on from where it was.
 *
 * Only the active engine of the cluster reads (see KafkaLeader): on standby it reads no topic.
 */
public class KafkaSource implements AutoCloseable {
    private static final Logger log = LogManager.getLogger(KafkaSource.class);

    private final ObjectMapper mapper = new ObjectMapper();
    private final RuleEngine engine;
    private final KafkaConsumer<String, String> consumer;
    private final AtomicReference<Set<String>> pendingTopics = new AtomicReference<>();
    /** The topics of the rules, and whether this engine is the active one. */
    private Set<String> ruleTopics = Set.of();
    private boolean active = false;
    private final AtomicLong invalidEvents = new AtomicLong();
    /** Where the engine was in the partitions it read before the last rebalance. */
    private final Map<TopicPartition, Long> positions = new HashMap<>();
    private final Thread thread;
    private volatile boolean running = true;
    /** Events left to read per topic (without the namespace), every 10 s while reading. */
    private volatile Map<String, Long> lag = Map.of();
    private long lagCheckedAt = 0;

    public KafkaSource(String brokers, String groupId, RuleEngine engine) {
        this.engine = engine;
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, "redborder-cep");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        // The offsets of the group are never used (see the class)
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        // The topic of a new namespace is found in the next refresh of the metadata (5 min by default)
        props.put(ConsumerConfig.METADATA_MAX_AGE_CONFIG, "60000");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        this.consumer = new KafkaConsumer<>(props);
        this.thread = new Thread(this::run, "kafka-source");
    }

    /** Called by the engine with the topics of its rules. */
    public synchronized void setTopics(Set<String> topics) {
        ruleTopics = new TreeSet<>(topics);
        update();
    }

    /** Called by KafkaLeader: only the active engine reads. */
    public synchronized void setActive(boolean value) {
        active = value;
        update();
    }

    public synchronized boolean isActive() {
        return active;
    }

    private void update() {
        pendingTopics.set(active ? ruleTopics : Set.of());
        consumer.wakeup();
    }

    public void start() {
        thread.start();
    }

    @SuppressWarnings("unchecked")
    private void run() {
        Set<String> subscribed = Set.of();
        try {
            while (running) {
                Set<String> topics = pendingTopics.getAndSet(null);
                try {
                    if (topics != null && !topics.equals(subscribed)) {
                        if (topics.isEmpty()) {
                            consumer.unsubscribe();
                            // Not where it was: the next subscription may come much later
                            positions.clear();
                        } else {
                            consumer.subscribe(NamespaceTopics.pattern(topics), rebalanceListener);
                        }
                        subscribed = topics;
                        log.info("Subscribed to {}", topics.isEmpty() ? "no topics" : topics + " and their namespace topics");
                    }
                    topics = null;
                    if (subscribed.isEmpty()) {
                        lag = Map.of();
                        sleep();
                        continue;
                    }
                    updateLag();
                    for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                        Map<String, Object> event;
                        try {
                            event = mapper.readValue(record.value(), Map.class);
                        } catch (Exception e) {
                            invalidEvents.incrementAndGet();
                            continue;
                        }
                        Map.Entry<String, String> topic = NamespaceTopics.split(record.topic());
                        // The topic says the namespace of the event
                        if (topic.getValue() != null && event.get("namespace_uuid") == null) {
                            event.put("namespace_uuid", topic.getValue());
                        }
                        engine.dispatch(topic.getKey(), event);
                    }
                } catch (WakeupException e) {
                    // New topics or close(). A change of the subscription that did not finish is retried
                    if (topics != null) pendingTopics.compareAndSet(null, topics);
                }
            }
        } catch (RuntimeException e) {
            log.error("The Kafka source stopped", e);
        } finally {
            consumer.close();
        }
    }

    /** Runs in the thread of the consumer (in poll). */
    private final ConsumerRebalanceListener rebalanceListener = new ConsumerRebalanceListener() {
        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
            for (TopicPartition p : partitions) {
                try {
                    positions.put(p, consumer.position(p));
                } catch (RuntimeException e) {
                    positions.remove(p);
                }
            }
        }

        @Override
        public void onPartitionsLost(Collection<TopicPartition> partitions) {
            partitions.forEach(positions::remove);
        }

        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
            for (TopicPartition p : partitions) {
                Long position = positions.remove(p);
                if (position != null) {
                    consumer.seek(p, position);
                } else {
                    consumer.seekToEnd(List.of(p));
                }
            }
            positions.clear();
        }
    };

    /**
     * The lag of the engine: the end of each partition it reads minus its position. The group
     * commits no offsets (see the class), so the lag of the group in Kafka does not say this.
     */
    private void updateLag() {
        long now = System.currentTimeMillis();
        if (now - lagCheckedAt < 10000) return;
        lagCheckedAt = now;
        Set<TopicPartition> assigned = consumer.assignment();
        if (assigned.isEmpty()) {
            lag = Map.of();
            return;
        }
        try {
            Map<TopicPartition, Long> ends = consumer.endOffsets(assigned, Duration.ofSeconds(2));
            Map<String, Long> result = new TreeMap<>();
            for (TopicPartition p : assigned) {
                Long end = ends.get(p);
                if (end == null) continue;
                long left = Math.max(0, end - consumer.position(p, Duration.ofSeconds(2)));
                result.merge(NamespaceTopics.split(p.topic()).getKey(), left, Long::sum);
            }
            lag = result;
        } catch (WakeupException e) {
            throw e;
        } catch (RuntimeException e) {
            log.debug("Cannot get the lag: {}", e.getMessage());
        }
    }

    public Map<String, Long> getLag() {
        return lag;
    }

    private void sleep() {
        try {
            Thread.sleep(500);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            running = false;
        }
    }

    public long getInvalidEvents() {
        return invalidEvents.get();
    }

    public boolean isAlive() {
        return thread.isAlive();
    }

    public void join() throws InterruptedException {
        thread.join();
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
