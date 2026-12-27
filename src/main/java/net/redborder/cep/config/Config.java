package net.redborder.cep.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import io.siddhi.query.api.definition.Attribute;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.regex.Pattern;

/**
 * The configuration file (config.yml, written by the cookbook rb-cep).
 *
 * <pre>
 * rest_uri: http://10.0.0.1:8478/
 * state_file: /var/lib/redborder-cep/state.json
 * kafka_brokers: kafka.service:9092      # also read from the kafka sink or source (older files)
 * kafka_group_id: redborder-cep
 * rules_dir: /etc/redborder-cep/rules.d  # built-in rules, one Siddhi app per *.siddhi file
 * detections_topic: rb_cep               # where the Detections stream of the rules goes
 * sinks:
 *   - name: kafka
 *   - name: syslog
 * streams:
 *   rb_flow_post:
 *     attributes:
 *       lan_ip: string
 *       bytes: long
 * </pre>
 *
 * The keys of older versions (sources with zk_connect, parsers, the class of the sinks) are accepted
 * and ignored.
 */
public final class Config {
    private static final Logger log = LogManager.getLogger(Config.class);

    /** The names that SiddhiQL accepts for streams and attributes. */
    public static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");

    public static final String DEFAULT_BROKERS = "127.0.0.1:9092";
    public static final String DEFAULT_GROUP_ID = "redborder-cep";
    public static final String DEFAULT_REST_URI = "http://127.0.0.1:8478/";
    public static final String DEFAULT_DETECTIONS_TOPIC = "rb_cep";

    private final URI restUri;
    private final Path stateFile;
    private final String kafkaBrokers;
    private final String kafkaGroupId;
    private final List<String> sinks;
    private final Map<String, StreamConfig> streams;
    private final Path rulesDir;
    private final String detectionsTopic;

    public Config(URI restUri, Path stateFile, String kafkaBrokers, String kafkaGroupId,
                  List<String> sinks, Map<String, StreamConfig> streams) {
        this(restUri, stateFile, kafkaBrokers, kafkaGroupId, sinks, streams, null, DEFAULT_DETECTIONS_TOPIC);
    }

    public Config(URI restUri, Path stateFile, String kafkaBrokers, String kafkaGroupId,
                  List<String> sinks, Map<String, StreamConfig> streams, Path rulesDir, String detectionsTopic) {
        this.restUri = restUri;
        this.stateFile = stateFile;
        this.kafkaBrokers = kafkaBrokers;
        this.kafkaGroupId = kafkaGroupId;
        this.sinks = List.copyOf(sinks);
        this.streams = Collections.unmodifiableMap(new LinkedHashMap<>(streams));
        this.rulesDir = rulesDir;
        this.detectionsTopic = detectionsTopic;
    }

    public static Config load(Path file) throws IOException {
        ObjectMapper yaml = new ObjectMapper(new YAMLFactory());
        Map<String, Object> map = yaml.readValue(Files.readString(file), Map.class);
        return fromMap(map == null ? Map.of() : map);
    }

    @SuppressWarnings("unchecked")
    public static Config fromMap(Map<String, Object> map) {
        URI restUri = URI.create(string(map.get("rest_uri"), DEFAULT_REST_URI));
        String state = string(map.get("state_file"), null);

        List<Map<String, Object>> sinkEntries = list(map.get("sinks"));
        List<Map<String, Object>> sourceEntries = list(map.get("sources"));

        // The brokers: their own key, or the property of the kafka sink or source of older files
        String brokers = string(map.get("kafka_brokers"), null);
        for (List<Map<String, Object>> entries : List.of(sinkEntries, sourceEntries)) {
            for (Map<String, Object> entry : entries) {
                if (brokers == null && entry.get("properties") instanceof Map) {
                    brokers = string(((Map<String, Object>) entry.get("properties")).get("kafka_brokers"), null);
                }
            }
        }
        if (brokers == null) brokers = DEFAULT_BROKERS;

        List<String> sinks = new ArrayList<>();
        for (Map<String, Object> entry : sinkEntries) {
            String name = sinkName(entry);
            if (name != null && !sinks.contains(name)) sinks.add(name);
        }
        if (sinkEntries.isEmpty()) sinks.add("kafka");

        Map<String, StreamConfig> streams = new LinkedHashMap<>();
        Object streamsObj = map.get("streams");
        if (streamsObj instanceof Map) {
            for (Map.Entry<String, Object> e : ((Map<String, Object>) streamsObj).entrySet()) {
                String topic = e.getKey();
                if (!IDENTIFIER.matcher(topic).matches()) {
                    log.warn("Ignoring the stream {}: it is not a valid stream name", topic);
                    continue;
                }
                Map<String, Attribute.Type> attributes = new LinkedHashMap<>();
                Object attrs = e.getValue() instanceof Map ? ((Map<String, Object>) e.getValue()).get("attributes") : null;
                if (attrs instanceof Map) {
                    for (Map.Entry<String, Object> a : ((Map<String, Object>) attrs).entrySet()) {
                        Attribute.Type type = typeOf(a.getValue() == null ? null : a.getValue().toString());
                        if (!IDENTIFIER.matcher(a.getKey()).matches()) {
                            log.warn("Ignoring the attribute {} of the stream {}: it is not a valid name", a.getKey(), topic);
                        } else if (type == null) {
                            log.warn("Ignoring the attribute {} of the stream {}: unknown type {}", a.getKey(), topic, a.getValue());
                        } else {
                            attributes.put(a.getKey(), type);
                        }
                    }
                }
                if (attributes.isEmpty()) {
                    log.warn("Ignoring the stream {}: it has no attributes", topic);
                    continue;
                }
                streams.put(topic, new StreamConfig(topic, attributes));
            }
        }

        String rulesDir = string(map.get("rules_dir"), null);
        return new Config(restUri, state == null ? null : Path.of(state), brokers,
                string(map.get("kafka_group_id"), DEFAULT_GROUP_ID), sinks, streams,
                rulesDir == null ? null : Path.of(rulesDir), string(map.get("detections_topic"), DEFAULT_DETECTIONS_TOPIC));
    }

    /** The name of a sink: kafka, syslog or console (from its name, or from the class of older files). */
    static String sinkName(Map<String, Object> entry) {
        for (String candidate : new String[]{string(entry.get("name"), null), string(entry.get("class"), null)}) {
            if (candidate == null) continue;
            String c = candidate.toLowerCase(Locale.ROOT);
            if (c.endsWith("kafkasink") || c.equals("kafka")) return "kafka";
            if (c.endsWith("syslogsink") || c.equals("syslog")) return "syslog";
            if (c.endsWith("consolesink") || c.equals("console")) return "console";
        }
        log.warn("Ignoring an unknown sink: {}", entry);
        return null;
    }

    public static Attribute.Type typeOf(String type) {
        if (type == null) return null;
        switch (type.trim().toLowerCase(Locale.ROOT)) {
            case "string": return Attribute.Type.STRING;
            case "int": case "integer": return Attribute.Type.INT;
            case "long": return Attribute.Type.LONG;
            case "float": return Attribute.Type.FLOAT;
            case "double": return Attribute.Type.DOUBLE;
            case "bool": case "boolean": return Attribute.Type.BOOL;
            case "object": return Attribute.Type.OBJECT;
            default: return null;
        }
    }

    private static String string(Object o, String def) {
        if (o == null) return def;
        String s = o.toString().trim();
        return s.isEmpty() ? def : s;
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> list(Object o) {
        List<Map<String, Object>> result = new ArrayList<>();
        if (o instanceof List) {
            for (Object e : (List<Object>) o) if (e instanceof Map) result.add((Map<String, Object>) e);
        }
        return result;
    }

    public URI getRestUri() { return restUri; }
    public Path getStateFile() { return stateFile; }
    public String getKafkaBrokers() { return kafkaBrokers; }
    public String getKafkaGroupId() { return kafkaGroupId; }
    public List<String> getSinks() { return sinks; }
    public Map<String, StreamConfig> getStreams() { return streams; }
    /** The directory of the built-in rules (*.siddhi), or null. */
    public Path getRulesDir() { return rulesDir; }
    /** The topic of the Detections stream of the rules. */
    public String getDetectionsTopic() { return detectionsTopic; }
}
