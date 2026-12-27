package net.redborder.cep.config;

import io.siddhi.query.api.definition.Attribute;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * A Kafka topic that the rules can use as input: the topic is also the name of its stream in the
 * rules, and its attributes are the fields of the JSON events that the rules can see.
 */
public final class StreamConfig {
    private final String topic;
    private final Map<String, Attribute.Type> attributes;

    public StreamConfig(String topic, Map<String, Attribute.Type> attributes) {
        this.topic = topic;
        this.attributes = Collections.unmodifiableMap(new LinkedHashMap<>(attributes));
    }

    public String getTopic() {
        return topic;
    }

    /** The attributes in their order of definition. */
    public Map<String, Attribute.Type> getAttributes() {
        return attributes;
    }

    /** The SiddhiQL attribute list: "a string, b long". */
    public String attributeList() {
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<String, Attribute.Type> e : attributes.entrySet()) {
            if (sb.length() > 0) sb.append(", ");
            sb.append(e.getKey()).append(' ').append(e.getValue().name().toLowerCase());
        }
        return sb.toString();
    }
}
