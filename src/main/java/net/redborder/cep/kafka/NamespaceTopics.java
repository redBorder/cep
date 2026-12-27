package net.redborder.cep.kafka;

import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * The topics of a stream: vortex sends the events of a namespace to <topic>_<namespace uuid>
 * (output_kafka_namespace) and only the events without namespace to <topic>, so a stream reads both.
 * Not <topic>_discard.
 */
public final class NamespaceTopics {
    static final String UUID = "[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}";
    private static final Pattern NAMESPACE_TOPIC = Pattern.compile("^(.+)_(" + UUID + ")$");

    private NamespaceTopics() { }

    /** The subscription of the streams: each one and its namespace topics. */
    public static Pattern pattern(Set<String> streams) {
        String names = streams.stream().sorted().map(Pattern::quote).collect(Collectors.joining("|"));
        return Pattern.compile("^(?:" + names + ")(?:_" + UUID + ")?$");
    }

    /** The stream of a topic (without the namespace), and the namespace uuid of the topic or null. */
    public static Map.Entry<String, String> split(String topic) {
        Matcher m = NAMESPACE_TOPIC.matcher(topic);
        return m.matches() ? Map.entry(m.group(1), m.group(2)) : new java.util.AbstractMap.SimpleImmutableEntry<>(topic, null);
    }
}
