package net.redborder.cep.sinks;

import java.util.Map;

/** Where the events of the output streams of the rules go. */
public interface Sink extends AutoCloseable {
    /**
     * @param ruleId  the rule that produced the event
     * @param stream  its output stream
     * @param topic   the topic that the rule maps to that stream
     * @param message the event: the attributes of the output stream
     */
    void send(String ruleId, String stream, String topic, Map<String, Object> message);

    @Override
    void close();
}
