package net.redborder.cep.sinks;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** All the sinks of the config file: every event goes to each of them. */
public class Sinks implements Sink {
    private static final Logger log = LogManager.getLogger(Sinks.class);
    private final List<Sink> sinks;

    public Sinks(List<Sink> sinks) {
        this.sinks = List.copyOf(sinks);
    }

    public static Sinks fromNames(List<String> names, String kafkaBrokers) {
        List<Sink> sinks = new ArrayList<>();
        for (String name : names) {
            switch (name) {
                case "kafka": sinks.add(new KafkaSink(kafkaBrokers)); break;
                case "syslog": sinks.add(LogSink.syslog()); break;
                case "console": sinks.add(LogSink.console()); break;
                default: log.warn("Ignoring the unknown sink {}", name);
            }
        }
        return new Sinks(sinks);
    }

    @Override
    public void send(String ruleId, String stream, String topic, Map<String, Object> message) {
        for (Sink sink : sinks) {
            try {
                sink.send(ruleId, stream, topic, message);
            } catch (RuntimeException e) {
                log.warn("The sink {} failed with an event of the rule {}: {}", sink.getClass().getSimpleName(), ruleId, e.getMessage());
            }
        }
    }

    @Override
    public void close() {
        for (Sink sink : sinks) sink.close();
    }
}
