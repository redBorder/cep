package net.redborder.cep.sinks;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Map;

/**
 * Logs the events. The syslog sink uses the logger of older versions
 * (net.redborder.cep.sinks.syslog.SyslogSink), which the log4j2.xml of the cookbook sends to syslog;
 * the console sink prints them.
 */
public class LogSink implements Sink {
    public static final String SYSLOG_LOGGER = "net.redborder.cep.sinks.syslog.SyslogSink";

    private final ObjectMapper mapper = new ObjectMapper();
    private final Logger logger;
    private final boolean console;

    private LogSink(Logger logger, boolean console) {
        this.logger = logger;
        this.console = console;
    }

    public static LogSink syslog() {
        return new LogSink(LogManager.getLogger(SYSLOG_LOGGER), false);
    }

    public static LogSink console() {
        return new LogSink(null, true);
    }

    @Override
    public void send(String ruleId, String stream, String topic, Map<String, Object> message) {
        String json;
        try {
            json = mapper.writeValueAsString(message);
        } catch (JsonProcessingException e) {
            json = String.valueOf(message);
        }
        if (console) {
            System.out.println("RULE: [" + ruleId + "] STREAM: [" + stream + "] ALERT: [" + json + "]");
        } else {
            logger.info("RULE: [{}] ALERT: [{}]", stream, json);
        }
    }

    @Override
    public void close() {
    }
}
