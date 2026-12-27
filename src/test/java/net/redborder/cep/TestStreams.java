package net.redborder.cep;

import net.redborder.cep.config.Config;
import net.redborder.cep.config.StreamConfig;

import java.util.Map;

/** The streams of the tests: a part of the ones that the cookbook writes. */
public final class TestStreams {
    private TestStreams() { }

    public static final String YAML = String.join("\n",
            "rest_uri: http://127.0.0.1:0/",
            "rules_dir: /etc/redborder-cep/rules.d",
            "state_file: /tmp/state.json",
            "sources:",
            "  - name: kafka",
            "    class: net.redborder.cep.sources.kafka.KafkaSource",
            "    properties:",
            "      zk_connect: \"zookeeper.service:2181\"",
            "sinks:",
            "  - name: syslog",
            "    class: net.redborder.cep.sinks.syslog.SyslogSink",
            "  - name: kafka",
            "    class: net.redborder.cep.sinks.kafka.KafkaSink",
            "    properties:",
            "      kafka_brokers: \"kafka.service:9092\"",
            "parsers:",
            "  json: net.redborder.cep.sources.parsers.JsonParser",
            "streams:",
            "  rb_flow_post:",
            "    source: kafka",
            "    parser: json",
            "    attributes:",
            "      lan_ip: string",
            "      wan_ip: string",
            "      wan_l4_port: int",
            "      bytes: long",
            "      sensor_name: string",
            "      timestamp: long",
            "  rb_event_post:",
            "    source: kafka",
            "    parser: json",
            "    attributes:",
            "      src: string",
            "      dst: string",
            "      sig_id: int",
            "      priority: string",
            "      classification: string",
            "      sensor_name: string",
            "      classification: string",
            "      timestamp: long",
            "  rb_vault_post:",
            "    source: kafka",
            "    parser: json",
            "    attributes:",
            "      source: string",
            "      target: string",
            "      status: string",
            "      namespace_uuid: string",
            "      sensor_uuid: string",
            "      sensor_name: string",
            "      timestamp: long",
            "  rb_monitor:",
            "    source: kafka",
            "    parser: json",
            "    attributes:",
            "      sensor_name: string",
            "      monitor: string",
            "      value: string",
            "      timestamp: long",
            "");

    public static Map<String, StreamConfig> streams() {
        try {
            com.fasterxml.jackson.databind.ObjectMapper yaml =
                    new com.fasterxml.jackson.databind.ObjectMapper(new com.fasterxml.jackson.dataformat.yaml.YAMLFactory());
            return Config.fromMap(yaml.readValue(YAML, Map.class)).getStreams();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
