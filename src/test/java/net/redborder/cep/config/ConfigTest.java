package net.redborder.cep.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import io.siddhi.query.api.definition.Attribute;
import net.redborder.cep.TestStreams;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class ConfigTest {
    private Config parse(String yaml) throws Exception {
        return Config.fromMap(new ObjectMapper(new YAMLFactory()).readValue(yaml, Map.class));
    }

    @Test
    void readsTheConfigFileOfTheCookbook() throws Exception {
        Config c = parse(TestStreams.YAML);
        // The brokers of the kafka sink of older files; the zk_connect of the source is ignored
        assertEquals("kafka.service:9092", c.getKafkaBrokers());
        assertEquals(List.of("syslog", "kafka"), c.getSinks());
        assertEquals("redborder-cep", c.getKafkaGroupId());
        assertEquals(List.of("rb_flow_post", "rb_event_post", "rb_vault_post", "rb_monitor"), List.copyOf(c.getStreams().keySet()));
        StreamConfig flow = c.getStreams().get("rb_flow_post");
        assertEquals(Attribute.Type.INT, flow.getAttributes().get("wan_l4_port"));
        assertEquals(Attribute.Type.LONG, flow.getAttributes().get("bytes"));
        // classification is twice in the template of the cookbook: one attribute
        assertEquals(1, c.getStreams().get("rb_event_post").getAttributes().keySet().stream().filter("classification"::equals).count());
        assertEquals("/tmp/state.json", c.getStateFile().toString());
        assertEquals("/etc/redborder-cep/rules.d", c.getRulesDir().toString());
        assertEquals("rb_cep", c.getDetectionsTopic());
    }

    @Test
    void newKeysWinAndDefaults() throws Exception {
        Config c = parse("kafka_brokers: b1:9092,b2:9092\nkafka_group_id: g1\nsinks:\n  - name: kafka\n    properties:\n      kafka_brokers: other:9092\n");
        assertEquals("b1:9092,b2:9092", c.getKafkaBrokers());
        assertEquals("g1", c.getKafkaGroupId());
        assertTrue(c.getStreams().isEmpty());
        Config d = parse("{}");
        assertEquals(Config.DEFAULT_BROKERS, d.getKafkaBrokers());
        assertEquals(List.of("kafka"), d.getSinks());
        assertNull(d.getStateFile());
        assertEquals(8478, d.getRestUri().getPort());
    }

    @Test
    void skipsInvalidNamesAndTypes() throws Exception {
        Config c = parse("streams:\n  rb-bad-topic:\n    attributes:\n      a: string\n  rb_ok:\n    attributes:\n"
                + "      good: double\n      bad-name: string\n      weird: date\n  rb_empty:\n    attributes: {}\n");
        assertEquals(List.of("rb_ok"), List.copyOf(c.getStreams().keySet()));
        assertEquals(Map.of("good", Attribute.Type.DOUBLE), c.getStreams().get("rb_ok").getAttributes());
    }
}
