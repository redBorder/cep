package net.redborder.cep.engine;

import net.redborder.cep.TestStreams;
import org.junit.jupiter.api.Test;

import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

class RuleTest {
    static Map<String, Object> rule(String id, long version, List<String> input, String plan) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("version", version);
        m.put("input", input);
        m.put("output", Map.of("outputStream", "rb_cep_test"));
        m.put("executionPlan", plan);
        return m;
    }

    @Test
    void readsTheRulesOfTheWebui() throws Exception {
        // The webui sends the id as a string and the version as updated_at.to_i
        Map<String, Object> m = rule("12", 1798370000L, List.of("rb_flow_post"), "from rb_flow_post select lan_ip insert into outputStream;");
        Rule r = Rule.fromMap(m);
        assertEquals("12", r.getId());
        assertEquals(1798370000L, r.getVersion());
        assertEquals(Map.of("outputStream", "rb_cep_test"), r.getOutput());
        // Integer versions (older state files) and a missing version
        m.put("version", 3);
        assertEquals(3, Rule.fromMap(m).getVersion());
        m.remove("version");
        assertEquals(0, Rule.fromMap(m).getVersion());
        assertEquals(Rule.fromMap(r.toMap()).toMap(), r.toMap());
    }

    @Test
    void rejectsInvalidFields() {
        String plan = "from rb_flow_post select lan_ip insert into outputStream;";
        assertThrows(RuleException.class, () -> Rule.fromMap(null));
        assertThrows(RuleException.class, () -> Rule.fromMap(rule("bad id!", 1, List.of("rb_flow_post"), plan)));
        assertThrows(RuleException.class, () -> Rule.fromMap(rule("1", 1, List.of(), plan)));
        assertThrows(RuleException.class, () -> Rule.fromMap(rule("1", 1, List.of("rb_flow_post"), " ")));
        Map<String, Object> m = rule("1", 1, List.of("rb_flow_post"), plan);
        m.put("output", Map.of("outputStream", "bad topic"));
        assertThrows(RuleException.class, () -> Rule.fromMap(m));
        m.put("output", Map.of("outputStream", "ok"));
        m.put("version", "x");
        assertThrows(RuleException.class, () -> Rule.fromMap(m));
    }

    @Test
    void filterValuesCannotLeaveTheirLiteral() {
        Map<String, Object> m = rule("1", 1, List.of("rb_flow_post"), "from rb_flow_post select lan_ip insert into outputStream;");
        for (String value : List.of("a' or '1'=='1", "a\"b", "a\\b", "a\nb")) {
            m.put("filters", Map.of("sensor_name", value));
            assertThrows(RuleException.class, () -> Rule.fromMap(m), value);
        }
    }

    @Test
    void buildsTheSiddhiApp() throws Exception {
        Map<String, Object> m = rule("7", 1, List.of("rb_flow_post", "rb_event_post"),
                "from rb_flow_post#window.length(10) select stddev(bytes) as sd insert into outputStream;");
        m.put("filters", Map.of("sensor_name", "ips-1"));
        String app = Rule.fromMap(m).siddhiApp(TestStreams.streams());
        assertTrue(app.startsWith("@app:name('cep_rule_7')"), app);
        assertTrue(app.contains("define stream raw_rb_flow_post (lan_ip string, wan_ip string, wan_l4_port int, bytes long, sensor_name string, timestamp long);"), app);
        assertTrue(app.contains("from raw_rb_event_post[sensor_name == 'ips-1'] select src, dst"), app);
        assertTrue(app.contains("define stream rb_flow_post (lan_ip string"), app);
        assertTrue(app.trim().endsWith("insert into rb_event_post;"), app);
        // The aggregator of Siddhi 3
        assertTrue(app.contains("stdDev(bytes)"), app);
    }

    @Test
    void theAnnotationsOfThePlanGoFirst() throws Exception {
        String app = Rule.fromMap(rule("8", 1, List.of("rb_flow_post"),
                "@app:name('mine') @app:description(\"a (rule)\")\ndefine stream Out (ip string);\n"
                + "from rb_flow_post select lan_ip as ip insert into Out;")).siddhiApp(TestStreams.streams());
        assertTrue(app.startsWith("@app:name('mine') @app:description(\"a (rule)\")\ndefine stream raw_rb_flow_post"), app);
        assertFalse(app.contains("cep_rule_8"), app);
        assertTrue(app.indexOf("define stream Out") < app.indexOf("from raw_rb_flow_post"), app);
    }

    @Test
    void unknownTopicsAndFilterFields() throws Exception {
        Rule unknown = Rule.fromMap(rule("1", 1, List.of("rb_nope"), "from rb_nope select a insert into outputStream;"));
        assertThrows(RuleException.class, () -> unknown.siddhiApp(TestStreams.streams()));
        Map<String, Object> m = rule("1", 1, List.of("rb_flow_post"), "from rb_flow_post select lan_ip insert into outputStream;");
        m.put("filters", Map.of("nope", "x"));
        Rule badFilter = Rule.fromMap(m);
        assertThrows(RuleException.class, () -> badFilter.siddhiApp(TestStreams.streams()));
    }
}
