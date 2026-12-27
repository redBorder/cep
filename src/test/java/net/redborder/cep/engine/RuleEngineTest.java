package net.redborder.cep.engine;

import com.fasterxml.jackson.databind.ObjectMapper;
import net.redborder.cep.TestStreams;
import net.redborder.cep.sinks.Sink;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.*;

@SuppressWarnings("unchecked")
class RuleEngineTest {
    /** Keeps the events of the sinks. */
    static class CaptureSink implements Sink {
        final List<Map<String, Object>> events = new CopyOnWriteArrayList<>();
        final List<String> topics = new CopyOnWriteArrayList<>();

        @Override
        public void send(String ruleId, String stream, String topic, Map<String, Object> message) {
            Map<String, Object> m = new LinkedHashMap<>(message);
            m.put("_rule", ruleId);
            events.add(m);
            topics.add(topic);
        }

        @Override
        public void close() { }
    }

    CaptureSink sink = new CaptureSink();
    RuleEngine engine;

    @TempDir
    Path dir;

    RuleEngine engine(Path state) {
        engine = new RuleEngine(TestStreams.streams(), sink, state);
        return engine;
    }

    @AfterEach
    void close() {
        if (engine != null) engine.close();
    }

    static Rule rule(String id, long version, List<String> input, String plan) throws RuleException {
        return Rule.fromMap(RuleTest.rule(id, version, input, plan));
    }

    static Map<String, Object> flow(String lan, String wan, int port, String sensor) {
        Map<String, Object> m = new HashMap<>();
        m.put("lan_ip", lan);
        m.put("wan_ip", wan);
        m.put("wan_l4_port", port);
        m.put("bytes", 100);
        m.put("sensor_name", sensor);
        m.put("timestamp", 1798370000L);
        return m;
    }

    static Map<String, Object> ips(String src, String dst, int sig) {
        Map<String, Object> m = new HashMap<>();
        m.put("src", src);
        m.put("dst", dst);
        m.put("sig_id", sig);
        m.put("priority", "high");
        m.put("timestamp", 1798370000L);
        return m;
    }

    static Map<String, Object> vault(String source, String status) {
        Map<String, Object> m = new HashMap<>();
        m.put("source", source);
        m.put("target", "root");
        m.put("status", status);
        m.put("sensor_name", "vault-1");
        m.put("timestamp", 1798370000L);
        return m;
    }

    @Test
    void runsTheJoinRulesOfTheWebui() throws Exception {
        // As create_basic_rule_2 of the webui builds them
        String plan = "from rb_flow_post[ lan_ip == '10.0.0.1' ]#window.time(1 min) as T join rb_event_post[src == '10.0.0.1']"
                + "#window.length(10) as I on T.lan_ip == I.src select T.lan_ip as ip,I.sig_id as sig insert into outputStream;";
        engine(null).add(rule("1", 1, List.of("rb_flow_post", "rb_event_post"), plan));
        engine.dispatch("rb_flow_post", flow("10.0.0.1", "8.8.8.8", 53, "f1"));
        engine.dispatch("rb_flow_post", flow("10.0.0.2", "8.8.8.8", 53, "f1"));
        engine.dispatch("rb_event_post", ips("10.0.0.1", "8.8.8.8", 2001));
        assertEquals(1, sink.events.size(), sink.events.toString());
        assertEquals("10.0.0.1", sink.events.get(0).get("ip"));
        assertEquals(2001, sink.events.get(0).get("sig"));
        assertEquals("rb_cep_test", sink.topics.get(0));
    }

    @Test
    void runsPatternRules() throws Exception {
        String plan = "partition with (source of rb_vault_post) begin "
                + "from every (e1=rb_vault_post[status == 'fail']<5:> -> e2=rb_vault_post[status == 'success']) within 5 min "
                + "select e2.source as src, e2.target as user insert into outputStream; end;";
        engine(null).add(rule("bf", 1, List.of("rb_vault_post"), plan));
        for (int i = 0; i < 3; i++) engine.dispatch("rb_vault_post", vault("10.7.7.7", "fail"));
        engine.dispatch("rb_vault_post", vault("10.7.7.7", "success"));
        for (int i = 0; i < 6; i++) engine.dispatch("rb_vault_post", vault("10.6.6.6", "fail"));
        engine.dispatch("rb_vault_post", vault("10.6.6.6", "success"));
        assertEquals(1, sink.events.size(), sink.events.toString());
        assertEquals("10.6.6.6", sink.events.get(0).get("src"));
    }

    @Test
    void runsRulesWithTheirOwnDefinitions() throws Exception {
        // A detection rule: its output stream is defined, and an inner stream joins two queries
        String plan = "@app:name('scan')\n"
                + "define stream Detections (detection string, src string, dst string, ports long);\n"
                + "from rb_flow_post#window.time(1 min) select lan_ip as src, wan_ip as dst, distinctCount(wan_l4_port) as ports "
                + "group by lan_ip, wan_ip having ports >= 3 output first every 10 min insert into PortScan;\n"
                + "from every s=PortScan -> e=rb_event_post[src == s.src and dst == s.dst] within 10 min "
                + "select 'scan_then_attack' as detection, e.src as src, e.dst as dst, s.ports as ports insert into Detections;";
        Map<String, Object> m = RuleTest.rule("scan", 1, List.of("rb_flow_post", "rb_event_post"), plan);
        m.put("output", Map.of("Detections", "rb_cep"));
        engine(null).add(Rule.fromMap(m));
        for (int port = 1; port <= 5; port++) engine.dispatch("rb_flow_post", flow("10.6.6.6", "10.1.1.1", port, "f1"));
        engine.dispatch("rb_event_post", ips("10.9.9.9", "10.1.1.1", 1));
        engine.dispatch("rb_event_post", ips("10.6.6.6", "10.1.1.1", 2));
        assertEquals(1, sink.events.size(), sink.events.toString());
        assertEquals("scan_then_attack", sink.events.get(0).get("detection"));
        assertEquals(3L, sink.events.get(0).get("ports"));
        assertEquals("rb_cep", sink.topics.get(0));
    }

    static final String DETECTIONS = "define stream Detections (detection string, severity string, src string, "
            + "namespace_uuid string, count long);\n";

    @Test
    void loadsTheBuiltinRules() throws Exception {
        Path rules = Files.createDirectories(dir.resolve("rules.d"));
        // Per namespace: the same private IP in two tenants is two sources
        Files.writeString(rules.resolve("bruteforce.siddhi"), DETECTIONS
                + "from rb_vault_post[status == 'fail'] select str:concat(ifThenElse(namespace_uuid is null, '', namespace_uuid), '|', "
                + "str:split(source, ':', 0)) as k, str:split(source, ':', 0) as ip, namespace_uuid insert into Fails;\n"
                + "partition with (k of Fails) begin from every e=Fails<3:3> select 'bruteforce' as detection, 'high' as severity, "
                + "e[0].ip as src, e[0].namespace_uuid as namespace_uuid, 3L as count insert into Detections; end;");
        Files.writeString(rules.resolve("broken.siddhi"), "from rb_nope select a insert into Detections;");
        Files.writeString(rules.resolve("notes.txt"), "not a rule");
        engine(dir.resolve("state.json")).loadBuiltinRules(rules, "rb_cep");
        assertEquals(Set.of("builtin:bruteforce"), ids());
        assertEquals(Set.of("builtin:broken"), ((Map<String, Object>) engine.stats().get("load_errors")).keySet());
        assertEquals(true, engine.list().get(0).get("builtin"));
        assertEquals(List.of("rb_vault_post"), engine.list().get(0).get("input"));

        for (int i = 0; i < 2; i++) engine.dispatch("rb_vault_post", vaultNs("10.0.0.5:4000", "ns-a"));
        for (int i = 0; i < 2; i++) engine.dispatch("rb_vault_post", vaultNs("10.0.0.5:4001", "ns-b"));
        assertTrue(sink.events.isEmpty(), sink.events.toString());
        engine.dispatch("rb_vault_post", vaultNs("10.0.0.5:4002", "ns-b"));
        assertEquals(1, sink.events.size(), sink.events.toString());
        Map<String, Object> d = sink.events.get(0);
        assertEquals("10.0.0.5", d.get("src"));
        assertEquals("ns-b", d.get("namespace_uuid"));
        assertEquals("builtin:bruteforce", d.get("rule_id"));
        assertTrue(((Long) d.get("timestamp")) > 1_700_000_000L, d.toString());
        assertEquals("rb_cep", sink.topics.get(0));

        // The REST API does not touch them, and they are not saved in the state file
        engine.synchronize(List.of(rule("1", 1, List.of("rb_flow_post"), "from rb_flow_post select lan_ip insert into outputStream;")));
        assertEquals(Set.of("builtin:bruteforce", "1"), ids());
        engine.synchronize(List.of());
        assertEquals(Set.of("builtin:bruteforce"), ids());
        assertThrows(RuleNotFoundException.class, () -> engine.remove("builtin:bruteforce"));
        assertThrows(RuleException.class, () -> Rule.fromMap(RuleTest.rule("builtin:x", 1, List.of("rb_flow_post"),
                "from rb_flow_post select lan_ip insert into outputStream;")));
        assertFalse(Files.readString(dir.resolve("state.json")).contains("builtin"));
        assertEquals(1L, engine.stats().get("builtin_rules"));
    }

    @Test
    void addsTheDetectionsDefinition() throws Exception {
        Path rules = Files.createDirectories(dir.resolve("rules.d"));
        Files.writeString(rules.resolve("silent.siddhi"), "-- not rb_flow_post, only rb_vault_post\n/* rb_loc_post */\n"
                + "from rb_vault_post[status == 'fail'] select 'fail' as detection, 'Failed login' as name, 'low' as severity, "
                + "source as src, target as dst, sensor_name, sensor_uuid, namespace_uuid, '' as organization_uuid, "
                + "1L as count, timestamp as first_ts, timestamp as last_ts, str:concat('from ', source) as message insert into Detections;");
        engine(dir.resolve("state.json")).loadBuiltinRules(rules, "rb_cep");
        assertEquals(Set.of("builtin:silent"), ids());
        assertEquals(List.of("rb_vault_post"), engine.list().get(0).get("input"));
        engine.dispatch("rb_vault_post", vaultNs("10.0.0.9", "ns-a"));
        assertEquals(1, sink.events.size(), sink.events.toString());
        Map<String, Object> d = sink.events.get(0);
        assertEquals("Failed login", d.get("name"));
        assertEquals("ns-a", d.get("namespace_uuid"));
        assertEquals("from 10.0.0.9", d.get("message"));
        // Siddhi has no null: the empty fields are left out of the detection
        assertFalse(d.containsKey("organization_uuid"), d.toString());
    }

    static Map<String, Object> vaultNs(String source, String ns) {
        Map<String, Object> m = vault(source, "fail");
        m.put("namespace_uuid", ns);
        return m;
    }

    @Test
    void runsAbsentPatternRules() throws Exception {
        String plan = "partition with (sensor_name of rb_monitor) begin "
                + "from every e1=rb_monitor -> not rb_monitor for 1 sec select e1.sensor_name as sensor insert into outputStream; end;";
        engine(null).add(rule("silent", 1, List.of("rb_monitor"), plan));
        Map<String, Object> m = new HashMap<>(Map.of("sensor_name", "s1", "monitor", "cpu", "timestamp", 1L));
        engine.dispatch("rb_monitor", m);
        Thread.sleep(2500);
        assertEquals(1, sink.events.size(), sink.events.toString());
        assertEquals("s1", sink.events.get(0).get("sensor"));
    }

    @Test
    void convertsTheTypesOfTheEvents() throws Exception {
        engine(null).add(rule("t", 1, List.of("rb_flow_post"),
                "from rb_flow_post[wan_l4_port > 1000] select lan_ip, wan_l4_port, bytes insert into outputStream;"));
        Map<String, Object> f = flow("10.0.0.1", "1.1.1.1", 0, "f1");
        f.put("wan_l4_port", "8080");     // a number as a string
        f.put("bytes", "not a number");   // null
        engine.dispatch("rb_flow_post", f);
        engine.dispatch("rb_flow_post", new HashMap<>(Map.of("lan_ip", "10.0.0.2"))); // no port: no match
        engine.dispatch("rb_unknown", f);
        assertEquals(1, sink.events.size(), sink.events.toString());
        assertEquals(8080, sink.events.get(0).get("wan_l4_port"));
        assertNull(sink.events.get(0).get("bytes"));
    }

    @Test
    void addKeepsGreaterVersions() throws Exception {
        String plan = "from rb_flow_post select lan_ip insert into outputStream;";
        engine(null).add(rule("1", 5, List.of("rb_flow_post"), plan));
        assertThrows(RuleException.class, () -> engine.add(rule("1", 5, List.of("rb_flow_post"), plan)));
        engine.add(rule("1", 6, List.of("rb_flow_post"), "from rb_flow_post select wan_ip insert into outputStream;"));
        assertEquals(1, engine.list().size());
        assertEquals(6L, engine.list().get(0).get("version"));
        engine.dispatch("rb_flow_post", flow("10.0.0.1", "1.1.1.1", 1, "f1"));
        assertEquals(List.of("wan_ip", "_rule"), List.copyOf(sink.events.get(0).keySet()));
    }

    @Test
    void synchronizeAddsReplacesKeepsAndRemoves() throws Exception {
        String a = "from rb_flow_post select lan_ip insert into outputStream;";
        List<Set<String>> topicChanges = new ArrayList<>();
        engine(null).setTopicsListener(topicChanges::add);
        engine.synchronize(List.of(rule("1", 1, List.of("rb_flow_post"), a), rule("2", 1, List.of("rb_event_post"),
                "from rb_event_post select src insert into outputStream;")));
        assertEquals(Set.of("rb_flow_post", "rb_event_post"), engine.topics());
        engine.synchronize(List.of(rule("1", 1, List.of("rb_flow_post"), a), rule("3", 1, List.of("rb_vault_post"),
                "from rb_vault_post select source insert into outputStream;")));
        assertEquals(Set.of("1", "3"), ids());
        assertEquals(Set.of("rb_flow_post", "rb_vault_post"), topicChanges.get(topicChanges.size() - 1));
        engine.synchronize(List.of());
        assertTrue(engine.list().isEmpty());
        assertEquals(Set.of(), topicChanges.get(topicChanges.size() - 1));
    }

    @Test
    void synchronizeChangesNothingWhenARuleIsInvalid() throws Exception {
        String a = "from rb_flow_post select lan_ip insert into outputStream;";
        engine(null).synchronize(List.of(rule("1", 1, List.of("rb_flow_post"), a)));
        assertThrows(RuleException.class, () -> engine.synchronize(List.of(
                rule("1", 2, List.of("rb_flow_post"), "from rb_flow_post select wan_ip insert into outputStream;"),
                rule("2", 1, List.of("rb_flow_post"), "this is not siddhi;"))));
        assertEquals(Set.of("1"), ids());
        assertEquals(1L, engine.list().get(0).get("version"));
        assertThrows(RuleException.class, () -> engine.synchronize(List.of(rule("1", 1, List.of("rb_flow_post"), a),
                rule("1", 2, List.of("rb_flow_post"), a))));
        // The old rule keeps working
        engine.dispatch("rb_flow_post", flow("10.0.0.1", "1.1.1.1", 1, "f1"));
        assertEquals("10.0.0.1", sink.events.get(0).get("lan_ip"));
    }

    @Test
    void rejectsRulesWhoseOutputIsNotInThePlan() throws Exception {
        Map<String, Object> m = RuleTest.rule("1", 1, List.of("rb_flow_post"), "from rb_flow_post select lan_ip insert into other;");
        assertThrows(RuleException.class, () -> engine(null).add(Rule.fromMap(m)));
        assertTrue(engine.list().isEmpty());
    }

    @Test
    void savesAndRestoresTheState() throws Exception {
        Path state = dir.resolve("state.json");
        engine(state).synchronize(List.of(rule("1", 3, List.of("rb_flow_post"), "from rb_flow_post select lan_ip insert into outputStream;")));
        assertTrue(Files.exists(state));
        engine.close();

        // A rule of an older version that is not valid any more is skipped, the others start
        List<Object> saved = new ObjectMapper().readValue(Files.readString(state), List.class);
        List<Object> withBad = new ArrayList<>(saved);
        withBad.add(RuleTest.rule("old", 1, List.of("rb_flow_post"), "from rb_flow_post#window.unknownWindow(1) select lan_ip insert into outputStream;"));
        Files.writeString(state, new ObjectMapper().writeValueAsString(withBad));

        engine(state).restore();
        assertEquals(Set.of("1"), ids());
        assertEquals(3L, engine.list().get(0).get("version"));
        Map<String, Object> errors = (Map<String, Object>) engine.stats().get("load_errors");
        assertEquals(Set.of("old"), errors.keySet());
        assertTrue(errors.get("old").toString().contains("unknownWindow"), errors.toString());
        engine.dispatch("rb_flow_post", flow("10.0.0.9", "1.1.1.1", 1, "f1"));
        assertEquals("10.0.0.9", sink.events.get(0).get("lan_ip"));

        // The webui sends the rules again: the error of the start is gone
        engine.synchronize(List.of(rule("1", 3, List.of("rb_flow_post"), "from rb_flow_post select lan_ip insert into outputStream;")));
        assertEquals(Map.of(), engine.stats().get("load_errors"));
    }

    @Test
    void theBuiltinRulesKeepTheState() throws Exception {
        // The service loads the built-in rules and then restores the state
        Path state = dir.resolve("state.json");
        Path rules = Files.createDirectories(dir.resolve("rules.d"));
        Files.writeString(rules.resolve("flows.siddhi"), DETECTIONS
                + "from rb_flow_post select 'flows' as detection, 'low' as severity, lan_ip as src, '' as namespace_uuid, 1L as count insert into Detections;");
        engine(state).synchronize(List.of(rule("1", 3, List.of("rb_flow_post"), "from rb_flow_post select lan_ip insert into outputStream;")));
        engine.close();

        engine(state).loadBuiltinRules(rules, "rb_cep");
        engine.restore();
        assertEquals(Set.of("builtin:flows", "1"), ids());
        engine.close();
        engine(state).restore();
        assertEquals(Set.of("1"), ids());
    }

    @Test
    void countsTheEvents() throws Exception {
        engine(null).add(rule("1", 1, List.of("rb_flow_post"), "from rb_flow_post select lan_ip insert into outputStream;"));
        engine.dispatch("rb_flow_post", flow("10.0.0.1", "1.1.1.1", 1, "f1"));
        engine.dispatch("rb_flow_post", flow("10.0.0.2", "1.1.1.1", 1, "f1"));
        Map<String, Object> stats = engine.stats();
        assertEquals(1, stats.get("rules"));
        assertEquals(Map.of("rb_flow_post", 2L), stats.get("events_in"));
        assertEquals(Map.of("1", 2L), stats.get("events_out"));
        long last = ((Map<String, Long>) stats.get("last_out")).get("1");
        assertTrue(Math.abs(System.currentTimeMillis() / 1000 - last) < 5, String.valueOf(last));
    }

    private Set<String> ids() {
        Set<String> ids = new TreeSet<>();
        for (Map<String, Object> r : engine.list()) ids.add((String) r.get("id"));
        return ids;
    }
}
