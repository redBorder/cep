package net.redborder.cep.rest;

import com.fasterxml.jackson.databind.ObjectMapper;
import net.redborder.cep.TestStreams;
import net.redborder.cep.engine.RuleEngine;
import net.redborder.cep.sinks.Sink;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class RestServerTest {
    final ObjectMapper mapper = new ObjectMapper();
    final HttpClient http = HttpClient.newHttpClient();
    RuleEngine engine;
    RestServer server;
    String base;

    @BeforeEach
    void start() throws Exception {
        Sink none = new Sink() {
            @Override public void send(String r, String s, String t, Map<String, Object> m) { }
            @Override public void close() { }
        };
        engine = new RuleEngine(TestStreams.streams(), none, null);
        server = new RestServer(URI.create("http://127.0.0.1:0/"), engine, engine::stats);
        server.start();
        base = "http://127.0.0.1:" + server.getPort() + "/v1/";
    }

    @AfterEach
    void stop() {
        server.close();
        engine.close();
    }

    HttpResponse<String> send(String method, String path, String body) throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create(base + path)).header("Content-Type", "application/json");
        b.method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body));
        return http.send(b.build(), HttpResponse.BodyHandlers.ofString());
    }

    static String rule(String id, long version) {
        return "{\"id\":\"" + id + "\",\"version\":" + version + ",\"input\":[\"rb_flow_post\"],"
                + "\"output\":{\"outputStream\":\"rb_cep_test\"},"
                + "\"executionPlan\":\"from rb_flow_post select lan_ip insert into outputStream;\"}";
    }

    @Test
    void validateDoesNotAddTheRule() throws Exception {
        String ok = "{\"input\":[\"rb_flow_post\"],\"output\":{\"Detections\":\"rb_cep\"},"
                + "\"executionPlan\":\"from rb_flow_post select 'test' as detection, 'Test' as name, 'low' as severity, "
                + "lan_ip as src, wan_ip as dst, '' as sensor_name, '' as sensor_uuid, '' as namespace_uuid, "
                + "'' as organization_uuid, 1L as count, 0L as first_ts, 0L as last_ts, '' as message insert into Detections;\"}";
        HttpResponse<String> valid = send("POST", "validate", ok);
        assertEquals(200, valid.statusCode(), valid.body());
        assertEquals(true, mapper.readValue(valid.body(), Map.class).get("valid"));
        assertEquals(0, mapper.readValue(send("GET", "", null).body(), List.class).size());

        HttpResponse<String> typo = send("POST", "validate", ok.replace("select 'test'", "selec 'test'"));
        assertEquals(400, typo.statusCode());
        String message = mapper.readValue(typo.body(), Map.class).get("message").toString();
        assertTrue(message.startsWith("invalid siddhi rule"), message);
        // The line of the execution plan, not the one of the whole app
        assertTrue(message.contains("Line: 1."), message);
        HttpResponse<String> second = send("POST", "validate", ok.replace("from rb_flow_post select", "-- a comment\\nfrom rb_flow_post selec"));
        assertTrue(mapper.readValue(second.body(), Map.class).get("message").toString().contains("Line: 2."), second.body());

        HttpResponse<String> topic = send("POST", "validate", ok.replace("[\"rb_flow_post\"]", "[\"rb_nothing\"]"));
        assertEquals(400, topic.statusCode());
    }

    @Test
    void streams() throws Exception {
        Map<String, Map<String, String>> streams = mapper.readValue(send("GET", "streams", null).body(), Map.class);
        assertEquals("string", streams.get("rb_flow_post").get("lan_ip"));
    }

    @Test
    void synchronizeListAndRemove() throws Exception {
        // What the webui sends (apply of correlation_engine_rules_controller)
        assertEquals(200, send("POST", "synchronize", "[" + rule("1", 10) + "," + rule("2", 10) + "]").statusCode());
        List<Object> list = mapper.readValue(send("GET", "", null).body(), List.class);
        assertEquals(2, list.size());
        assertEquals(200, send("DELETE", "2", null).statusCode());
        assertEquals(1, mapper.readValue(send("GET", "", null).body(), List.class).size());

        HttpResponse<String> missing = send("DELETE", "2", null);
        assertEquals(404, missing.statusCode());
        assertEquals(404, mapper.readValue(missing.body(), Map.class).get("status"));
    }

    @Test
    void addAndErrors() throws Exception {
        assertEquals(200, send("POST", "", rule("1", 1)).statusCode());
        HttpResponse<String> dup = send("POST", "", rule("1", 1));
        assertEquals(400, dup.statusCode());
        assertTrue(mapper.readValue(dup.body(), Map.class).get("message").toString().contains("already exists"));
        assertEquals(400, send("POST", "synchronize", "not json").statusCode());
        assertEquals(400, send("POST", "synchronize", "{}").statusCode());
        assertEquals(400, send("POST", "synchronize", "[{\"id\":\"x\"}]").statusCode());
        HttpResponse<String> invalid = send("POST", "synchronize", "[" + rule("9", 1).replace("select lan_ip", "select nope") + "]");
        assertEquals(400, invalid.statusCode());
        // Nothing changed
        assertEquals(1, mapper.readValue(send("GET", "", null).body(), List.class).size());
        assertEquals(405, send("PUT", "", "{}").statusCode());
        assertEquals(1, mapper.readValue(send("GET", "stats", null).body(), Map.class).get("rules"));
        HttpResponse<String> other = http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + server.getPort() + "/other")).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(404, other.statusCode());
    }
}
