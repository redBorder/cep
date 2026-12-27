package net.redborder.cep.rest;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import net.redborder.cep.engine.Rule;
import net.redborder.cep.engine.RuleEngine;
import net.redborder.cep.engine.RuleException;
import net.redborder.cep.engine.RuleNotFoundException;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Supplier;

/**
 * The REST API of the rules, the same of older versions (the webui uses POST /v1/synchronize):
 *
 * <pre>
 * GET    {base}v1/              the running rules
 * POST   {base}v1/              add a rule (or replace it with a greater version)
 * POST   {base}v1/synchronize   make the running rules the given list
 * DELETE {base}v1/{id}          remove a rule
 * POST   {base}v1/validate      check that a rule compiles, without adding it (the id is optional)
 * GET    {base}v1/streams       the topics that the rules can read and their attributes
 * GET    {base}v1/stats         counters of the engine
 * </pre>
 *
 * Errors answer {"status": code, "message": "..."}: 400 invalid rule, 404 unknown rule.
 */
public class RestServer implements AutoCloseable {
    private static final Logger log = LogManager.getLogger(RestServer.class);
    static final int MAX_BODY = 8 * 1024 * 1024;

    private final ObjectMapper mapper = new ObjectMapper();
    private final RuleEngine engine;
    private final Supplier<Map<String, Object>> stats;
    private final String base;
    private final HttpServer server;
    private final ExecutorService executor = Executors.newFixedThreadPool(4);

    public RestServer(URI uri, RuleEngine engine, Supplier<Map<String, Object>> stats) throws IOException {
        this.engine = engine;
        this.stats = stats;
        String path = uri.getPath() == null || uri.getPath().isEmpty() ? "/" : uri.getPath();
        this.base = (path.endsWith("/") ? path : path + "/") + "v1";
        int port = uri.getPort() == -1 ? 8478 : uri.getPort();
        this.server = HttpServer.create(new InetSocketAddress(uri.getHost(), port), 0);
        this.server.createContext("/", this::handle);
        this.server.setExecutor(executor);
    }

    public void start() {
        server.start();
        log.info("REST API listening on {}:{}{}/", server.getAddress().getHostString(), server.getAddress().getPort(), base);
    }

    public int getPort() {
        return server.getAddress().getPort();
    }

    @SuppressWarnings("unchecked")
    private void handle(HttpExchange ex) throws IOException {
        try {
            String path = ex.getRequestURI().getPath();
            String method = ex.getRequestMethod();
            if (!path.equals(base) && !path.startsWith(base + "/")) {
                error(ex, 404, "not found");
                return;
            }
            String rest = path.substring(base.length());
            if (rest.startsWith("/")) rest = rest.substring(1);

            if (rest.isEmpty() && method.equals("GET")) {
                json(ex, 200, engine.list());
            } else if (rest.isEmpty() && method.equals("POST")) {
                Object body = read(ex);
                if (!(body instanceof Map)) throw new RuleException("couldn't parse json: a rule object was expected");
                engine.add(Rule.fromMap((Map<String, Object>) body));
                empty(ex);
            } else if (rest.equals("synchronize") && method.equals("POST")) {
                Object body = read(ex);
                if (!(body instanceof List)) throw new RuleException("couldn't parse json: a list of rules was expected");
                List<Rule> rules = new ArrayList<>();
                for (Object o : (List<Object>) body) {
                    rules.add(Rule.fromMap(o instanceof Map ? (Map<String, Object>) o : null));
                }
                engine.synchronize(rules);
                empty(ex);
            } else if (rest.equals("validate") && method.equals("POST")) {
                Object body = read(ex);
                if (!(body instanceof Map)) throw new RuleException("couldn't parse json: a rule object was expected");
                Map<String, Object> rule = new LinkedHashMap<>((Map<String, Object>) body);
                rule.putIfAbsent("id", "validate");
                engine.validate(Rule.fromMap(rule));
                json(ex, 200, Map.of("valid", true));
            } else if (rest.equals("streams") && method.equals("GET")) {
                json(ex, 200, engine.streams());
            } else if (rest.equals("stats") && method.equals("GET")) {
                json(ex, 200, stats.get());
            } else if (!rest.isEmpty() && !rest.contains("/") && method.equals("DELETE")) {
                engine.remove(URLDecoder.decode(rest, StandardCharsets.UTF_8));
                empty(ex);
            } else {
                error(ex, 405, "method not allowed");
            }
        } catch (RuleException e) {
            log.info("Invalid request {} {}: {}", ex.getRequestMethod(), ex.getRequestURI(), e.getMessage());
            error(ex, 400, e.getMessage());
        } catch (RuleNotFoundException e) {
            error(ex, 404, e.getMessage());
        } catch (RuntimeException e) {
            log.error("Error in {} {}", ex.getRequestMethod(), ex.getRequestURI(), e);
            error(ex, 500, e.getMessage());
        } finally {
            ex.close();
        }
    }

    private Object read(HttpExchange ex) throws IOException, RuleException {
        byte[] body;
        try (InputStream in = ex.getRequestBody()) {
            body = in.readNBytes(MAX_BODY + 1);
        }
        if (body.length > MAX_BODY) throw new RuleException("the request is too big");
        try {
            return mapper.readValue(body, Object.class);
        } catch (IOException e) {
            throw new RuleException("couldn't parse json");
        }
    }

    private void json(HttpExchange ex, int status, Object body) throws IOException {
        byte[] bytes = mapper.writeValueAsBytes(body);
        ex.getResponseHeaders().set("Content-Type", "application/json");
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = ex.getResponseBody()) {
            out.write(bytes);
        }
    }

    private void empty(HttpExchange ex) throws IOException {
        ex.sendResponseHeaders(200, -1);
    }

    private void error(HttpExchange ex, int status, String message) throws IOException {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("status", status);
        body.put("message", message);
        json(ex, status, body);
    }

    @Override
    public void close() {
        server.stop(1);
        executor.shutdownNow();
    }
}
