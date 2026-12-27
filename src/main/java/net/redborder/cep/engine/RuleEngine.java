package net.redborder.cep.engine;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.siddhi.core.SiddhiAppRuntime;
import io.siddhi.core.SiddhiManager;
import io.siddhi.core.event.Event;
import io.siddhi.core.stream.input.InputHandler;
import io.siddhi.core.stream.output.StreamCallback;
import io.siddhi.query.api.definition.AbstractDefinition;
import io.siddhi.query.api.definition.Attribute;
import net.redborder.cep.config.StreamConfig;
import net.redborder.cep.sinks.Sink;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Runs the rules: one Siddhi app per rule. The events of the input topics are sent to the rules
 * that use them, and the events of their output streams go to the sinks.
 *
 * Adding, replacing and removing rules is atomic: the new apps are created and started first, and
 * the running ones are only replaced when all of them started.
 */
public class RuleEngine implements AutoCloseable {
    private static final Logger log = LogManager.getLogger(RuleEngine.class);

    private final SiddhiManager siddhiManager = new SiddhiManager();
    private final ObjectMapper mapper = new ObjectMapper();
    private final Map<String, StreamConfig> streams;
    private final Sink sink;
    private final Path stateFile;

    // The running rules: an immutable map, replaced on every change (read without locks)
    private volatile Map<String, RunningRule> rules = Map.of();
    // Called with the topics that the rules use after every change (the Kafka source subscribes to them)
    private volatile Consumer<Set<String>> topicsListener = t -> { };

    private final Map<String, AtomicLong> eventsIn = new ConcurrentHashMap<>();
    private final Map<String, AtomicLong> eventsOut = new ConcurrentHashMap<>();
    /** When each rule gave its last event (epoch seconds). */
    private final Map<String, AtomicLong> lastOut = new ConcurrentHashMap<>();
    /** The rules that could not start (built-in or of the state file): id or file, and the error. */
    private final Map<String, String> loadErrors = new ConcurrentHashMap<>();
    private final AtomicLong sendErrors = new AtomicLong();

    public RuleEngine(Map<String, StreamConfig> streams, Sink sink, Path stateFile) {
        this.streams = streams;
        this.sink = sink;
        this.stateFile = stateFile;
    }

    /** A rule and its Siddhi app. */
    private final class RunningRule {
        final Rule rule;
        final SiddhiAppRuntime runtime;
        final Map<String, InputHandler> handlers = new HashMap<>();

        RunningRule(Rule rule) throws RuleException {
            this.rule = rule;
            String app = rule.siddhiApp(streams);
            try {
                this.runtime = siddhiManager.createSiddhiAppRuntime(app);
            } catch (RuntimeException e) {
                throw new RuleException("invalid siddhi rule " + rule.getId() + ": " + rule.planMessage(rootMessage(e), streams), e);
            }
            try {
                for (Map.Entry<String, String> out : rule.getOutput().entrySet()) {
                    String stream = out.getKey(), topic = out.getValue();
                    AbstractDefinition definition = runtime.getStreamDefinitionMap().get(stream);
                    if (definition == null) {
                        throw new RuleException("the output stream " + stream + " is not in the execution plan of rule " + rule.getId());
                    }
                    List<Attribute> attributes = definition.getAttributeList();
                    String ruleId = rule.getId();
                    boolean detections = stream.equals(Rule.DETECTIONS_STREAM);
                    runtime.addCallback(stream, new StreamCallback() {
                        @Override
                        public void receive(Event[] events) {
                            for (Event event : events) {
                                Map<String, Object> message = new LinkedHashMap<>();
                                Object[] data = event.getData();
                                for (int i = 0; i < attributes.size() && i < data.length; i++) {
                                    message.put(attributes.get(i).getName(), data[i]);
                                }
                                if (detections) {
                                    // Siddhi has no null literal: the rules give '' for an unknown field
                                    message.values().removeIf(v -> v == null || "".equals(v));
                                    // The rule and the time of each detection (seconds, as the other events)
                                    message.put("rule_id", ruleId);
                                    if (message.get("timestamp") == null) message.put("timestamp", event.getTimestamp() / 1000);
                                }
                                eventsOut.computeIfAbsent(ruleId, k -> new AtomicLong()).incrementAndGet();
                                lastOut.computeIfAbsent(ruleId, k -> new AtomicLong()).set(System.currentTimeMillis() / 1000);
                                sink.send(ruleId, stream, topic, message);
                            }
                        }
                    });
                }
                for (String topic : rule.getInput()) {
                    handlers.put(topic, runtime.getInputHandler(Rule.rawStream(topic)));
                }
            } catch (RuleException | RuntimeException e) {
                runtime.shutdown();
                if (e instanceof RuleException) throw (RuleException) e;
                throw new RuleException("invalid siddhi rule " + rule.getId() + ": " + rule.planMessage(rootMessage(e), streams), e);
            }
        }

        void start() throws RuleException {
            try {
                runtime.start();
            } catch (RuntimeException e) {
                runtime.shutdown();
                throw new RuleException("the rule " + rule.getId() + " could not start: " + rootMessage(e), e);
            }
        }

        void stop() {
            try {
                runtime.shutdown();
            } catch (RuntimeException e) {
                log.warn("Error stopping the rule {}: {}", rule.getId(), e.getMessage());
            }
        }
    }

    /** Sends an event of a topic to the rules that use it. */
    public void dispatch(String topic, Map<String, Object> event) {
        StreamConfig stream = streams.get(topic);
        if (stream == null) return;
        eventsIn.computeIfAbsent(topic, k -> new AtomicLong()).incrementAndGet();
        Object[] data = null;
        for (RunningRule r : rules.values()) {
            InputHandler handler = r.handlers.get(topic);
            if (handler == null) continue;
            if (data == null) data = EventConverter.toData(event, stream);
            try {
                handler.send(data.clone());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException e) {
                // A rule that was just replaced or removed
                sendErrors.incrementAndGet();
                log.debug("Could not send an event of {} to the rule {}: {}", topic, r.rule.getId(), e.getMessage());
            }
        }
    }

    /** Adds a rule, or replaces it when its version is greater than the running one. */
    public void add(Rule rule) throws RuleException {
        if (rule.isBuiltin()) throw new RuleException("the built-in rules come from rules_dir");
        synchronized (this) {
            addRunning(rule, true);
        }
    }

    private void addRunning(Rule rule, boolean persist) throws RuleException {
        synchronized (this) {
            RunningRule present = rules.get(rule.getId());
            if (present != null && present.rule.getVersion() >= rule.getVersion()) {
                throw new RuleException("rule with id " + rule.getId() + " already exists with an equal or greater version");
            }
            RunningRule running = new RunningRule(rule);
            running.start();
            Map<String, RunningRule> next = new LinkedHashMap<>(rules);
            next.put(rule.getId(), running);
            swap(next, present == null ? List.of() : List.of(present), persist);
            log.info("Rule {} (version {}) added", rule.getId(), rule.getVersion());
        }
    }

    public void remove(String id) throws RuleNotFoundException {
        synchronized (this) {
            RunningRule present = rules.get(id);
            if (present == null) throw new RuleNotFoundException("rule with id " + id + " is not present");
            if (present.rule.isBuiltin()) throw new RuleNotFoundException("the built-in rule " + id + " can only be removed from rules_dir");
            Map<String, RunningRule> next = new LinkedHashMap<>(rules);
            next.remove(id);
            swap(next, List.of(present));
            log.info("Rule {} removed", id);
        }
    }

    /**
     * Makes the running rules the given ones: the rules that are not running are added, the ones with
     * a greater version replace the running ones, the others are kept, and the running rules that
     * are not in the list are removed. If any rule is invalid nothing changes.
     */
    public void synchronize(List<Rule> list) throws RuleException {
        synchronized (this) {
            Set<String> ids = new HashSet<>();
            for (Rule r : list) {
                if (!ids.add(r.getId())) throw new RuleException("rule with id " + r.getId() + " was specified twice");
            }
            Map<String, RunningRule> current = rules;
            List<RunningRule> started = new ArrayList<>();
            Map<String, RunningRule> next = new LinkedHashMap<>();
            // The built-in rules are not managed by the REST API: they stay
            for (RunningRule r : current.values()) {
                if (r.rule.isBuiltin()) next.put(r.rule.getId(), r);
            }
            try {
                for (Rule r : list) {
                    RunningRule present = current.get(r.getId());
                    if (present != null && present.rule.getVersion() >= r.getVersion()) {
                        next.put(r.getId(), present);
                    } else {
                        RunningRule running = new RunningRule(r);
                        running.start();
                        started.add(running);
                        next.put(r.getId(), running);
                    }
                }
            } catch (RuleException e) {
                for (RunningRule s : started) s.stop();
                throw e;
            }
            List<RunningRule> old = new ArrayList<>();
            for (RunningRule r : current.values()) {
                if (next.get(r.rule.getId()) != r) old.add(r);
            }
            swap(next, old);
            log.info("Rules synchronized: {} running, {} started, {} stopped", next.size(), started.size(), old.size());
            // The full list replaced the rules of the state file: their start errors are gone
            loadErrors.keySet().removeIf(k -> !k.startsWith("builtin:"));
        }
    }

    private void swap(Map<String, RunningRule> next, List<RunningRule> old) {
        swap(next, old, true);
    }

    private void swap(Map<String, RunningRule> next, List<RunningRule> old, boolean persist) {
        rules = Collections.unmodifiableMap(next);
        for (RunningRule r : old) r.stop();
        if (persist) save();
        topicsListener.accept(topics());
    }

    /**
     * Checks that a rule compiles (its topics, its execution plan and its output streams) without
     * starting it nor changing the running rules.
     */
    public void validate(Rule rule) throws RuleException {
        if (rule.isBuiltin()) throw new RuleException("the built-in rules come from rules_dir");
        new RunningRule(rule).runtime.shutdown();
    }

    /** The topics that the rules can read and their attributes: {topic: {attribute: type}}. */
    public Map<String, Map<String, String>> streams() {
        Map<String, Map<String, String>> result = new LinkedHashMap<>();
        for (StreamConfig stream : streams.values()) {
            Map<String, String> attributes = new LinkedHashMap<>();
            stream.getAttributes().forEach((name, type) -> attributes.put(name, type.name().toLowerCase()));
            result.put(stream.getTopic(), attributes);
        }
        return result;
    }

    public List<Map<String, Object>> list() {
        List<Map<String, Object>> result = new ArrayList<>();
        for (RunningRule r : rules.values()) result.add(r.rule.toMap());
        return result;
    }

    /**
     * Starts the built-in rules: one per *.siddhi file of the directory, in name order. A rule that
     * does not compile (a topic that is not in the config file, a typo) is logged and skipped.
     */
    public void loadBuiltinRules(Path dir, String detectionsTopic) {
        if (dir == null || !Files.isDirectory(dir)) return;
        List<Path> files;
        try (var stream = Files.list(dir)) {
            files = stream.filter(f -> f.getFileName().toString().endsWith(".siddhi")).sorted().toList();
        } catch (IOException e) {
            log.error("Could not list the built-in rules of {}: {}", dir, e.getMessage());
            return;
        }
        int loaded = 0;
        for (Path f : files) {
            String name = f.getFileName().toString().replaceAll("\\.siddhi$", "");
            try {
                // The built-in rules are not in the state file: they must not write it either, the
                // service loads them before it restores the state
                addRunning(Rule.builtin(name, Files.readString(f), streams, detectionsTopic), false);
                loaded++;
            } catch (IOException | RuleException e) {
                log.error("Could not load the built-in rule {}: {}", f, e.getMessage());
                loadErrors.put("builtin:" + name, String.valueOf(e.getMessage()));
            }
        }
        log.info("Loaded {} of {} built-in rules from {}", loaded, files.size(), dir);
    }

    /** The topics that the running rules use. */
    public Set<String> topics() {
        Set<String> topics = new TreeSet<>();
        for (RunningRule r : rules.values()) topics.addAll(r.rule.getInput());
        return topics;
    }

    public void setTopicsListener(Consumer<Set<String>> listener) {
        this.topicsListener = listener;
        listener.accept(topics());
    }

    public Map<String, Object> stats() {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("rules", rules.size());
        result.put("builtin_rules", rules.values().stream().filter(r -> r.rule.isBuiltin()).count());
        result.put("topics", topics());
        result.put("events_in", counters(eventsIn));
        result.put("events_out", counters(eventsOut));
        result.put("send_errors", sendErrors.get());
        result.put("last_out", counters(lastOut));
        result.put("load_errors", new TreeMap<>(loadErrors));
        return result;
    }

    private static Map<String, Long> counters(Map<String, AtomicLong> map) {
        Map<String, Long> result = new TreeMap<>();
        map.forEach((k, v) -> result.put(k, v.get()));
        return result;
    }

    /** Writes the running rules to the state file (through a temporary file in the same directory). */
    private void save() {
        if (stateFile == null) return;
        try {
            Path dir = stateFile.toAbsolutePath().getParent();
            Path tmp = Files.createTempFile(dir, ".state", ".json");
            List<Map<String, Object>> saved = new ArrayList<>();
            for (RunningRule r : rules.values()) if (!r.rule.isBuiltin()) saved.add(r.rule.toMap());
            Files.writeString(tmp, mapper.writeValueAsString(saved));
            Files.move(tmp, stateFile, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException | RuntimeException e) {
            log.error("Could not write the state file {}: {}", stateFile, e.getMessage());
        }
    }

    /**
     * Starts the rules of the state file. Each rule on its own: a rule that is no longer valid (one of
     * an older version, a topic no longer in the config file) is logged and skipped.
     */
    @SuppressWarnings("unchecked")
    public void restore() {
        if (stateFile == null || !Files.exists(stateFile)) return;
        List<Object> entries;
        try {
            entries = mapper.readValue(Files.readString(stateFile), List.class);
        } catch (IOException | RuntimeException e) {
            log.error("Could not read the state file {}: {}", stateFile, e.getMessage());
            return;
        }
        int restored = 0;
        for (Object entry : entries) {
            try {
                add(Rule.fromMap(entry instanceof Map ? (Map<String, Object>) entry : null));
                restored++;
            } catch (RuleException e) {
                log.error("Could not restore a rule of the state file: {}", e.getMessage());
                Object id = entry instanceof Map ? ((Map<String, Object>) entry).get("id") : null;
                loadErrors.put(String.valueOf(id), String.valueOf(e.getMessage()));
            }
        }
        log.info("Restored {} of {} rules from {}", restored, entries.size(), stateFile);
    }

    @Override
    public void close() {
        synchronized (this) {
            for (RunningRule r : rules.values()) r.stop();
            rules = Map.of();
        }
        siddhiManager.shutdown();
    }

    static String rootMessage(Throwable e) {
        Throwable t = e;
        while (t.getCause() != null && t.getCause() != t) t = t.getCause();
        String m = t.getMessage();
        return m == null ? t.getClass().getSimpleName() : m;
    }
}
