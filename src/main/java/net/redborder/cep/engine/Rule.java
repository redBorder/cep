package net.redborder.cep.engine;

import net.redborder.cep.config.Config;
import net.redborder.cep.config.StreamConfig;

import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * A rule as the REST API receives it (the webui sends them from its correlation engine rules):
 *
 * <pre>
 * {"id": "12", "version": 1735000000,
 *  "input": ["rb_flow_post", "rb_event_post"],
 *  "output": {"outputStream": "rb_alarm"},
 *  "filters": {"sensor_name": "ips-1"},
 *  "executionPlan": "from rb_flow_post#window.time(1 min) ... insert into outputStream;"}
 * </pre>
 *
 * The execution plan uses the input topics as its streams: this class defines them (with the
 * attributes of the config file) and puts them in front of the plan, through the optional filters.
 */
public final class Rule {
    private static final Pattern ID = Pattern.compile("[A-Za-z0-9_.:-]{1,128}");
    private static final Pattern TOPIC = Pattern.compile("[A-Za-z0-9._-]{1,249}");
    private static final Pattern APP_NAME = Pattern.compile("@app\\s*:\\s*name", Pattern.CASE_INSENSITIVE);
    // The annotations of the app at the start of a plan: they must be the first thing of the app
    private static final Pattern APP_ANNOTATIONS = Pattern.compile(
            "\\A(\\s*@app\\s*:\\s*\\w+\\s*\\((?:[^()'\"]|'[^']*'|\"[^\"]*\")*\\))+", Pattern.CASE_INSENSITIVE);
    // Siddhi 3 called the standard deviation aggregator stddev, Siddhi 5 stdDev
    private static final Pattern STDDEV = Pattern.compile("\\bstddev\\s*\\(");
    static final int MAX_PLAN_LENGTH = 65536;

    private final String id;
    private final long version;
    private final List<String> input;
    private final Map<String, String> output;
    private final Map<String, String> filters;
    private final String executionPlan;
    private final boolean builtin;

    /** The prefix of the ids of the built-in rules (the files of rules_dir). */
    public static final String BUILTIN_PREFIX = "builtin:";

    public Rule(String id, long version, List<String> input, Map<String, String> output,
                Map<String, String> filters, String executionPlan) {
        this(id, version, input, output, filters, executionPlan, false);
    }

    private Rule(String id, long version, List<String> input, Map<String, String> output,
                 Map<String, String> filters, String executionPlan, boolean builtin) {
        this.builtin = builtin;
        this.id = id;
        this.version = version;
        this.input = List.copyOf(input);
        this.output = Collections.unmodifiableMap(new LinkedHashMap<>(output));
        this.filters = Collections.unmodifiableMap(new LinkedHashMap<>(filters));
        this.executionPlan = executionPlan;
    }

    /** Reads and checks the fields of a rule of the REST API. */
    @SuppressWarnings("unchecked")
    public static Rule fromMap(Map<String, Object> map) throws RuleException {
        if (map == null) throw new RuleException("the rule is empty");

        Object idObj = map.get("id");
        if (idObj == null) throw new RuleException("required field id not found");
        String id = idObj.toString();
        if (!ID.matcher(id).matches()) throw new RuleException("invalid rule id " + id);

        long version = 0;
        Object v = map.get("version");
        if (v instanceof Number) {
            version = ((Number) v).longValue();
        } else if (v != null) {
            try {
                version = Long.parseLong(v.toString());
            } catch (NumberFormatException e) {
                throw new RuleException("invalid type for field version");
            }
        }

        Object inputObj = map.get("input");
        if (!(inputObj instanceof List) || ((List<Object>) inputObj).isEmpty()) {
            throw new RuleException("required field input not found (a list of topics)");
        }
        List<String> input = new ArrayList<>();
        for (Object t : (List<Object>) inputObj) {
            if (!(t instanceof String)) throw new RuleException("invalid type for field input");
            if (!input.contains(t)) input.add((String) t);
        }

        Object outputObj = map.get("output");
        if (!(outputObj instanceof Map)) throw new RuleException("required field output not found (stream: topic)");
        Map<String, String> output = new LinkedHashMap<>();
        for (Map.Entry<Object, Object> e : ((Map<Object, Object>) outputObj).entrySet()) {
            String stream = String.valueOf(e.getKey());
            String topic = e.getValue() == null ? null : e.getValue().toString();
            if (!Config.IDENTIFIER.matcher(stream).matches()) throw new RuleException("invalid output stream " + stream);
            if (topic == null || !TOPIC.matcher(topic).matches()) throw new RuleException("invalid output topic " + topic);
            output.put(stream, topic);
        }

        Map<String, String> filters = new LinkedHashMap<>();
        Object filtersObj = map.get("filters");
        if (filtersObj instanceof Map) {
            for (Map.Entry<Object, Object> e : ((Map<Object, Object>) filtersObj).entrySet()) {
                String field = String.valueOf(e.getKey());
                String value = e.getValue() == null ? "" : e.getValue().toString();
                if (!Config.IDENTIFIER.matcher(field).matches()) throw new RuleException("invalid filter field " + field);
                // The value goes inside a SiddhiQL string literal
                if (value.matches("(?s).*['\"\\\\\\r\\n].*")) throw new RuleException("invalid filter value for " + field);
                filters.put(field, value);
            }
        } else if (filtersObj != null) {
            throw new RuleException("invalid type for field filters");
        }

        Object planObj = map.get("executionPlan");
        if (!(planObj instanceof String) || ((String) planObj).isBlank()) {
            throw new RuleException("required field executionPlan not found");
        }
        String plan = (String) planObj;
        if (plan.length() > MAX_PLAN_LENGTH) throw new RuleException("the execution plan is too long");
        if (id.startsWith(BUILTIN_PREFIX)) throw new RuleException("the ids " + BUILTIN_PREFIX + "* are for the built-in rules");

        return new Rule(id, version, input, output, filters, plan);
    }

    /**
     * A built-in rule: the Siddhi app of a file of rules_dir. Its input are the topics of the config
     * file that the plan uses, and its Detections stream (if any) goes to the detections topic.
     */
    public static Rule builtin(String name, String plan, Map<String, StreamConfig> streams, String detectionsTopic)
            throws RuleException {
        String id = BUILTIN_PREFIX + name;
        if (!ID.matcher(id).matches()) throw new RuleException("invalid built-in rule name " + name);
        if (plan.isBlank()) throw new RuleException("the built-in rule " + name + " is empty");
        if (plan.length() > MAX_PLAN_LENGTH) throw new RuleException("the built-in rule " + name + " is too long");
        // The topics named in the plan, not in its comments
        String code = COMMENTS.matcher(plan).replaceAll(" ");
        List<String> input = new ArrayList<>();
        for (String topic : streams.keySet()) {
            if (Pattern.compile("\\b" + Pattern.quote(topic) + "\\b").matcher(code).find()) input.add(topic);
        }
        if (input.isEmpty()) throw new RuleException("the built-in rule " + name + " uses no topic of the config file");
        Map<String, String> output = new LinkedHashMap<>();
        if (Pattern.compile("\\b" + DETECTIONS_STREAM + "\\b").matcher(code).find()) output.put(DETECTIONS_STREAM, detectionsTopic);
        return new Rule(id, 0, input, output, Map.of(), plan, true);
    }

    // The comments of SiddhiQL: -- to the end of the line, and /* to */
    private static final Pattern COMMENTS = Pattern.compile("--[^\\n]*|/\\*.*?\\*/", Pattern.DOTALL);

    /** The output stream of the detections: the engine adds rule_id and timestamp to its events. */
    public static final String DETECTIONS_STREAM = "Detections";

    /**
     * The definition of the Detections stream, added when a rule writes to it without defining it.
     * namespace_uuid and organization_uuid keep the tenant of the events: vortex opens the incident
     * in that namespace and sends the detection to rb_cep_post_<namespace>.
     */
    public static final String DETECTIONS_DEFINITION = "define stream " + DETECTIONS_STREAM
            + " (detection string, name string, severity string, src string, dst string, sensor_name string, "
            + "sensor_uuid string, namespace_uuid string, organization_uuid string, count long, "
            + "first_ts long, last_ts long, message string);";
    private static final Pattern DEFINES_DETECTIONS =
            Pattern.compile("define\\s+stream\\s+" + DETECTIONS_STREAM + "\\b");

    public Map<String, Object> toMap() {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("id", id);
        if (builtin) result.put("builtin", true);
        result.put("version", version);
        result.put("input", input);
        result.put("output", output);
        result.put("filters", filters);
        result.put("executionPlan", executionPlan);
        return result;
    }

    /** The name of the input stream of a topic, before the filters (raw_rb_flow_post). */
    static String rawStream(String topic) {
        return "raw_" + topic;
    }

    /**
     * The full Siddhi app of the rule: the definitions of its input topics, the execution plan and
     * the queries that send the events of each topic (through the filters) to its stream. SiddhiQL
     * wants every definition before the queries: the definitions of the plan follow ours, and our
     * queries go at the end.
     */
    public String siddhiApp(Map<String, StreamConfig> streams) throws RuleException {
        return build(streams).app;
    }

    private static final Pattern LINE = Pattern.compile("(Line: ?)(\\d+)");

    /**
     * The message of an error of Siddhi with the lines of the execution plan of the rule: Siddhi
     * counts the lines of the whole app, that has the definitions of the topics before the plan.
     */
    public String planMessage(String message, Map<String, StreamConfig> streams) {
        if (message == null) return null;
        int offset;
        try {
            offset = build(streams).planOffset;
        } catch (RuleException e) {
            return message;
        }
        Matcher m = LINE.matcher(message);
        StringBuilder sb = new StringBuilder();
        while (m.find()) {
            int line = Integer.parseInt(m.group(2)) - offset;
            m.appendReplacement(sb, Matcher.quoteReplacement(line >= 1 ? m.group(1) + line : m.group()));
        }
        m.appendTail(sb);
        return sb.toString();
    }

    private static final class App {
        final String app;
        final int planOffset;
        App(String app, int planOffset) { this.app = app; this.planOffset = planOffset; }
    }

    private static int lines(CharSequence s) {
        int n = 0;
        for (int i = 0; i < s.length(); i++) if (s.charAt(i) == '\n') n++;
        return n;
    }

    private App build(Map<String, StreamConfig> streams) throws RuleException {
        String plan = STDDEV.matcher(executionPlan).replaceAll("stdDev(");
        String annotations = "";
        // Lines of the plan before its first statement (annotations, blank lines)
        int dropped = 0;
        Matcher m = APP_ANNOTATIONS.matcher(plan);
        if (m.find()) {
            annotations = m.group().trim() + "\n";
            dropped += lines(plan.substring(0, m.end()));
            plan = plan.substring(m.end());
        }
        String stripped = plan.stripLeading();
        dropped += lines(plan.substring(0, plan.length() - stripped.length()));

        StringBuilder app = new StringBuilder(annotations);
        if (!APP_NAME.matcher(annotations).find()) {
            app.append("@app:name('cep_rule_").append(id.replaceAll("[^A-Za-z0-9_]", "_")).append("')\n");
        }
        StringBuilder queries = new StringBuilder();
        for (String topic : input) {
            StreamConfig stream = streams.get(topic);
            if (stream == null) throw new RuleException("no stream definition found for topic " + topic + " on rule " + id);
            app.append("define stream ").append(rawStream(topic)).append(" (").append(stream.attributeList()).append(");\n");
            app.append("define stream ").append(topic).append(" (").append(stream.attributeList()).append(");\n");

            queries.append("from ").append(rawStream(topic));
            if (!filters.isEmpty()) {
                StringJoiner conditions = new StringJoiner(" and ", "[", "]");
                for (Map.Entry<String, String> f : filters.entrySet()) {
                    if (!stream.getAttributes().containsKey(f.getKey())) {
                        throw new RuleException("the filter field " + f.getKey() + " is not an attribute of " + topic);
                    }
                    conditions.add(f.getKey() + " == '" + f.getValue() + "'");
                }
                queries.append(conditions);
            }
            queries.append(" select ").append(String.join(", ", stream.getAttributes().keySet()))
                   .append(" insert into ").append(topic).append(";\n");
        }
        if (output.containsKey(DETECTIONS_STREAM) && !DEFINES_DETECTIONS.matcher(plan).find()) {
            app.append(DETECTIONS_DEFINITION).append('\n');
        }
        int offset = lines(app) - dropped;
        app.append(plan.trim());
        if (!plan.trim().endsWith(";")) app.append(';');
        app.append('\n').append(queries);
        return new App(app.toString(), offset);
    }

    public String getId() { return id; }
    public long getVersion() { return version; }
    public List<String> getInput() { return input; }
    public Map<String, String> getOutput() { return output; }
    public Map<String, String> getFilters() { return filters; }
    public String getExecutionPlan() { return executionPlan; }
    public boolean isBuiltin() { return builtin; }
}
