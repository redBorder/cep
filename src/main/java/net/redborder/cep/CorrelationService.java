package net.redborder.cep;

import net.redborder.cep.config.Config;
import net.redborder.cep.engine.RuleEngine;
import net.redborder.cep.kafka.KafkaLeader;
import net.redborder.cep.kafka.KafkaSource;
import net.redborder.cep.rest.RestServer;
import net.redborder.cep.sinks.Sinks;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.nio.file.Path;
import java.util.Map;

/** redborder CEP: Siddhi rules over the Kafka topics, managed with a REST API. */
public class CorrelationService {
    private static final Logger log = LogManager.getLogger(CorrelationService.class);
    public static final String DEFAULT_CONFIG_FILE = "/etc/redborder-cep/config.yml";
    private static volatile boolean stopping = false;
    private static final long STARTED_AT = System.currentTimeMillis() / 1000;

    public static void main(String[] args) throws Exception {
        Path configFile = Path.of(args.length >= 1 ? args[0] : DEFAULT_CONFIG_FILE);
        Config config = Config.load(configFile);
        log.info("Starting redborder-cep: {} streams, sinks {}, brokers {}", config.getStreams().size(),
                config.getSinks(), config.getKafkaBrokers());

        Sinks sinks = Sinks.fromNames(config.getSinks(), config.getKafkaBrokers());
        RuleEngine engine = new RuleEngine(config.getStreams(), sinks, config.getStateFile());
        KafkaSource source = new KafkaSource(config.getKafkaBrokers(), config.getKafkaGroupId(), engine);
        engine.loadBuiltinRules(config.getRulesDir(), config.getDetectionsTopic());
        engine.restore();
        engine.setTopicsListener(source::setTopics);
        source.start();
        // Only one engine of the cluster reads the events
        KafkaLeader leader = new KafkaLeader(config.getKafkaBrokers(), config.getKafkaGroupId(), source::setActive);
        leader.start();

        RestServer rest = new RestServer(config.getRestUri(), engine, () -> {
            Map<String, Object> stats = engine.stats();
            stats.put("invalid_events", source.getInvalidEvents());
            stats.put("active", source.isActive());
            stats.put("lag", source.getLag());
            String version = CorrelationService.class.getPackage().getImplementationVersion();
            stats.put("version", version == null ? "dev" : version);
            stats.put("started_at", STARTED_AT);
            Runtime runtime = Runtime.getRuntime();
            stats.put("heap_used_mb", (runtime.totalMemory() - runtime.freeMemory()) / (1024 * 1024));
            stats.put("heap_max_mb", runtime.maxMemory() / (1024 * 1024));
            return stats;
        });
        rest.start();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            stopping = true;
            log.info("Stopping redborder-cep");
            rest.close();
            leader.close();
            source.close();
            engine.close();
            sinks.close();
        }, "shutdown"));

        // Ends (and systemd restarts the service) if the Kafka source stops
        source.join();
        if (!stopping) {
            log.error("The Kafka source is not running, exiting");
            System.exit(1);
        }
    }
}
