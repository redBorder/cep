# redborder Complex Event Processor

redborder CEP runs correlation rules over the events of the Kafka topics of redborder and sends
what they find to other topics. Its engine is [Siddhi](https://github.com/siddhi-io/siddhi) 5: the
rules are Siddhi apps (SiddhiQL), so they can join streams, use windows and aggregations, and
detect patterns, sequences and the absence of events.

## How it works

- The config file (`/etc/redborder-cep/config.yml`, written by the cookbook rb-cep) lists the
  topics that the rules can use and the attributes of their JSON events.
- The rules come through a REST API. The webui sends its correlation engine rules there.
- The service subscribes to the topics that the running rules use, and only to those. It reads
  from the latest offsets with the consumer group `kafka_group_id`. Only the active engine of the
  cluster reads (see Several managers).
- The events of the output streams of the rules go to the sinks: Kafka (the topic of the rule)
  and syslog.
- The running rules are saved in the state file and started again with the service.

The Kafka bridge is part of this service (kafka-clients 3.9). The Kafka connector of Siddhi
(siddhi-io-kafka) still uses the 0.10 client.

## Several managers

The state of the windows and patterns lives in each engine, and the events have no key: if
several engines read the same consumer group, each one sees part of the events of every host,
the rules with windows do not reach their thresholds and the others give one detection per
engine. So only one engine of the cluster reads the events:

- All the engines join the consumer group `{kafka_group_id}-leader` on the topic `rb_cep_leader`,
  of one partition (the engine creates it, with up to 3 replicas). The one that has the partition
  is the active engine and reads the topics of the rules. The others are on standby: they keep the
  same rules (the webui sends them to all the engines) and read nothing.
- When the active engine stops or does not answer for 10 s, Kafka gives the partition to another
  one, that reads from the end of the topics. The windows start empty there.
- `GET /v1/stats` says `"active": true` in the active engine.

`GET /v1/stats` also gives what the monitor page of the webui shows: `version`, `started_at`
(epoch seconds), `heap_used_mb` and `heap_max_mb`, `lag` (events left to read per topic in the
active engine: the group commits no offsets, so its lag in Kafka means nothing), `last_out` (when
each rule gave its last event) and `load_errors` (the rules that could not start: built-in ones,
and the ones of the state file until the webui sends the rules again).

## Rules

```json
{
  "id": "12",
  "version": 1798370000,
  "input": ["rb_flow_post", "rb_event_post"],
  "output": {"outputStream": "rb_cep"},
  "filters": {"sensor_name": "sensor-1"},
  "executionPlan": "from rb_flow_post#window.time(1 min) as T join rb_event_post#window.length(10) as I on T.lan_ip == I.src select T.lan_ip as ip, I.sig_id as sig insert into outputStream;"
}
```

- `input`: the topics of the rule. In the execution plan each topic is a stream with the same name
  and the attributes of the config file.
  A topic is read with the topics of its namespaces: vortex sends the events of a namespace to
  `<topic>_<namespace uuid>` and only the events without namespace to `<topic>`. Their events get
  the `namespace_uuid` of the topic if they do not have it. Not `<topic>_discard`. The topic of a
  new namespace is found within a minute.
  Only live events: the windows are on the clock of the engine, so the events kept in Kafka while
  the engine was stopped are not read (they would fall in one window). A partition starts at its
  end; one that the engine gets back in a rebalance goes on from where it was.
- `output`: output stream of the plan → topic.
- `filters` (optional): `attribute == value` conditions for every input topic.
- `version`: a rule only replaces a running one with the same id if its version is greater.

The aggregator `stddev` of Siddhi 3 is accepted as `stdDev`. The string functions of
siddhi-execution-string (`str:concat`, `str:split`, `str:regexp`...) are available.

## Built-in rules and detections

Every `*.siddhi` file of `rules_dir` is a rule (`builtin:<file name>`), loaded at start. Its input
are the topics of the config file that the plan names. A built-in rule is not saved in the state
file and the REST API cannot replace or remove it (`synchronize` keeps it). A file that does not
compile is logged and skipped.

A rule that writes to the `Detections` stream sends its detections to `detections_topic` (rb_cep),
where vortex opens the incidents (cep pipeline). If the plan does not define the stream, it gets
this one:

```
define stream Detections (detection string, name string, severity string, src string, dst string,
  sensor_name string, sensor_uuid string, namespace_uuid string, organization_uuid string,
  count long, first_ts long, last_ts long, message string);
```

The engine adds `rule_id` and `timestamp` and leaves out the empty fields (Siddhi has no null: a
rule gives `''`). Keep `namespace_uuid` of the events: the detection and its incident stay in that
namespace (rb_cep_post_<namespace uuid>).

## REST API

| Method and path | |
|---|---|
| `GET /v1/` | the running rules |
| `POST /v1/` | add a rule (or replace one with a greater version) |
| `POST /v1/synchronize` | make the running rules the given list. If any rule is invalid nothing changes |
| `DELETE /v1/{id}` | remove a rule |
| `POST /v1/validate` | check that a rule compiles (topics, execution plan, output streams) without adding it; `id` is optional. 200 `{"valid": true}` or 400 with the error |
| `GET /v1/streams` | the topics that the rules can read and their attributes: `{"rb_flow_post": {"lan_ip": "string", ...}}` |
| `GET /v1/stats` | rules, topics and event counters |

Errors answer `{"status": 400|404|500, "message": "..."}`.

## Config file

```yaml
rest_uri: http://10.0.0.1:8478/
state_file: /var/lib/redborder-cep/state.json
kafka_brokers: kafka.service:9092
kafka_group_id: redborder-cep
rules_dir: /etc/redborder-cep/rules.d
detections_topic: rb_cep
sinks:
  - name: kafka
  - name: syslog
streams:
  rb_flow_post:
    attributes:
      lan_ip: string
      wan_l4_port: int
      bytes: long
```

The keys of older versions are accepted: the brokers in the properties of the kafka sink, and the
sources (`zk_connect`), the parsers and the classes of the sinks, which are ignored.

## Build

```
mvn package    # target/cep-<version>-selfcontained.jar, Java 17
make rpm
```

## License

[AGPL v3](http://www.gnu.org/licenses/agpl-3.0.html)
