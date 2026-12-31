package cz.pdi;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.cep.CEP;
import org.apache.flink.cep.functions.PatternProcessFunction;
import org.apache.flink.cep.nfa.aftermatch.AfterMatchSkipStrategy;
import org.apache.flink.cep.pattern.conditions.SimpleCondition;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamStatementSet;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.Collector;

/**
 * The pattern "DNS query for a suspicious domain, then a connection to the returned IP" in FlinkCEP.
 *
 * <p>It reads the same view as the MATCH_RECOGNIZE variant, so the two differ only in the
 * pattern matching itself. Parameters: the file with tables, patterns (dns_tls, dns_conn).
 */
public final class DnsCepJob {
    private static final double THRESHOLD = 0.9;
    /** The state experiment changes the window length in minutes with the WINDOW environment variable. */
    private static final Duration WITHIN = Duration.ofMinutes(
            Long.parseLong(System.getenv().getOrDefault("WINDOW", "5")));

    static final TypeInformation<Row> ALERT = Types.ROW_NAMED(
            new String[] {"pattern", "engine", "client", "target", "port", "domain", "score", "start_ts", "end_ts"},
            Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.INT,
            Types.STRING, Types.DOUBLE, Types.DOUBLE, Types.DOUBLE);

    public static void main(String[] args) throws Exception {
        List<String> patterns = List.of(args).subList(1, args.length);
        if (patterns.isEmpty() || !List.of("dns_tls", "dns_conn").containsAll(patterns)) {
            throw new IllegalArgumentException("Vzory mohou být dns_tls a dns_conn, ne " + patterns);
        }
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        StreamTableEnvironment tables = StreamTableEnvironment.create(env);
        tables.getConfig().set("pipeline.name", "cep " + String.join(" ", patterns));
        runScript(tables, Files.readString(Path.of(args[0])));

        StreamStatementSet statements = tables.createStatementSet();
        for (String pattern : patterns) {
            DataStream<Row> events = tables.toDataStream(tables.from(pattern + "_events"));
            statements.add(tables.fromDataStream(detect(events, pattern)).insertInto("alerts"));
        }
        statements.execute();
    }

    static DataStream<Row> detect(DataStream<Row> events, String name) {
        org.apache.flink.cep.pattern.Pattern<Row, ?> pattern =
                org.apache.flink.cep.pattern.Pattern
                        .<Row>begin("dns", AfterMatchSkipStrategy.skipPastLastEvent())
                        .where(SimpleCondition.of(DnsCepJob::isSuspiciousQuery))
                        .followedBy("conn")
                        .where(SimpleCondition.of(e -> !"DNS".equals(e.getField("kind"))))
                        .within(WITHIN);
        return CEP
                .pattern(events.keyBy(e -> e.getField("client") + "|" + e.getField("server_ip")), pattern)
                .process(new ToAlert(name))
                .returns(ALERT);
    }

    private static boolean isSuspiciousQuery(Row event) {
        return "DNS".equals(event.getField("kind")) && event.<Double>getFieldAs("score") > THRESHOLD;
    }

    /** Runs the statements from a file; only the SQL client knows SET, so it is converted to configuration. */
    static void runScript(StreamTableEnvironment tables, String script) {
        Pattern set = Pattern.compile("SET\\s+'([^']+)'\\s*=\\s*'([^']*)'", Pattern.CASE_INSENSITIVE);
        for (String part : script.replaceAll("(?m)^\\s*--.*$", "").split(";")) {
            String statement = part.trim();
            Matcher setting = set.matcher(statement);
            if (setting.matches()) {
                tables.getConfig().set(setting.group(1), setting.group(2));
            } else if (!statement.isEmpty()) {
                tables.executeSql(statement);
            }
        }
    }

    private static final class ToAlert extends PatternProcessFunction<Row, Row> {
        private final String name;

        ToAlert(String name) {
            this.name = name;
        }

        @Override
        public void processMatch(Map<String, List<Row>> match, Context context, Collector<Row> out) {
            Row dns = match.get("dns").get(0);
            Row conn = match.get("conn").get(0);
            out.collect(Row.of(name, "cep", dns.getField("client"), dns.getField("server_ip"), null,
                    dns.getField("name"), dns.getField("score"), dns.getField("ts"), conn.getField("ts")));
        }
    }
}
