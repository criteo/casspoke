package com.criteo.nosql.casspoke.cassandra;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.metadata.schema.KeyspaceMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.Optional;

/**
 * Table written by the set latency probe, used instead of system_traces.events
 * that only superusers can access from Cassandra 5.
 */
public class ProbeTable {
    private static final Logger logger = LoggerFactory.getLogger(ProbeTable.class);

    static final String KEYSPACE_KEY = "keyspace";
    static final String TABLE_KEY = "table";
    static final String DEFAULT_TABLE = "monitoring";
    static final String REPLICATION_FACTOR_KEY = "replicationFactor";
    static final int DEFAULT_REPLICATION_FACTOR = 3;

    private static final int WRITE_TTL_IN_SEC = 60;
    private static final int GC_GRACE_IN_SEC = 3600;
    private static final int COMPACTION_WINDOW_IN_HOURS = 1;

    private final String keyspace;
    private final String table;
    private final int replicationFactor;

    ProbeTable(String keyspace, String table, int replicationFactor) {
        this.keyspace = keyspace;
        this.table = table;
        this.replicationFactor = replicationFactor;
    }

    public static Optional<ProbeTable> fromAppConfig(Map<String, String> appConfig) {
        final String keyspace = appConfig.get(KEYSPACE_KEY);
        if (keyspace == null) {
            if (appConfig.containsKey(TABLE_KEY)) {
                throw new IllegalArgumentException("'" + TABLE_KEY + "' is set without '" + KEYSPACE_KEY + "'");
            }
            return Optional.empty();
        }
        final String table = appConfig.getOrDefault(TABLE_KEY, DEFAULT_TABLE);
        final int replicationFactor = Integer.parseInt(
                appConfig.getOrDefault(REPLICATION_FACTOR_KEY, String.valueOf(DEFAULT_REPLICATION_FACTOR)));
        return Optional.of(new ProbeTable(keyspace, table, replicationFactor));
    }

    /**
     * Creation is skipped when the schema already exists, so a user with only
     * the MODIFY permission works once an admin has created the table: Cassandra
     * checks the CREATE permission even for an IF NOT EXISTS statement.
     */
    public void ensureExists(CqlSession session) {
        final Optional<KeyspaceMetadata> keyspaceMetadata = session.getMetadata().getKeyspace(keyspace);
        if (!keyspaceMetadata.isPresent()) {
            createSchema(session, createKeyspaceStatement());
        }
        if (!keyspaceMetadata.flatMap(ks -> ks.getTable(table)).isPresent()) {
            createSchema(session, createTableStatement());
        }
    }

    private static void createSchema(CqlSession session, String statement) {
        logger.info("Creating the probe schema: {}", statement);
        session.execute(statement);
    }

    String createKeyspaceStatement() {
        return String.format("CREATE KEYSPACE IF NOT EXISTS %s"
                        + " WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': %d}",
                keyspace, replicationFactor);
    }

    String createTableStatement() {
        return String.format("CREATE TABLE IF NOT EXISTS %s.%s (session_id uuid, event_id timeuuid, PRIMARY KEY (session_id, event_id))"
                        + " WITH default_time_to_live = %d"
                        + " AND gc_grace_seconds = %d"
                        + " AND compaction = {'class': 'TimeWindowCompactionStrategy', 'compaction_window_unit': 'HOURS', 'compaction_window_size': %d}",
                keyspace, table, WRITE_TTL_IN_SEC, GC_GRACE_IN_SEC, COMPACTION_WINDOW_IN_HOURS);
    }

    // The TTL is repeated here for tables created beforehand without a default one
    public String insertStatement() {
        return String.format("INSERT INTO %s.%s (session_id, event_id) VALUES (?, now()) USING TTL %d",
                keyspace, table, WRITE_TTL_IN_SEC);
    }

    @Override
    public String toString() {
        return keyspace + "." + table;
    }
}
