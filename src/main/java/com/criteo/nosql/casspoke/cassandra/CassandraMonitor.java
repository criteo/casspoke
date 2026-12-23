package com.criteo.nosql.casspoke.cassandra;

import com.criteo.nosql.casspoke.config.Config;
import com.criteo.nosql.casspoke.discovery.Service;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.CqlSessionBuilder;
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.auth.AuthProvider;
import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.config.DriverConfigLoader;
import com.datastax.oss.driver.api.core.config.DriverExecutionProfile;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.metadata.Node;
import com.datastax.oss.driver.api.core.uuid.Uuids;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.net.ssl.SSLContext;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.*;

public class CassandraMonitor implements AutoCloseable {
    private static final Logger logger = LoggerFactory.getLogger(CassandraMonitor.class);

    private static final String SYSTEM_TRACES_INSERT = "INSERT INTO system_traces.events (session_id, event_id, activity, source)" +
                                                       "VALUES (?, now(), 'casspoke set latency measure', '127.0.0.1' ) USING TTL 60 ;";

    private final Service service;
    private final WhiteLBPolicy lbPolicy;
    private final int timeoutInMs;
    private final CqlSession session;
    private final UUID sessionId = Uuids.random();
    private final BoundStatement setRequest;
    private final BoundStatement getRequest;

    private CassandraMonitor(final Service service, final CqlSession session, final WhiteLBPolicy lbPolicy, final int timeoutInMs,
                             final Optional<ProbeTable> probeTable) {
        this.service = service;
        this.session = session;
        this.lbPolicy = lbPolicy;
        this.timeoutInMs = timeoutInMs;
        probeTable.ifPresent(table -> table.ensureExists(session));
        final String insertStatement = probeTable.map(ProbeTable::insertStatement).orElse(SYSTEM_TRACES_INSERT);
        this.setRequest = this.session.prepare(insertStatement)
                .bind(this.sessionId)
                .setConsistencyLevel(DefaultConsistencyLevel.ONE);

        this.getRequest = this.session.prepare("SELECT * FROM system.local LIMIT 1")
                .bind()
                .setConsistencyLevel(DefaultConsistencyLevel.ONE);
    }

    public static Optional<CassandraMonitor> fromNodes(boolean useSsl,
                                                       final Service service,
                                                       Set<InetSocketAddress> endPoints,
                                                       int timeoutInMs,
                                                       Optional<AuthProvider> authProvider,
                                                       Optional<ProbeTable> probeTable) {
        if (endPoints.isEmpty()) {
            return Optional.empty();
        }

        CqlSession session = null;
        try {
            // Same settings as with driver 3.x. Driver 4.x has no min/max pool size
            // (1..2 in 3.x) nor pool timeout: the pool has a fixed size of 1.
            final DriverConfigLoader configLoader = DriverConfigLoader.programmaticBuilder()
                    .withInt(DefaultDriverOption.CONNECTION_POOL_LOCAL_SIZE, 1)
                    .withInt(DefaultDriverOption.CONNECTION_POOL_REMOTE_SIZE, 1)
                    .withDuration(DefaultDriverOption.HEARTBEAT_INTERVAL, Duration.ofSeconds(20))
                    .withClass(DefaultDriverOption.LOAD_BALANCING_POLICY_CLASS, WhiteLBPolicy.class)
                    .withDuration(DefaultDriverOption.CONNECTION_CONNECT_TIMEOUT, Duration.ofSeconds(30))
                    .withBoolean(DefaultDriverOption.SOCKET_TCP_NODELAY, true)
                    .withBoolean(DefaultDriverOption.SOCKET_KEEP_ALIVE, true)
                    .withDuration(DefaultDriverOption.REQUEST_TIMEOUT, Duration.ofMillis(timeoutInMs))
                    .withBoolean(DefaultDriverOption.SOCKET_REUSE_ADDRESS, true)
                    .build();

            final CqlSessionBuilder sessionBuilder = CqlSession.builder()
                    .addContactPoints(endPoints)
                    .withConfigLoader(configLoader);

            if (authProvider.isPresent()) {
                sessionBuilder.withAuthProvider(authProvider.get());
            }

            if (useSsl) {
                sessionBuilder.withSslContext(SSLContext.getDefault());
            }

            session = sessionBuilder.build();
            final WhiteLBPolicy lbPolicy = (WhiteLBPolicy) session.getContext()
                    .getLoadBalancingPolicy(DriverExecutionProfile.DEFAULT_NAME);
            return Optional.of(new CassandraMonitor(service, session, lbPolicy, timeoutInMs, probeTable));
        } catch (Exception e) {
            logger.error("Cannot create connection to cluster", e);
            // The session may be built while the monitor is not (creating the probe
            // table or preparing its statements failed): close it, or its pools keep reconnecting
            if (session != null) {
                try {
                    session.close();
                } catch (Exception closeError) {
                    logger.warn("Cannot close the session", closeError);
                }
            }
            return Optional.empty();
        }

    }

    public Map<Node, Boolean> collectAvailability() {

        final Map<Node, Boolean> availabilities = new HashMap<>();

        for (Node host : session.getMetadata().getNodes().values()) {
            final int connections = host.getOpenConnections();
            availabilities.put(host, connections > 0);
            logger.debug("%s connections=%d\n", host, connections);
        }

        return availabilities;
    }

    public Map<Node, Long> collectGetLatencies() {
        final Map<Node, Long> getLatencies = new HashMap<>();
        for (int count = session.getMetadata().getNodes().size(); count > 0; count--) {

            long duration = timeoutInMs;
            try {
                final long start = System.nanoTime();
                session.execute(getRequest);
                duration = System.nanoTime() - start;
            } catch (Exception e) {
                logger.error("Error while reading from {} ", lbPolicy.theLastTargetedHost.get(), e);
            }
            final Node host = lbPolicy.theLastTargetedHost.get();
            getLatencies.put(host, duration);
        }
        return getLatencies;
    }

    public Map<Node, Long> collectSetLatencies() {
        final Map<Node, Long> setLatencies = new HashMap<>();

        for (int count = session.getMetadata().getNodes().size(); count > 0; count--) {

            long duration = timeoutInMs;
            try {
                final long start = System.nanoTime();
                session.execute(this.setRequest);
                duration = System.nanoTime() - start;
            } catch (Exception e) {
                logger.error("Error while writing to {} ", lbPolicy.theLastTargetedHost.get(), e);
            }

            final Node host = lbPolicy.theLastTargetedHost.get();
            setLatencies.put(host, duration);
        }
        return setLatencies;
    }

    @Override
    public void close() {
        if (session != null) session.close();
    }

}
