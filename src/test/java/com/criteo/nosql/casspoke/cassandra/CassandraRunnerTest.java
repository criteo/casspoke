package com.criteo.nosql.casspoke.cassandra;

import com.criteo.nosql.casspoke.config.Config;
import com.criteo.nosql.casspoke.discovery.Service;
import com.datastax.oss.driver.api.core.metadata.Node;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.criteo.nosql.casspoke.cassandra.PublishedSeries.assertNotPublished;
import static com.criteo.nosql.casspoke.cassandra.PublishedSeries.assertPublished;
import static com.criteo.nosql.casspoke.cassandra.PublishedSeries.nodeAt;
import static com.criteo.nosql.casspoke.cassandra.PublishedSeries.publishPass;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * The runner never creates a monitor here: clusters are discovered without any
 * address, and nothing listens on UNREACHABLE. Tests that need a working
 * monitor use a fake one.
 */
public class CassandraRunnerTest {
    private static final Service CLUSTER_A = new Service("cluster-a", Collections.emptyList());
    private static final Service CLUSTER_B = new Service("cluster-b", Collections.emptyList());
    private static final Service CLUSTER_C = new Service("cluster-c", Collections.emptyList());
    private static final Set<InetSocketAddress> NO_ADDRESS = Collections.emptySet();
    private static final Set<InetSocketAddress> UNREACHABLE = Collections.singleton(new InetSocketAddress("127.0.0.1", 1));
    private static final String IP = "10.0.0.1";

    private final Map<Service, Set<InetSocketAddress>> discovered = new HashMap<>();
    private final Node node = nodeAt(IP);
    private CassandraRunner runner;

    @Before
    public void monitorClustersAAndB() throws IOException {
        final Config config = new ObjectMapper().readValue("{\"app\": {}}", Config.class);
        runner = new CassandraRunner(config, () -> new HashMap<>(discovered));
        discovered.put(CLUSTER_A, NO_ADDRESS);
        discovered.put(CLUSTER_B, NO_ADDRESS);
        runner.updateTopology();
        publishPass(runner.metrics.get(CLUSTER_A), node);
        publishPass(runner.metrics.get(CLUSTER_B), node);
    }

    @After
    public void closeRunner() {
        runner.close();
    }

    @Test
    public void whenAMonitorIsRebuiltItsClusterKeepsItsSeries() {
        // Arrange
        discovered.put(CLUSTER_A, UNREACHABLE);
        runner.updateTopology();
        givenWorkingMonitor(CLUSTER_A);

        // Act
        runner.poke();

        // Assert
        assertPublished("cluster-a", IP, node, 2);
    }

    @Test
    public void whenAClusterBecomesUnreachableOnlyItsSeriesAreRemoved() {
        // Arrange
        givenWorkingMonitor(CLUSTER_A);
        givenWorkingMonitor(CLUSTER_B);
        discovered.put(CLUSTER_A, UNREACHABLE);

        // Act
        runner.updateTopology();
        runner.poke();

        // Assert
        assertNotPublished("cluster-a", IP, node);
        assertPublished("cluster-b", IP, node, 2);
    }

    @Test
    public void whenAClusterIsRemovedOnlyItsSeriesAreRemoved() {
        // Arrange
        discovered.remove(CLUSTER_A);

        // Act
        runner.updateTopology();

        // Assert
        assertNotPublished("cluster-a", IP, node);
        assertPublished("cluster-b", IP, node, 1);
    }

    @Test
    public void whenAClusterIsAddedTheOthersKeepTheirSeries() {
        // Arrange
        discovered.put(CLUSTER_C, NO_ADDRESS);

        // Act
        runner.updateTopology();
        publishPass(runner.metrics.get(CLUSTER_C), node);

        // Assert
        assertPublished("cluster-a", IP, node, 1);
        assertPublished("cluster-b", IP, node, 1);
        assertPublished("cluster-c", IP, node, 1);
    }

    @Test
    public void whenAClusterReplacesAnotherTheRemainingOneKeepsItsSeries() {
        // Arrange
        discovered.remove(CLUSTER_A);
        discovered.put(CLUSTER_C, NO_ADDRESS);

        // Act
        runner.updateTopology();
        publishPass(runner.metrics.get(CLUSTER_C), node);

        // Assert
        assertNotPublished("cluster-a", IP, node);
        assertPublished("cluster-b", IP, node, 1);
        assertPublished("cluster-c", IP, node, 1);
    }

    @Test
    public void whenAClusterHasNoMonitorItsSeriesAreRemovedAtTheNextPass() {
        // Act
        runner.poke();

        // Assert
        assertNotPublished("cluster-a", IP, node);
    }

    private void givenWorkingMonitor(Service cluster) {
        final CassandraMonitor monitor = mock(CassandraMonitor.class);
        when(monitor.collectGetLatencies()).thenReturn(Collections.singletonMap(node, 1L));
        when(monitor.collectSetLatencies()).thenReturn(Collections.singletonMap(node, 1L));
        when(monitor.collectAvailability()).thenReturn(Collections.singletonMap(node, true));
        runner.monitors.put(cluster, Optional.of(monitor));
    }
}
