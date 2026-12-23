package com.criteo.nosql.casspoke.cassandra;

import com.criteo.nosql.casspoke.discovery.Service;
import com.datastax.oss.driver.api.core.metadata.Node;
import org.junit.After;
import org.junit.Test;

import java.util.Collections;

import static com.criteo.nosql.casspoke.cassandra.PublishedSeries.assertNotPublished;
import static com.criteo.nosql.casspoke.cassandra.PublishedSeries.assertPublished;
import static com.criteo.nosql.casspoke.cassandra.PublishedSeries.changeIp;
import static com.criteo.nosql.casspoke.cassandra.PublishedSeries.nodeAt;
import static com.criteo.nosql.casspoke.cassandra.PublishedSeries.publishPass;
import static com.criteo.nosql.casspoke.cassandra.PublishedSeries.up;
import static org.junit.Assert.assertEquals;

public class CassandraMetricsTest {
    private static final String CLUSTER_A = "cluster-a";
    private static final String CLUSTER_B = "cluster-b";
    private static final String IP_1 = "10.0.0.1";
    private static final String IP_2 = "10.0.0.2";
    private static final String NEW_IP = "10.0.0.3";

    private final CassandraMetrics clusterAMetrics = new CassandraMetrics(new Service(CLUSTER_A, Collections.emptyList()));
    private final CassandraMetrics clusterBMetrics = new CassandraMetrics(new Service(CLUSTER_B, Collections.emptyList()));
    private final Node node1 = nodeAt(IP_1);
    private final Node node2 = nodeAt(IP_2);

    @After
    public void removeSeries() {
        clusterAMetrics.close();
        clusterBMetrics.close();
    }

    @Test
    public void whenANodeIsAddedTheOthersKeepTheirSeries() {
        // Arrange
        publishPass(clusterAMetrics, node1);

        // Act
        publishPass(clusterAMetrics, node1, node2);

        // Assert
        assertPublished(CLUSTER_A, IP_1, node1, 2);
        assertPublished(CLUSTER_A, IP_2, node2, 1);
    }

    @Test
    public void whenANodeIsRemovedOnlyItsSeriesAreRemoved() {
        // Arrange
        publishPass(clusterAMetrics, node1, node2);

        // Act
        publishPass(clusterAMetrics, node1);

        // Assert
        assertPublished(CLUSTER_A, IP_1, node1, 2);
        assertNotPublished(CLUSTER_A, IP_2, node2);
    }

    @Test
    public void whenANodeChangesIpOnlyItsOldSeriesAreRemoved() {
        // Arrange
        publishPass(clusterAMetrics, node1, node2);

        // Act
        changeIp(node2, NEW_IP);
        publishPass(clusterAMetrics, node1, node2);

        // Assert
        assertPublished(CLUSTER_A, IP_1, node1, 2);
        assertNotPublished(CLUSTER_A, IP_2, node2);
        assertPublished(CLUSTER_A, NEW_IP, node2, 1);
    }

    @Test
    public void whenANodeChangesIpDuringAPassItsOldSeriesAreRemoved() {
        // Arrange
        clusterAMetrics.updateGetLatency(Collections.singletonMap(node1, 1L));

        // Act
        changeIp(node1, NEW_IP);
        clusterAMetrics.updateAvailability(Collections.singletonMap(node1, true));

        // Assert
        assertNotPublished(CLUSTER_A, IP_1, node1);
    }

    @Test
    public void whenANodeIsDownItsSeriesAreKept() {
        // Arrange
        publishPass(clusterAMetrics, node1);

        // Act
        clusterAMetrics.updateAvailability(Collections.singletonMap(node1, false));

        // Assert
        assertEquals(Double.valueOf(0), up(CLUSTER_A, IP_1, node1));
    }

    @Test
    public void whenAClusterHasNoNodeLeftAllItsSeriesAreRemoved() {
        // Arrange
        publishPass(clusterAMetrics, node1, node2);

        // Act
        publishPass(clusterAMetrics);

        // Assert
        assertNotPublished(CLUSTER_A, IP_1, node1);
        assertNotPublished(CLUSTER_A, IP_2, node2);
    }

    @Test
    public void whenTheNodesOfAClusterChangeTheOtherClustersKeepTheirSeries() {
        // Arrange
        publishPass(clusterAMetrics, node1);
        publishPass(clusterBMetrics, node1);

        // Act
        publishPass(clusterAMetrics, node2);

        // Assert
        assertNotPublished(CLUSTER_A, IP_1, node1);
        assertPublished(CLUSTER_B, IP_1, node1, 1);
    }

    @Test
    public void whenAClusterIsClosedTheOtherClustersKeepTheirSeries() {
        // Arrange
        publishPass(clusterAMetrics, node1, node2);
        publishPass(clusterBMetrics, node1);

        // Act
        clusterAMetrics.close();

        // Assert
        assertNotPublished(CLUSTER_A, IP_1, node1);
        assertNotPublished(CLUSTER_A, IP_2, node2);
        assertPublished(CLUSTER_B, IP_1, node1, 1);
    }
}
