package com.criteo.nosql.casspoke.cassandra;

import com.datastax.oss.driver.api.core.metadata.Node;
import com.datastax.oss.driver.internal.core.metadata.DefaultEndPoint;
import io.prometheus.client.CollectorRegistry;

import java.net.InetSocketAddress;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Publishes the series of fake nodes, and checks them as Prometheus sees them.
 */
final class PublishedSeries {
    private static final String RACK = "rack";
    private static final String DATACENTER = "dc";

    static Node nodeAt(String ip) {
        final Node node = mock(Node.class);
        when(node.getHostId()).thenReturn(UUID.randomUUID());
        when(node.getRack()).thenReturn(RACK);
        when(node.getDatacenter()).thenReturn(DATACENTER);
        changeIp(node, ip);
        return node;
    }

    static void changeIp(Node node, String ip) {
        when(node.getEndPoint()).thenReturn(new DefaultEndPoint(new InetSocketAddress(ip, 9042)));
    }

    /** One measurement pass, where the cluster is made of these nodes. */
    static void publishPass(CassandraMetrics metrics, Node... nodes) {
        final Map<Node, Long> latencies = new HashMap<>();
        final Map<Node, Boolean> availabilities = new HashMap<>();
        for (Node node : nodes) {
            latencies.put(node, 1L);
            availabilities.put(node, true);
        }
        metrics.updateGetLatency(latencies);
        metrics.updateSetLatency(latencies);
        metrics.updateAvailability(availabilities);
    }

    static void assertPublished(String cluster, String ip, Node node, int passes) {
        assertEquals(Double.valueOf(1), up(cluster, ip, node));
        assertEquals(Double.valueOf(passes), latencyCount(cluster, ip, node, "get"));
        assertEquals(Double.valueOf(passes), latencyCount(cluster, ip, node, "set"));
    }

    static void assertNotPublished(String cluster, String ip, Node node) {
        assertNull(up(cluster, ip, node));
        assertNull(latencyCount(cluster, ip, node, "get"));
        assertNull(latencyCount(cluster, ip, node, "set"));
    }

    static Double up(String cluster, String ip, Node node) {
        return CollectorRegistry.defaultRegistry.getSampleValue("cassandra_up",
                new String[]{"cluster", "instance", "rack", "datacenter", "host_id"},
                new String[]{cluster, ip, RACK, DATACENTER, node.getHostId().toString()});
    }

    private static Double latencyCount(String cluster, String ip, Node node, String command) {
        return CollectorRegistry.defaultRegistry.getSampleValue("cassandra_latency_count",
                new String[]{"cluster", "instance", "rack", "command", "datacenter", "host_id"},
                new String[]{cluster, ip, RACK, command, DATACENTER, node.getHostId().toString()});
    }
}
