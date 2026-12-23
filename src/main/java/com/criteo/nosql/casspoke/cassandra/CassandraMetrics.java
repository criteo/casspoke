package com.criteo.nosql.casspoke.cassandra;

import com.criteo.nosql.casspoke.discovery.Service;
import io.prometheus.client.Gauge;
import io.prometheus.client.Summary;
import com.datastax.oss.driver.api.core.metadata.Node;

import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

public class CassandraMetrics implements AutoCloseable
{
    // TODO: public for tests. It has to be improved
    public static final Gauge UP = Gauge.build()
            .name("cassandra_up")
            .help("Are the servers up?")
            .labelNames("cluster", "instance", "rack", "datacenter", "host_id")
            .create().register();

    // TODO: public for tests. It has to be improved
    public static final Summary LATENCY = Summary.build()
            .name("cassandra_latency")
            .help("latencies observed by instance and command")
            .labelNames("cluster", "instance", "rack", "command", "datacenter", "host_id")
            .maxAgeSeconds(5 * 60)
            .ageBuckets(5)
            .quantile(0.5, 0.05)
            .quantile(0.9, 0.01)
            .quantile(0.99, 0.001)
            .register();

    private final String clusterName;
    private final Set<NodeLabels> publishedNodes = new HashSet<>();

    public CassandraMetrics(final Service service) {
        this.clusterName = service.getClusterName();
    }

    public void updateAvailability(Map<Node, Boolean> availabilities) {
        final Set<NodeLabels> currentNodes = new HashSet<>();
        availabilities.forEach((host, availability) -> {
            final NodeLabels node = new NodeLabels(host);
            currentNodes.add(node);
            UP      .labels(node.forUp(clusterName))
                    .set(availability ? 1 : 0);
        });
        publishedNodes.addAll(currentNodes);
        removeNodesNotIn(currentNodes);
    }

    public void updateGetLatency(final Map<Node, Long> latencies)
    {
        latencies.forEach((host, latency) -> {
            final NodeLabels node = new NodeLabels(host);
            publishedNodes.add(node);
            LATENCY .labels(node.forLatency(clusterName, "get"))
                    .observe(latency);
        });
    }

    public void updateSetLatency(final Map<Node, Long> latencies)
    {
        latencies.forEach((host, latency) -> {
            final NodeLabels node = new NodeLabels(host);
            publishedNodes.add(node);
            LATENCY .labels(node.forLatency(clusterName, "set"))
                    .observe(latency);
        });
    }

    private void removeNodesNotIn(Set<NodeLabels> currentNodes) {
        publishedNodes.removeIf(node -> {
            if (currentNodes.contains(node)) {
                return false;
            }
            UP.remove(node.forUp(clusterName));
            LATENCY.remove(node.forLatency(clusterName, "get"));
            LATENCY.remove(node.forLatency(clusterName, "set"));
            return true;
        });
    }

    private void removeAllNodes() {
        removeNodesNotIn(Collections.emptySet());
    }

    public void close() {
        removeAllNodes();
    }
}
