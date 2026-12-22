package com.criteo.nosql.casspoke.cassandra;

import com.criteo.nosql.casspoke.discovery.Service;
import io.prometheus.client.Gauge;
import io.prometheus.client.Summary;
import com.datastax.oss.driver.api.core.metadata.Node;

import java.net.InetSocketAddress;
import java.util.Map;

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

    public CassandraMetrics(final Service service) {
        this.clusterName = service.getClusterName();
    }

    public void updateAvailability(Map<Node, Boolean> availabilities) {
        availabilities.forEach((host, availability) -> {
            UP      .labels(clusterName, address(host), host.getRack(), host.getDatacenter(), host.getHostId().toString())
                    .set(availability ? 1 : 0);
        });
    }

    public void updateGetLatency(final Map<Node, Long> latencies)
    {
        latencies.forEach((host, latency) -> {
            LATENCY .labels(clusterName, address(host), host.getRack(), "get", host.getDatacenter(), host.getHostId().toString())
                    .observe(latency);
        });
    }

    public void updateSetLatency(final Map<Node, Long> latencies)
    {
        latencies.forEach((host, latency) -> {
            LATENCY .labels(clusterName, address(host), host.getRack(), "set", host.getDatacenter(), host.getHostId().toString())
                    .observe(latency);
        });
    }

    // Same value as driver 3.x Host.getAddress(): the IP of the node's endpoint
    private static String address(Node host) {
        return ((InetSocketAddress) host.getEndPoint().resolve()).getAddress().getHostAddress();
    }

    public void close() {
        // FIXME we should remove only metrics with the label cluster=clustername
        clear();
    }

    public static void clear() {
        UP.clear();
        LATENCY.clear();
    }
}