package com.criteo.nosql.casspoke.cassandra;

import com.datastax.oss.driver.api.core.metadata.Node;

import java.net.InetSocketAddress;
import java.util.Objects;

/**
 * The labels identifying a node in the metrics. It is a copy, because the
 * driver changes the IP of a Node in place.
 */
final class NodeLabels {
    private final String address;
    private final String rack;
    private final String datacenter;
    private final String hostId;

    NodeLabels(Node host) {
        // Same value as driver 3.x Host.getAddress(): the IP of the node's endpoint
        this.address = ((InetSocketAddress) host.getEndPoint().resolve()).getAddress().getHostAddress();
        this.rack = host.getRack();
        this.datacenter = host.getDatacenter();
        this.hostId = host.getHostId().toString();
    }

    String[] forUp(String clusterName) {
        return new String[]{clusterName, address, rack, datacenter, hostId};
    }

    String[] forLatency(String clusterName, String command) {
        return new String[]{clusterName, address, rack, command, datacenter, hostId};
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof NodeLabels)) return false;

        final NodeLabels other = (NodeLabels) o;
        return address.equals(other.address)
                && rack.equals(other.rack)
                && datacenter.equals(other.datacenter)
                && hostId.equals(other.hostId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(address, rack, datacenter, hostId);
    }
}
