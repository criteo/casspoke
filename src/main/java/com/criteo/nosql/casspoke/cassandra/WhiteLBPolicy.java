package com.criteo.nosql.casspoke.cassandra;

import com.datastax.oss.driver.api.core.context.DriverContext;
import com.datastax.oss.driver.api.core.loadbalancing.LoadBalancingPolicy;
import com.datastax.oss.driver.api.core.loadbalancing.NodeDistance;
import com.datastax.oss.driver.api.core.metadata.EndPoint;
import com.datastax.oss.driver.api.core.metadata.Node;
import com.datastax.oss.driver.api.core.session.Request;
import com.datastax.oss.driver.api.core.session.Session;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;


/**
 * A 'white-box' load balancing policy that allows clients to know/control
 * which server host will execute the given query.
 * <p/>
 * This policy queries nodes in a round-robin fashion. For a given query,
 * the plan try only one host: if it fails, the query fails immediately.
 * <p/>
 * This policy is not datacenter aware and will include every known
 * Cassandra host in its round robin algorithm.
 */
public class WhiteLBPolicy implements LoadBalancingPolicy {

    private static final Logger logger = LoggerFactory.getLogger(WhiteLBPolicy.class);

    // TODO: It is clearly NOT thread safe !!!
    public final AtomicReference<Node> theLastTargetedHost = new AtomicReference<>();

    private final List<Node> liveHosts = new ArrayList<>();
    private final AtomicInteger index = new AtomicInteger();
    // Last known address of each node. Driver 4.x keeps the same Node when its
    // IP changes (it is keyed by host_id) and never calls onRemove for it.
    private final Map<Node, EndPoint> endPoints = new HashMap<>();
    // volatile: set by the main thread after the session is built, read by the
    // driver admin thread in onUp/onRemove. Without it, the admin thread may
    // never see the callback and would silently skip clearing the metrics.
    private volatile Consumer<Node> onHostRemoved;
    // volatile: set in init and read in onAdd, which takes no lock, both
    // called by driver admin threads.
    private volatile DistanceReporter distanceReporter;

    /**
     * Creates a load balancing policy that picks host to query in a round robin
     * fashion (on all the hosts of the Cassandra cluster).
     * <p/>
     * Driver 4.x instantiates the policy itself, by reflection, with this
     * signature. The removal callback is set afterwards with
     * {@link #setOnHostRemoved(Consumer)}.
     */
    public WhiteLBPolicy(DriverContext context, String profileName) {
    }

    public void setOnHostRemoved(Consumer<Node> onHostRemoved) {
        this.onHostRemoved = onHostRemoved;
    }

    /**
     * This policy consider all nodes as local: driver 4.x has no distance()
     * method, the distance is reported for each node instead.
     */
    @Override
    synchronized public void init(Map<UUID, Node> nodes, DistanceReporter distanceReporter) {
        this.distanceReporter = distanceReporter;
        for (Node node : nodes.values()) {
            distanceReporter.setDistance(node, NodeDistance.LOCAL);
            endPoints.put(node, node.getEndPoint());
        }
        this.liveHosts.addAll(nodes.values());
        this.index.set(0);
    }

    /**
     * Returns the host to use for a new query.
     * <p/>
     * The returned plan will try one known host of the cluster. Upon each
     * call to this method, the {@code i}th host of the plans returned will cycle
     * over all the hosts of the cluster in a round-robin fashion.
     *
     * @param request the query for which to build the plan.
     * @param session the session that is executing the request.
     * @return a new query plan, i.e. a queue indicating which host to
     * try first for querying, which one to use as failover, etc...
     */
    @Override
    synchronized public Queue<Node> newQueryPlan(Request request, Session session) {

        final int startIdx = index.getAndIncrement();
        // Overflow protection
        if (startIdx > Integer.MAX_VALUE - 10000)
            index.set(0);

        final Node host = liveHosts.get(startIdx % liveHosts.size());
        theLastTargetedHost.set(host); // TODO: not thread safe !!!
        return new ArrayDeque<>(Collections.singleton(host));
    }

    /**
     * A node that comes back up with another address is handled like a removal
     * of its old address, as driver 3.x did (it removed the old host).
     */
    @Override
    public void onUp(Node host) {
        final EndPoint previous;
        synchronized (this) {
            if (!liveHosts.contains(host)) {
                liveHosts.add(host);
            }
            previous = endPoints.put(host, host.getEndPoint());
        }
        if (previous != null && !previous.equals(host.getEndPoint())) {
            logger.info("Node {} changed address from {} to {}", host.getHostId(), previous, host.getEndPoint());
            notifyRemoved(host);
        }
    }

    @Override
    synchronized public void onDown(Node host) {
        liveHosts.remove(host);
    }

    @Override
    public void onAdd(Node host) {
        distanceReporter.setDistance(host, NodeDistance.LOCAL);
        onUp(host);
    }

    @Override
    public void onRemove(Node host) {
        onDown(host);
        synchronized (this) {
            endPoints.remove(host);
        }
        notifyRemoved(host);
    }

    private void notifyRemoved(Node host) {
        final Consumer<Node> callback = onHostRemoved;
        if (callback != null) {
            callback.accept(host);
        }
    }

    @Override
    public void close() {
        // nothing to do
    }
}