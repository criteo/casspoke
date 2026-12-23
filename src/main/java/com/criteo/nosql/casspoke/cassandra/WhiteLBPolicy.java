package com.criteo.nosql.casspoke.cassandra;

import com.datastax.oss.driver.api.core.context.DriverContext;
import com.datastax.oss.driver.api.core.loadbalancing.LoadBalancingPolicy;
import com.datastax.oss.driver.api.core.loadbalancing.NodeDistance;
import com.datastax.oss.driver.api.core.metadata.Node;
import com.datastax.oss.driver.api.core.session.Request;
import com.datastax.oss.driver.api.core.session.Session;

import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;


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

    // TODO: It is clearly NOT thread safe !!!
    public final AtomicReference<Node> theLastTargetedHost = new AtomicReference<>();

    private final List<Node> liveHosts = new ArrayList<>();
    private final AtomicInteger index = new AtomicInteger();
    // volatile: set in init and read in onAdd, which takes no lock, both
    // called by driver admin threads.
    private volatile DistanceReporter distanceReporter;

    /**
     * Creates a load balancing policy that picks host to query in a round robin
     * fashion (on all the hosts of the Cassandra cluster).
     * <p/>
     * Driver 4.x instantiates the policy itself, by reflection, with this
     * signature.
     */
    public WhiteLBPolicy(DriverContext context, String profileName) {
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

    @Override
    synchronized public void onUp(Node host) {
        if (!liveHosts.contains(host)) {
            liveHosts.add(host);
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
    }

    @Override
    public void close() {
        // nothing to do
    }
}