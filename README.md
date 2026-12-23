# Cassandra Exporter <img src="https://travis-ci.org/criteo/casspoke.svg?branch=master" alt="travis badge"/>

<p align="center">
  <img src="https://github.com/criteo/cassandra_exporter/raw/master/logo.png" alt="logo"/>
</p>

## Description

Casspoke is a blackbox probe measuring [Apache Cassandra®](http://cassandra.apache.org/) availibility and latency. It exposes metrics throught an prometheus friendly endpoint.
The probe will connect to cassandra and:
  - Listen for topology change (like a node changing state from UN to DN) and expose the availibility throught metric
  - Send periodically to each node write and read requests to the `system_traces.events` table in order to measure latency to this node
  
## How to use

To start the application
> java -jar casspoke.jar config.yml

The prometheus endpoint is available at http://localhost:{httpServerPort} (8080 by default)

For the configuration take a loot at 
https://github.com/criteo/casspoke/blob/master/config.yml

There are 2 main sections: {app, discovery}

```yaml
app:
  # A measurement should be taken every x seconds
  measurementPeriodInSec: 10
  # Operations timeout
  timeoutInSec: 60
  # Discovery of the cluster should be re-done every x seconds (useful if you use consul)
  refreshDiscoveryPeriodInSec: 600
  # Prometheus http server port endpoint
  httpServerPort: 8080
  # Optional: username used to auth to cassandra
  # username: user
  # Optional: password used to auth to cassandra
  # password: password
  # Optional: table written to measure the set latency, instead of system_traces.events
  # (only superusers can access it from Cassandra 5). Created if missing, enabled by setting the keyspace.
  # keyspace: casspoke
  # table: monitoring
  # Optional: replicas per datacenter of the keyspace when casspoke creates it
  # replicationFactor: 3

discovery:
  dns:
    - clustername: cstars01
      host: cstars01-seed1.fqdn:9042,cstars01-seed2.fqdn:9042
    - clustername: cstars02
      host: cstars02-seed1.fqdn:9042,cstars02-seed2.fqdn:9042
#  consul:
#    host: consul.service.consul
#    port: 8500
#    timeoutInSec: 10
#    readConsistency: STALE
#    tags:
#      - cluster=cstars01
#      #- cassandra

```

### Probe table permissions

When `keyspace` is set (`table` defaults to `monitoring`), casspoke creates what is missing at startup:
the keyspace with `NetworkTopologyStrategy` and `replicationFactor` replicas in each datacenter
existing at that time, then the table. The casspoke user needs:
- `CREATE ON ALL KEYSPACES` to let casspoke create the keyspace. Cassandra then grants it all permissions on it.
- or only `MODIFY` on the table, when an admin created it beforehand.

## How to build
At the root of the project, just do a
> gradle build

you will find the jar in build/libs directory

## Docker
> docker run --rm --net=host -v $(pwd)/config.yml:/opt/casspoke/config.yml criteord/casspoke:1.2 



