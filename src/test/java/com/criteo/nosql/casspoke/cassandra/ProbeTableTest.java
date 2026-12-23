package com.criteo.nosql.casspoke.cassandra;

import org.junit.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import static org.hamcrest.CoreMatchers.containsString;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThat;

public class ProbeTableTest {

    private final ProbeTable probeTable = new ProbeTable("casspoke", "probe", 3);

    @Test
    public void noProbeTableWhenKeyspaceAndTableAreMissing() {
        // Arrange
        final Map<String, String> appConfig = givenAppConfig(null, null);

        // Act
        final Optional<ProbeTable> table = ProbeTable.fromAppConfig(appConfig);

        // Assert
        assertFalse(table.isPresent());
    }

    @Test
    public void probeTableInsertsIntoTheConfiguredTable() {
        // Arrange
        final Map<String, String> appConfig = givenAppConfig("casspoke", "probe");

        // Act
        final Optional<ProbeTable> table = ProbeTable.fromAppConfig(appConfig);

        // Assert
        assertThat(table.get().insertStatement(), containsString("INSERT INTO casspoke.probe "));
    }

    @Test
    public void keyspaceAloneInsertsIntoTheMonitoringTable() {
        // Arrange
        final Map<String, String> appConfig = givenAppConfig("casspoke", null);

        // Act
        final Optional<ProbeTable> table = ProbeTable.fromAppConfig(appConfig);

        // Assert
        assertThat(table.get().insertStatement(), containsString("INSERT INTO casspoke.monitoring "));
    }

    @Test(expected = IllegalArgumentException.class)
    public void tableWithoutKeyspaceIsRejected() {
        // Arrange
        final Map<String, String> appConfig = givenAppConfig(null, "probe");

        // Act
        ProbeTable.fromAppConfig(appConfig);
    }

    @Test
    public void keyspaceIsReplicatedThreeTimesPerDatacenterByDefault() {
        // Arrange
        final Map<String, String> appConfig = givenAppConfig("casspoke", "probe");

        // Act
        final ProbeTable table = ProbeTable.fromAppConfig(appConfig).get();

        // Assert
        assertThat(table.createKeyspaceStatement(),
                containsString("{'class': 'NetworkTopologyStrategy', 'replication_factor': 3}"));
    }

    @Test
    public void keyspaceUsesTheConfiguredReplicationFactor() {
        // Arrange
        final Map<String, String> appConfig = givenAppConfig("casspoke", "probe");
        appConfig.put(ProbeTable.REPLICATION_FACTOR_KEY, "2");

        // Act
        final ProbeTable table = ProbeTable.fromAppConfig(appConfig).get();

        // Assert
        assertThat(table.createKeyspaceStatement(), containsString("'replication_factor': 2}"));
    }

    @Test
    public void tableHasADefaultTtlAsCassandraGuardrailsExpectWithTimeWindowCompaction() {
        // Act
        final String statement = probeTable.createTableStatement();

        // Assert
        assertThat(statement, containsString("default_time_to_live = 60"));
    }

    private static Map<String, String> givenAppConfig(String keyspace, String table) {
        final Map<String, String> appConfig = new HashMap<>();
        appConfig.put("measurementPeriodInSec", "10");
        if (keyspace != null) {
            appConfig.put(ProbeTable.KEYSPACE_KEY, keyspace);
        }
        if (table != null) {
            appConfig.put(ProbeTable.TABLE_KEY, table);
        }
        return appConfig;
    }
}
