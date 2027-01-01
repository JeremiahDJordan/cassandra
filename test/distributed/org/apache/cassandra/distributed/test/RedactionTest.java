/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.distributed.test;

import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.stream.Collectors;

import com.datastax.driver.core.BatchStatement;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.QueryTrace;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.Statement;

import org.assertj.core.api.Assertions;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.Logger;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DurationSpec;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.ICoordinator;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.sai.SAIUtil;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.ByteBufferUtil;

import static java.util.regex.Pattern.quote;
import static org.apache.cassandra.config.DataStorageSpec.DataStorageUnit.KIBIBYTES;
import static org.apache.cassandra.config.DataStorageSpec.DataStorageUnit.MEBIBYTES;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;

/// Tests for redaction of sensitive data in logs.
@RequiresClusterMetadataService
public class RedactionTest extends TestBaseImpl
{
    private static Cluster cluster;
    private static ICoordinator coordinator;
    private static IInvokableInstance node;

    private static com.datastax.driver.core.Cluster driverCluster;
    private static Session driverSession;

    private static String table;

    @BeforeClass
    public static void setupCluster() throws Exception
    {
        // setup cluster
        cluster = init(Cluster.build(1)
                              .withConfig(config -> config.with(GOSSIP, NETWORK, NATIVE_PROTOCOL)
                                                          .set("user_defined_functions_enabled", true))
                              .start());
        coordinator = cluster.coordinator(1);
        node = cluster.get(1);

        // setup Java driver
        InetAddress address = node.config().broadcastAddress().getAddress();
        driverCluster = com.datastax.driver.core.Cluster.builder().addContactPoints(address).build();
        driverSession = driverCluster.connect(KEYSPACE);

        // set max log level everywhere, so we can verify that no sensitive data is logged at any level
        setLoggingLevel(Logger.ROOT_LOGGER_NAME, "ALL");
    }

    @AfterClass
    public static void closeCluster()
    {
        if (driverSession != null)
            driverSession.close();

        if (driverCluster != null)
            driverCluster.close();

        if (cluster != null)
            cluster.close();
    }

    /// Verify that the debug-level log message about stored/not-stored prepared statement uses redaction.
    @Test
    public void testPersistPreparedStatements()
    {
        boolean persist = CassandraRelevantProperties.PERSIST_PREPARED_STATEMENTS.getBoolean();
        try
        {
            testPersistPreparedStatements(true);
            testPersistPreparedStatements(false);
        }
        finally
        {
            node.runOnInstance(() -> CassandraRelevantProperties.PERSIST_PREPARED_STATEMENTS.setBoolean(persist));
        }
    }

    private void testPersistPreparedStatements(boolean persist)
    {
        node.runOnInstance(() -> CassandraRelevantProperties.PERSIST_PREPARED_STATEMENTS.setBoolean(persist));
        table = "prepared_statement_persisted_" + persist;

        assertPersistPreparedStatementLogsUseRedaction(
                format("CREATE TABLE %s.%s (k text, s text static, c text, v text, PRIMARY KEY (k, c))"),
                "CREATE TABLE ...",
                persist);

        assertPersistPreparedStatementLogsUseRedaction(
                format("INSERT INTO %s.%s (k, s, c, v) VALUES ('secret_k', 'secret_s', 'secret_c', 'secret_v')"),
                "INSERT INTO ...",
                persist);

        assertPersistPreparedStatementLogsUseRedaction(
                format("SELECT * FROM %s.%s WHERE k='secret_k' AND s='secret_s' AND c='secret_c' AND v='secret_v' ALLOW FILTERING"),
                "SELECT ...",
                persist);

        assertPersistPreparedStatementLogsUseRedaction(
                format("UPDATE %s.%s SET s='secret_s', v='secret_v' WHERE k='secret_k' AND c='secret_c'"),
                "UPDATE ...",
                persist);

        assertPersistPreparedStatementLogsUseRedaction(
                "BEGIN BATCH " +
                format("INSERT INTO %s.%s (k, s, c, v) VALUES ('secret_k', 'secret_s', 'secret_c', 'secret_v');") +
                format("UPDATE %s.%s SET s='secret_s', v='secret_v' WHERE k='secret_k' AND c='secret_c';") +
                "APPLY BATCH;",
                "BEGIN BATCH INSERT INTO ...",
                persist);
    }

    private void assertPersistPreparedStatementLogsUseRedaction(String cql, String redactedCQL, boolean persisted)
    {
        long mark = node.logs().mark();

        PreparedStatement statement = driverSession.prepare(cql);
        driverSession.execute(statement.bind());

        String expected = persisted
                          ? withKeyspace("stored prepared statement for logged keyspace '%s': ")
                          : withKeyspace("not persisting prepared statement for logged keyspace '%s': ");
        expected += quote(redactedCQL);
        assertNoSecretsInLogs(mark, expected);
    }

    /// Verify that the warn-level log message about failed prepared statement recreation uses redaction.
    @SuppressWarnings("Convert2MethodRef") // method refs don't work with runOnInstance
    @Test
    public void testPreparedStatementRecreationError()
    {
        // write directly to the system table a statement that can't be prepared because its table doesn't exist
        String cql = String.format("SELECT * FROM %s.non_existing WHERE k='secret_k' AND c='secret_c'", KEYSPACE);
        ByteBuffer id = ByteBuffer.wrap(new byte[]{ 1, 2, 3, 4 });
        node.executeInternal("INSERT INTO system.prepared_statements (prepared_id, logged_keyspace, query_string) VALUES (?, ?, ?)",
                             id, KEYSPACE, cql);

        long mark = node.logs().mark();
        node.runOnInstance(() -> QueryProcessor.instance.preloadPreparedStatements());

        String expected = "Prepared statement recreation error, removing statement: .* " + quote("SELECT ... ") + KEYSPACE;
        assertNoSecretsInLogs(mark, expected);
    }

    /// Verify that the warn-level log message about failed prepared statement recreation doesn't leak the user data
    /// that can be included in the message of the exception that made the recreation fail.
    @SuppressWarnings("Convert2MethodRef") // method refs don't work with runOnInstance
    @Test
    public void testPreparedStatementRecreationErrorMessage()
    {
        table = "recreation_error_message";
        cluster.schemaChange(format("CREATE TABLE %s.%s (k int PRIMARY KEY, v int)"));

        // write directly to the system table a statement that can't be prepared because it has a text constant for an
        // int column, with the error message 'Invalid STRING constant (secret_k) for "k" of type int' for the client
        // and 'Invalid STRING constant (?) for "k" of type int' for the logs
        String cql = format("SELECT * FROM %s.%s WHERE k='secret_k'");
        ByteBuffer id = ByteBuffer.wrap(new byte[]{ 1, 2, 3 });
        node.executeInternal("INSERT INTO system.prepared_statements (prepared_id, logged_keyspace, query_string) VALUES (?, ?, ?)",
                             id, KEYSPACE, cql);

        long mark = node.logs().mark();
        node.runOnInstance(() -> QueryProcessor.instance.preloadPreparedStatements());

        assertNoSecretsInLogs(mark,
                              quote(withKeyspace("Prepared statement recreation error, " +
                                                 "removing statement: 010203 SELECT ... %s, " +
                                                 "error details: InvalidRequestException: " +
                                                 "Invalid STRING constant (?) for \"k\" of type int")));
    }

    /// Verify that the error-level log message about unparseable statements doesn't leak the user data that can be
    /// included in the message of the exception thrown by the parser.
    @Test
    public void testUnparseableStatement()
    {
        table = "unparseable_statement";

        // The dimension of the vector is not a valid int, so the parser fails with a NumberFormatException with the
        // message 'For input string: "99999999999"'. We use that number as a stand-in for sensitive data, since the
        // exception message includes the text of the offending token.
        String sensitive = "99999999999";
        String cql = format("CREATE TABLE %s.%s (k text PRIMARY KEY, v vector<float, " + sensitive + ">)");

        long mark = node.logs().mark();
        Assertions.assertThatThrownBy(() -> driverSession.execute(cql))
                  .hasMessageContaining(sensitive); // the client is allowed to see it

        Assertions.assertThat(node.logs().grep(mark, "could not be parsed").getResult()).isNotEmpty();
        Assertions.assertThat(node.logs().grep(mark, sensitive).getResult()).isEmpty();
        assertNoSecretsInLogs(mark, quote("The statement: [CREATE TABLE ...] could not be parsed, error: NumberFormatException"));
    }

    /// Verify that the binding of variables of prepared statements don't leak their values.
    @Test
    public void testPreparedStatementBoundVariables()
    {
        table = "bound_variables";
        cluster.schemaChange(format("CREATE TABLE %s.%s (k text PRIMARY KEY, v text)"));

        PreparedStatement insert = driverSession.prepare(format("INSERT INTO %s.%s (k, v) VALUES (?, ?)"));
        PreparedStatement select = driverSession.prepare(format("SELECT * FROM %s.%s WHERE k = ?"));

        long mark = node.logs().mark();
        driverSession.execute(insert.bind("secret_k", "secret_v"));
        assertNoSecretsInLogs(mark);

        mark = node.logs().mark();
        driverSession.execute(select.bind("secret_k"));
        assertNoSecretsInLogs(mark);
    }

    /// Verify that the logs about failed invocations of user-defined functions and aggregates don't leak the values
    /// that made them fail, which are included in the messages of the exceptions thrown by the function.
    @Test
    public void testUserDefinedFunctionFailure()
    {
        table = "udf_failure";
        cluster.schemaChange(format("CREATE TABLE %s.%s (k int PRIMARY KEY, v text)"));
        coordinator.execute(format("INSERT INTO %s.%s (k, v) VALUES (1, 'secret_v')"), ConsistencyLevel.ONE);

        cluster.schemaChange(format("CREATE FUNCTION %s.parse_int(input text) " +
                                    "CALLED ON NULL INPUT RETURNS int LANGUAGE java AS " +
                                    "'return Integer.parseInt(input);'"));
        cluster.schemaChange(format("CREATE FUNCTION %s.sum_parsed(state int, input text) " +
                                    "CALLED ON NULL INPUT RETURNS int LANGUAGE java AS " +
                                    "'return state + Integer.parseInt(input);'"));
        cluster.schemaChange(format("CREATE AGGREGATE %s.sum_all(text) SFUNC sum_parsed STYPE int INITCOND 0"));

        // the function fails with "NumberFormatException: For input string: "secret_v""
        long mark = node.logs().mark();
        Assertions.assertThatThrownBy(() -> driverSession.execute(format("SELECT " + KEYSPACE + ".parse_int(v) FROM %s.%s WHERE k = 1")))
                  .hasMessageContaining("For input string: \"secret_v\""); // the client is allowed to see it
        assertNoSecretsInLogs(mark, "Invocation of user-defined function", "failed with NumberFormatException");

        // same for the state function of an aggregate
        mark = node.logs().mark();
        Assertions.assertThatThrownBy(() -> driverSession.execute(format("SELECT " + KEYSPACE + ".sum_all(v) FROM %s.%s WHERE k = 1")))
                  .hasMessageContaining("For input string: \"secret_v\"");
        assertNoSecretsInLogs(mark, "Invocation of user-defined function", "failed with NumberFormatException");
    }

    /// Verify that the trace-level log message about processed queries uses redaction.
    @Test
    public void testProcessedStatement()
    {
        table = "process_statement_trace";
        cluster.schemaChange(format("CREATE TABLE %s.%s (k text PRIMARY KEY, v text)"));

        assertProcessStatementLogsUseRedaction("INSERT INTO %s.%s (k, v) VALUES ('secret_k', 'secret_v')", "INSERT INTO ...");
        assertProcessStatementLogsUseRedaction("UPDATE %s.%s SET v = 'secret_v' WHERE k = 'secret_k'", "UPDATE ...");
        assertProcessStatementLogsUseRedaction("SELECT * FROM %s.%s WHERE k = 'secret_k'", "SELECT ...");
        assertProcessStatementLogsUseRedaction("DELETE FROM %s.%s WHERE k = 'secret_k'", "DELETE FROM ...");
    }

    private void assertProcessStatementLogsUseRedaction(String cql, String redactedCQL)
    {
        cql = format(cql);

        long mark = node.logs().mark();
        driverSession.execute(cql);
        assertNoSecretsInLogs(mark, "Process " + quote(redactedCQL) + " @CL");
    }

    /// Verify that the trace-level log messages about received requests use redaction.
    @Test
    public void testReceivedMessages()
    {
        table = "received_messages";

        long mark = node.logs().mark();
        driverSession.execute(format("CREATE TABLE %s.%s (k text PRIMARY KEY, v text)"));
        assertNoSecretsInLogs(mark, quote("Received: QUERY CREATE TABLE ..."));

        // insert
        mark = node.logs().mark();
        driverSession.execute(format("INSERT INTO %s.%s (k, v) VALUES ('secret_k', 'secret_v')"));
        assertNoSecretsInLogs(mark, quote("Received: QUERY INSERT INTO ... [pageSize = 5000 rows]"));

        // select
        mark = node.logs().mark();
        driverSession.execute(format("SELECT * FROM %s.%s WHERE k = 'secret_k' AND v = 'secret_v' ALLOW FILTERING"));
        assertNoSecretsInLogs(mark, quote("Received: QUERY SELECT ... [pageSize = 5000 rows]"));

        // prepare
        mark = node.logs().mark();
        PreparedStatement prepared = driverSession.prepare(format("INSERT INTO %s.%s (k, v) VALUES ('secret_k', 'secret_v')"));
        assertNoSecretsInLogs(mark, quote("Received: PREPARE INSERT INTO ..."));

        // execute
        mark = node.logs().mark();
        driverSession.execute(prepared.bind());
        assertNoSecretsInLogs(mark, "Received: EXECUTE");

        // batch
        mark = node.logs().mark();
        BatchStatement batch = new BatchStatement();
        batch.add(new SimpleStatement(format("INSERT INTO %s.%s (k, v) VALUES ('secret_k1', 'secret_v1')")));
        batch.add(new SimpleStatement(format("UPDATE %s.%s SET v = 'secret_v2' WHERE k = 'secret_k2'")));
        driverSession.execute(batch);
        assertNoSecretsInLogs(mark, quote("Received: BATCH of [INSERT INTO ... with 0 values, UPDATE ... with 0 values]"));
    }

    /// Verify that received requests and their responses are logged at the trace level of the `Message` logger,
    /// whatever the level of the `Dispatcher` logger.
    @Test
    public void testReceivedMessagesWithDispatcherLoggerAtInfo()
    {
        table = "received_messages_dispatcher_info";

        String dispatcher = "org.apache.cassandra.transport.Dispatcher";
        setLoggingLevel(dispatcher, "INFO");
        try
        {
            long mark = node.logs().mark();
            driverSession.execute(format("CREATE TABLE %s.%s (k text PRIMARY KEY, v text)"));
            assertNoSecretsInLogs(mark, quote("Received: QUERY CREATE TABLE ..."), "Responding: ");
        }
        finally
        {
            setLoggingLevel(dispatcher, "ALL");
        }
    }

    /// Verify that client `Tracing` don't use redaction, since it's meant to be consumed by the client.
    /// Also verify that it doesn't emit logs with sensitive information.
    @Test
    public void testTracing()
    {
        table = "parsing_trace";
        cluster.schemaChange(format("CREATE TABLE %s.%s (k text PRIMARY KEY, v text)"));

        assertTracingDoNotUseRedaction("INSERT INTO %s.%s (k, v) VALUES ('secret_k', 'secret_v')");
        assertTracingDoNotUseRedaction("UPDATE %s.%s SET v = 'secret_v' WHERE k = 'secret_k'");
        assertTracingDoNotUseRedaction("SELECT * FROM %s.%s WHERE k = 'secret_k'");
        assertTracingDoNotUseRedaction("DELETE FROM %s.%s WHERE k = 'secret_k'");
    }

    private void assertTracingDoNotUseRedaction(String cql)
    {
        cql = format(cql);

        long mark = node.logs().mark();
        QueryTrace trace = driverSession.execute(new SimpleStatement(cql).enableTracing())
                                        .getExecutionInfo()
                                        .getQueryTrace();

        // Tracing should contain unredacted queries, since it's meant for client consumption ...
        List<String> descriptions = trace.getEvents().stream().map(QueryTrace.Event::getDescription).collect(Collectors.toList());
        Assertions.assertThat(descriptions).contains("Parsing " + cql);
        Assertions.assertThat(descriptions).anyMatch(description -> description.contains("secret_"));

        // ... but no sensitive data should make it to the logs, where tracing messages are redacted
        assertNoSecretsInLogs(mark);
    }

    /// Verify that the traces of requests split between Accord and the other paths keep the keys and values of the
    /// Accord part for the client, and leave them out of the logs.
    @Test
    public void testAccordSplitTracing()
    {
        table = "accord_split_trace";
        cluster.schemaChange(format("CREATE TABLE %s.%s (k text PRIMARY KEY, v text) WITH transactional_mode = 'full'"));
        cluster.schemaChange(format("CREATE TABLE %s.%s_normal (k text PRIMARY KEY, v text)"));

        assertSplitTracing(new SimpleStatement(format("INSERT INTO %s.%s (k, v) VALUES ('secret_k1', 'secret_v1')")),
                           "mutations", "Split mutations into 1 for Accord and 0 normal");
        assertSplitTracing(new SimpleStatement(format("SELECT * FROM %s.%s WHERE k = 'secret_k1'")),
                           "reads", "Split reads into 1 for Accord and 0 normal");

        // a logged batch over two partitions, one of them written through Accord
        BatchStatement batch = new BatchStatement();
        batch.add(new SimpleStatement(format("INSERT INTO %s.%s (k, v) VALUES ('secret_k2', 'secret_v2')")));
        batch.add(new SimpleStatement(format("INSERT INTO %s.%s_normal (k, v) VALUES ('secret_k3', 'secret_v3')")));
        assertSplitTracing(batch, "batch", "Split batch into 1 for Accord and 1 normal");
    }

    private void assertSplitTracing(Statement statement, String parts, String redactedEvent)
    {
        long mark = node.logs().mark();
        statement.setConsistencyLevel(com.datastax.driver.core.ConsistencyLevel.ONE).enableTracing();
        QueryTrace trace = driverSession.execute(statement).getExecutionInfo().getQueryTrace();

        List<String> descriptions = trace.getEvents().stream().map(QueryTrace.Event::getDescription).collect(Collectors.toList());
        Assertions.assertThat(descriptions).anyMatch(description -> description.startsWith("Split " + parts + " into Accord ") &&
                                                                    description.contains("secret_"));
        assertNoSecretsInLogs(mark, quote("Adding <" + redactedEvent + "> to trace events"));
    }

    /// Verify that the log messages for the guardrails about read size use redaction.
    @Test
    public void testReadSizeThresholds()
    {
        node.runOnInstance(() -> {
            DatabaseDescriptor.setReadThresholdsEnabled(true);
            DatabaseDescriptor.setCoordinatorReadSizeWarnThreshold(new DataStorageSpec.LongBytesBound(1, KIBIBYTES));
            DatabaseDescriptor.setCoordinatorReadSizeFailThreshold(new DataStorageSpec.LongBytesBound(4, KIBIBYTES));
        });

        table = "thresholds";
        cluster.schemaChange(format("CREATE TABLE %s.%s (k text, c int, v text, PRIMARY KEY (k, c))"));
        String value = "secret_" + "v".repeat(512);
        for (int c = 0; c < 10; c++)
            coordinator.execute(format("INSERT INTO %s.%s (k, c, v) VALUES ('secret_k', ?, ?)"), ConsistencyLevel.ONE, c, value);

        // the reads below return 3 rows (~1.5KiB), which is over the warn threshold but under the fail threshold
        assertReadSizeWarning("SELECT * FROM %s.%s WHERE k = 'secret_k' AND c < 3",
                              "SELECT * FROM %s.%s WHERE k = ? AND c < ?");
        assertReadSizeWarning("SELECT * FROM %s.%s WHERE k IN ('secret_k', 'secret_k2') AND c < 3",
                              "SELECT * FROM %s.%s WHERE k IN (?, ?) AND c < ?");
        assertReadSizeWarning("SELECT * FROM %s.%s WHERE v = '" + value + "' AND c < 3 ALLOW FILTERING",
                              "SELECT * FROM %s.%s WHERE c < ? AND v = ?[>100B]");
        assertReadSizeWarning("SELECT * FROM %s.%s WHERE c < 3 ALLOW FILTERING",
                              "SELECT * FROM %s.%s WHERE c < ?");
        assertReadSizeWarning("SELECT * FROM %s.%s WHERE k = 'secret_k' AND c < 4 AND c != 2",
                              "SELECT * FROM %s.%s WHERE k = ? AND c < ? AND c != ?");

        // the reads below return 10 rows (~5KiB), which is over the fail threshold
        assertReadSizeFailure("SELECT * FROM %s.%s WHERE k = 'secret_k'",
                              "SELECT * FROM %s.%s WHERE k = ?");
        assertReadSizeFailure("SELECT * FROM %s.%s WHERE k IN ('secret_k', 'secret_k2')",
                              "SELECT * FROM %s.%s WHERE k IN (?, ?)");
        assertReadSizeFailure("SELECT * FROM %s.%s WHERE v = '" + value + "' ALLOW FILTERING",
                              "SELECT * FROM %s.%s WHERE v = ?[>100B]");
    }

    /// Verify that the read size warning of a query that uses an index has the tokens and keys of the partitions it reads.
    @Test
    public void testReadSizeWarningWithIndex()
    {
        node.runOnInstance(() -> {
            DatabaseDescriptor.setReadThresholdsEnabled(true);
            DatabaseDescriptor.setCoordinatorReadSizeWarnThreshold(new DataStorageSpec.LongBytesBound(1, KIBIBYTES));
            DatabaseDescriptor.setCoordinatorReadSizeFailThreshold(new DataStorageSpec.LongBytesBound(4, KIBIBYTES));
        });

        table = "thresholds_with_index";
        cluster.schemaChange(format("CREATE TABLE %s.%s (k text, c int, i text, v text, PRIMARY KEY (k, c))"));
        cluster.schemaChange(format("CREATE CUSTOM INDEX ON %s.%s(i) USING 'StorageAttachedIndex'"));
        SAIUtil.waitForIndexQueryableOnFirstNode(cluster, KEYSPACE);
        String value = "secret_" + "v".repeat(512);
        for (int c = 0; c < 3; c++)
            coordinator.execute(format("INSERT INTO %s.%s (k, c, i, v) VALUES ('secret_k2', ?, 'i1', ?)"), ConsistencyLevel.ONE, c, value);

        assertReadSizeWarning("SELECT * FROM %s.%s WHERE k IN ('secret_k', 'secret_k2') AND (i = 'i1' OR i = 'i2')",
                              "SELECT * FROM %s.%s WHERE k IN (?, ?) AND (i = ? OR i = ?)",
                              "with tokens: \\[[^,]+, [^,]+\\]");
        assertReadSizeWarning("SELECT * FROM %s.%s WHERE k = 'secret_k2' AND i = 'i1'",
                              "SELECT * FROM %s.%s WHERE k = ? AND i = ?",
                              "with token: [^,]+");
        assertReadSizeWarning("SELECT * FROM %s.%s WHERE i = 'i1'",
                              "SELECT * FROM %s.%s WHERE i = ?",
                              "with token range: .*");
    }

    private void assertReadSizeWarning(String cql, String redactedCql, String tokens)
    {
        long mark = node.logs().mark();
        List<String> warnings = driverSession.execute(format(cql)).getExecutionInfo().getWarnings();
        assertNoSecretsInLogs(mark, "has exceeded the size warning threshold .* with query " + quote(format(redactedCql)) + '$');
        Assertions.assertThat(warnings).anyMatch(warning -> warning.matches(".*exceeded the size warning threshold.* " + tokens));
    }

    private void assertReadSizeWarning(String cql, String redactedCql)
    {
        long mark = node.logs().mark();
        coordinator.execute(format(cql), ConsistencyLevel.ONE);
        assertNoSecretsInLogs(mark, "has exceeded the size warning threshold .* with query " + quote(format(redactedCql)));
    }

    private void assertReadSizeFailure(String cql, String redactedCql)
    {
        long mark = node.logs().mark();
        Assertions.assertThatThrownBy(() -> coordinator.execute(format(cql), ConsistencyLevel.ONE)).isNotNull();
        assertNoSecretsInLogs(mark, "has exceeded the size failure threshold .* with query " + quote(format(redactedCql)));
    }

    /// Verify that the warn-level log messages about writes to large partitions and to partitions with many tombstones
    /// use redaction, while the client warnings name the partition.
    @Test
    public void testWriteThresholdWarnings()
    {
        table = "write_threshold_warnings";
        cluster.schemaChange(format("CREATE TABLE %s.%s (k text PRIMARY KEY, v text)"));
        String keyspace = KEYSPACE;
        String name = table;
        node.runOnInstance(() -> {
            DatabaseDescriptor.setWriteThresholdsEnabled(true);
            DatabaseDescriptor.setWriteSizeWarnThreshold(new DataStorageSpec.LongBytesBound(1, MEBIBYTES));
            DatabaseDescriptor.setWriteTombstoneWarnThreshold(5000);
            DatabaseDescriptor.setCoordinatorWriteWarnInterval(new DurationSpec.LongMillisecondsBound("0ms"));
            ColumnFamilyStore cfs = Keyspace.open(keyspace).getColumnFamilyStore(name);
            DecoratedKey key = cfs.getPartitioner().decorateKey(ByteBufferUtil.bytes("secret_k"));
            cfs.topPartitions.topSizes().track(key, 2L * 1024 * 1024);
            cfs.topPartitions.topTombstones().track(key, 10000);
        });

        long mark = node.logs().mark();
        ResultSet result = driverSession.execute(format("INSERT INTO %s.%s (k, v) VALUES ('secret_k', 'secret_v')"));
        Assertions.assertThat(result.getExecutionInfo().getWarnings())
                  .anyMatch(warning -> warning.contains("partition 'secret_k'") && warning.contains("estimated size"))
                  .anyMatch(warning -> warning.contains("partition 'secret_k'") && warning.contains("many tombstones"));
        assertNoSecretsInLogs(mark,
                              quote(format("Write to %s.%s partition ?: ")) + ".*estimated size",
                              quote(format("Write to %s.%s partition ?: ")) + ".*many tombstones",
                              quote("partition ? triggered size warning"),
                              quote("partition ? triggered tombstone warning"));
    }

    private void assertNoSecretsInLogs(long mark, String... expected)
    {
        Assertions.assertThat(node.logs().grep(mark, "secret_").getResult()).isEmpty();

        for (String s : expected)
            Assertions.assertThat(node.logs().grep(mark, s).getResult()).isNotEmpty();
    }

    private static void setLoggingLevel(String logger, String level)
    {
        node.runOnInstance(() -> {
            try
            {
                StorageService.instance.setLoggingLevel(logger, level);
            }
            catch (Exception e)
            {
                throw new RuntimeException(e);
            }
        });
    }

    private static String format(String query)
    {
        return String.format(query, KEYSPACE, table);
    }
}
