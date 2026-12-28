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

package org.apache.cassandra.index.sai.cql;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.ResultSet;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.ReadResponse;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.RepairedDataInfo;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterators;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.service.ClientState;
import org.assertj.core.api.Assertions;

import static org.apache.cassandra.serializers.SerializationUtils.cycleSerialization;

/**
 * Tests that ANN read commands with a synthetic score column are sent without it to nodes on a messaging version below
 * DS 10, such as Apache Cassandra 5.0 nodes, which can't deserialize it, and with the vector column instead, and that
 * the responses of those nodes are read with the column filter they were sent.
 */
@RunWith(Parameterized.class)
public class VectorSyntheticScoreMessagingVersionTest extends SAITester
{
    private static final int[] VERSIONS_BELOW_DS_10 = { MessagingService.VERSION_40, MessagingService.VERSION_50 };
    private static final int[] DS_VERSIONS = { MessagingService.VERSION_DS_10, MessagingService.VERSION_DS_20, MessagingService.current_version };

    @Parameterized.Parameter
    public Version version;

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> data()
    {
        // the versions that use synthetic scores
        List<Object[]> versions = new ArrayList<>();
        for (Version v : Version.ALL)
        {
            if (v.onOrAfter(Version.ED))
                versions.add(new Object[]{ v });
        }
        return versions;
    }

    @Before
    public void setCurrentVersion()
    {
        SAIUtil.setCurrentVersion(version);
    }

    @Test
    public void testRegularVector() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, n int, v vector<float, 2>, PRIMARY KEY (k, c))");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(n) USING 'StorageAttachedIndex'");
        for (int i = 0; i < 5; i++)
            execute("INSERT INTO %s (k, c, n, v) VALUES (0, ?, ?, ?)", i, i, vector(1f, (float) i));

        for (String query : new String[]{ "SELECT c FROM %s ORDER BY v ANN OF [1, 0] LIMIT 3",
                                          "SELECT * FROM %s ORDER BY v ANN OF [1, 0] LIMIT 3",
                                          "SELECT n, v FROM %s ORDER BY v ANN OF [1, 0] LIMIT 3",
                                          "SELECT c FROM %s WHERE k = 0 ORDER BY v ANN OF [1, 0] LIMIT 3",
                                          "SELECT n FROM %s WHERE n > 0 ORDER BY v ANN OF [1, 0] LIMIT 3" })
        {
            ReadCommand command = parseReadCommand(query);
            ColumnMetadata vector = currentTableMetadata().getColumn(ColumnIdentifier.getInterned("v", false));
            assertSentForVersions(query, command, vector);
            assertResponseOfNodeBelowDS10(query, command, vector);
        }
    }

    /**
     * A row can have the score that one replica computed from an older vector, and a newer vector from a replica that
     * sends no score.
     */
    @Test
    public void testSelectedScoreOfNewerVector() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v vector<float, 2>)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
        execute("INSERT INTO %s (k, v) VALUES (1, [1, 0])");
        execute("INSERT INTO %s (k, v) VALUES (2, [1, 1])");

        String query = "SELECT k, score() FROM %s ORDER BY v ANN OF [1, 0] LIMIT 2";
        SelectStatement statement = (SelectStatement) QueryProcessor.parseStatement(formatQuery(query), ClientState.forInternalCalls());
        ReadCommand command = parseReadCommand(query);
        ReadResponse older = responseOfNode(command, MessagingService.current_version);
        execute("UPDATE %s SET v = [1, 2] WHERE k = 1");
        ReadResponse newer = responseOfNode(command, MessagingService.VERSION_50);

        List<UnfilteredPartitionIterator> responses = List.of(older.makeIterator(command), newer.makeIterator(command));
        ResultSet result;
        try (PartitionIterator merged = UnfilteredPartitionIterators.filter(UnfilteredPartitionIterators.merge(responses, UnfilteredPartitionIterators.MergeListener.NOOP), command.nowInSec());
             PartitionIterator ordered = command.postReconciliationProcessing(merged))
        {
            result = statement.process(ordered, command.nowInSec(), true, ClientState.forInternalCalls());
        }
        assertRows(UntypedResultSet.create(result), row(2, 0.5f), row(1, 0.2f));
    }

    private static void assertSentForVersions(String query, ReadCommand command, ColumnMetadata vector)
    {
        Assertions.assertThat(hasSyntheticColumns(command.columnFilter())).as(query).isTrue();

        for (int messagingVersion : DS_VERSIONS)
        {
            ColumnFilter sent = cycleSerialization(command, ReadCommand.serializer, messagingVersion).columnFilter();
            Assertions.assertThat(sent).as(query + " at " + messagingVersion).isEqualTo(command.columnFilter());
        }

        for (int messagingVersion : VERSIONS_BELOW_DS_10)
        {
            String what = query + " at " + messagingVersion;
            ColumnFilter sent = cycleSerialization(command, ReadCommand.serializer, messagingVersion).columnFilter();
            Assertions.assertThat(hasSyntheticColumns(sent)).as(what).isFalse();
            Assertions.assertThat(sent.queriedColumns().contains(vector)).as(what).isTrue();
        }
    }

    /**
     * Executes the command as a replica below DS 10 receives it, and reads its response on the coordinator: the rows
     * have their vector and no score.
     */
    private void assertResponseOfNodeBelowDS10(String query, ReadCommand command, ColumnMetadata vector)
    {
        ReadResponse response = responseOfNode(command, MessagingService.VERSION_50);

        ColumnMetadata score = ColumnMetadata.syntheticScoreColumn(vector, FloatType.instance);
        List<Row> rows = new ArrayList<>();
        try (UnfilteredPartitionIterator partitions = response.makeIterator(command))
        {
            while (partitions.hasNext())
            {
                try (UnfilteredRowIterator partition = partitions.next())
                {
                    while (partition.hasNext())
                    {
                        Unfiltered unfiltered = partition.next();
                        if (unfiltered.isRow())
                            rows.add((Row) unfiltered);
                    }
                }
            }
        }

        Assertions.assertThat(rows).as(query).hasSize(3);
        for (Row row : rows)
        {
            Assertions.assertThat(row.getColumnData(score)).as(query).isNull();
            Cell<?> cell = row.getCell(vector);
            Assertions.assertThat(cell).as(query).isNotNull();
            Assertions.assertThat(vector.type.compose(cell.buffer())).as(query).isNotNull();
        }
    }

    private static ReadResponse responseOfNode(ReadCommand command, int messagingVersion)
    {
        ReadCommand received = cycleSerialization(command, ReadCommand.serializer, messagingVersion);
        ReadResponse response;
        try (ReadExecutionController controller = received.executionController();
             UnfilteredPartitionIterator partitions = received.executeLocally(controller))
        {
            response = received.createResponse(partitions, RepairedDataInfo.NO_OP_REPAIRED_DATA_INFO);
        }
        return cycleSerialization(response, ReadResponse.serializer, messagingVersion);
    }

    private static boolean hasSyntheticColumns(ColumnFilter filter)
    {
        for (RegularAndStaticColumns columns : new RegularAndStaticColumns[]{ filter.fetchedColumns(), filter.queriedColumns() })
        {
            for (ColumnMetadata column : columns)
            {
                if (column.isSynthetic())
                    return true;
            }
        }
        return false;
    }
}
