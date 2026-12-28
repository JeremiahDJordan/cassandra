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

package org.apache.cassandra.index.sai.disk.apache;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_ENABLE_DEEP_PAGING;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Pages {@code ORDER BY} queries on SAI indexes that a node wrote in Apache Cassandra 5.0's format before it left
 * storage_compatibility_mode CASSANDRA_5.
 */
public class ApacheOrderByPagingTest extends Cassandra5ModeIndexTester
{
    @BeforeClass
    public static void startNetwork()
    {
        requireNetwork();
    }

    @Test
    public void testPaging() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, i int, bi bigint, si smallint, dt date, t text, b boolean, PRIMARY KEY (pk, ck))");
        disableCompaction();
        String[] columns = { "i", "bi", "si", "dt", "t", "b" };
        String[] indexes = new String[columns.length];
        for (int c = 0; c < columns.length; c++)
            indexes[c] = createIndex("CREATE INDEX ON %s(" + columns[c] + ") USING 'sai'");

        // the rows of a value fill several leaves of a tree
        insertRows(0, 4000);
        flush();
        insertRows(4000, 4100);
        flush();
        assertWrittenInApacheFormat(indexes);

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        try (WithProperties properties = new WithProperties().set(SAI_ENABLE_DEEP_PAGING, true))
        {
            assertPages(columns);
            // equal values in the sstables and the memtable
            insertRows(4100, 4200);
            assertPages(columns);
        }
    }

    private void insertRows(int start, int end)
    {
        for (int ck = start; ck < end; ck++)
        {
            int value = ck % 10 == 0 ? ck % 90 / 10 : 4;
            execute("INSERT INTO %s (pk, ck, i, bi, si, dt, t, b) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    ck % 11, ck, value - 5, (value - 5) * 5_000_000_000L, (short) ((value - 5) * 300), value, "a".repeat(value), value > 3);
        }
    }

    private void assertPages(String... columns)
    {
        List<UntypedResultSet.Row> rows = new ArrayList<>();
        execute("SELECT * FROM %s").forEach(rows::add);
        for (String column : columns)
        {
            AbstractType<?> type = getCurrentColumnFamilyStore().metadata().getColumn(ColumnIdentifier.getInterned(column, true)).type;
            Comparator<UntypedResultSet.Row> byValue = (a, b) -> type.compare(a.getBlob(column), b.getBlob(column));
            for (boolean asc : new boolean[]{ true, false })
            {
                List<Integer> expected = new ArrayList<>();
                rows.stream().sorted(asc ? byValue : byValue.reversed()).forEach(r -> expected.add(r.getInt("ck")));

                String query = "SELECT ck FROM %s ORDER BY " + column + (asc ? " ASC" : " DESC");
                ResultSet result = executeNetWithPaging(query, 270);
                assertThat(result.getAvailableWithoutFetching()).as(query).isEqualTo(270);
                List<Integer> actual = new ArrayList<>();
                for (Row row : result)
                {
                    actual.add(row.getInt("ck"));
                    assertThat(actual.size()).as(query).isLessThanOrEqualTo(expected.size());
                }
                assertThat(actual).as(query).isEqualTo(expected);
            }
        }
    }
}
