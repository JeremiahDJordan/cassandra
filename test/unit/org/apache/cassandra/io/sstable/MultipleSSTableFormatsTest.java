/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.io.sstable;

import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.Collectors;

import com.google.common.collect.Maps;
import com.google.common.collect.Sets;

import org.assertj.core.api.Assertions;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;


public class MultipleSSTableFormatsTest extends CQLTester
{
    private final static Logger logger = LoggerFactory.getLogger(MultipleSSTableFormatsTest.class);
    private final static int cnt = 100;
    private final static int overlap = 70;
    private final static int deletionCount = 30;

    private final long seed = System.nanoTime();
    private Random random;

    private SSTableFormat<?, ?> savedSSTableFormat;
    
    @Before
    public void before() 
    {
        savedSSTableFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        random = new Random(seed);
        logger.info("Using random seed = {}", seed);
    }

    @After
    public void after() 
    {
        DatabaseDescriptor.setSelectedSSTableFormat(savedSSTableFormat);
    }

    private Map<Integer, Integer> createSSTables()
    {
        Map<Integer, Integer> content = Maps.newHashMap();

        createTable("CREATE TABLE %s (id INT, val INT, PRIMARY KEY (id))");
        disableCompaction();

        int offset = 0;
        for (SSTableFormat<?, ?> format : DatabaseDescriptor.getSSTableFormats().values())
        {
            DatabaseDescriptor.setSelectedSSTableFormat(format);

            for (int i = 0; i < cnt; i++)
            {
                int v = random.nextInt();
                content.put(i + offset, v);
                execute("INSERT INTO %s (id, val) VALUES (?, ?)", i + offset, v);
            }
            offset += cnt - overlap;

            flush();
        }

        for (SSTableFormat<?, ?> format : DatabaseDescriptor.getSSTableFormats().values())
        {
            DatabaseDescriptor.setSelectedSSTableFormat(format);

            for (int i = 0; i < deletionCount; i++)
            {
                int key = random.nextInt(offset + overlap);
                content.remove(key);
                execute("DELETE FROM %s WHERE id = ?", key);
            }

            flush();
        }

        List<SSTableFormat<?, ?>> createdFormats = createdFormats();
        Assertions.assertThat(createdFormats).hasSameElementsAs(Sets.newHashSet(DatabaseDescriptor.getSSTableFormats().values()));

        return content;
    }

    private void checkRead(Map<Integer, Integer> content) 
    {
        for (Map.Entry<Integer, Integer> entry : content.entrySet())
        {
            UntypedResultSet r = execute("SELECT val FROM %s WHERE id = ?", entry.getKey());
            Assertions.assertThat(r.one().getInt("val")).isEqualTo(entry.getValue());
        }

        Iterator<UntypedResultSet.Row> it = execute("SELECT id, val FROM %s").iterator();
        Map<Integer, Integer> results = Maps.newHashMap();
        while (it.hasNext()) {
            UntypedResultSet.Row row = it.next();
            results.put(row.getInt("id"), row.getInt("val"));
        }
        Assertions.assertThat(results).isEqualTo(content);
    }

    @Test
    public void testRead() throws Throwable
    {
        Map<Integer, Integer> content = createSSTables();
        checkRead(content);
    }

    @Test
    public void testCompactionToBigFormat() throws Throwable
    {
        testCompaction(BigFormat.getInstance());
    }

    @Test
    public void testCompactionToBtiFormat() throws Throwable
    {
        testCompaction(BtiFormat.getInstance());
    }

    private void testCompaction(SSTableFormat<?, ?> format) throws Throwable
    {
        Map<Integer, Integer> content = createSSTables();
        DatabaseDescriptor.setSelectedSSTableFormat(format);
        compact();
        List<SSTableFormat<?, ?>> createdFormats = createdFormats();
        Assertions.assertThat(createdFormats).hasSize(1);
        Assertions.assertThat(createdFormats.get(0)).isEqualTo(format);
        checkRead(content);
    }

    @Test
    public void testStorageAttachedIndex() throws Throwable
    {
        for (SSTableFormat<?, ?> format : DatabaseDescriptor.getSSTableFormats().values())
        {
            DatabaseDescriptor.setSelectedSSTableFormat(format);

            createTable("CREATE TABLE %s (pk int, ck int, val int, payload text, PRIMARY KEY (pk, ck))");
            disableCompaction();
            String index = createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");

            // partitions of several column_index_size blocks
            String payload = "x".repeat(200);
            for (int pk = 0; pk < 3; pk++)
                for (int ck = 0; ck < 100; ck++)
                    execute("INSERT INTO %s (pk, ck, val, payload) VALUES (?, ?, ?, ?)", pk, ck, ck % 25, payload);
            flush();
            execute("UPDATE %s SET val = 3 WHERE pk = 0 AND ck = 50");
            execute("DELETE FROM %s WHERE pk = 1 AND ck >= 30 AND ck < 60");
            execute("DELETE FROM %s WHERE pk = 2");
            flush();
            Assertions.assertThat(createdFormats()).containsExactly(format, format);
            checkIndexedRead();

            compact();
            Assertions.assertThat(createdFormats()).containsExactly(format);
            checkIndexedRead();

            // an index built from the sstable
            dropIndex("DROP INDEX %s." + index);
            createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
            checkIndexedRead();
        }
    }

    private void checkIndexedRead()
    {
        assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE val = 3"),
                                row(0, 3), row(0, 28), row(0, 50), row(0, 53), row(0, 78),
                                row(1, 3), row(1, 28), row(1, 78));
        assertRows(execute("SELECT ck FROM %s WHERE pk = 0 AND val = 3 AND ck > 28 AND ck < 78"), row(50), row(53));
        assertRows(execute("SELECT ck FROM %s WHERE pk = 1 AND val >= 23"), row(23), row(24), row(73), row(74), row(98), row(99));
        assertEmpty(execute("SELECT ck FROM %s WHERE pk = 2 AND val = 3"));
    }

    private List<SSTableFormat<?, ?>> createdFormats()
    {
        return ColumnFamilyStore.getIfExists(KEYSPACE, currentTable())
                                .getLiveSSTables()
                                .stream()
                                .map(sstr -> sstr.descriptor.getFormat())
                                .collect(Collectors.toList());
    }
}
