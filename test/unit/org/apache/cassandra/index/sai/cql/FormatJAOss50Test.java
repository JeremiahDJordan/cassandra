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

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.io.sstable.format.trie.TrieTableReader;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertEquals;

/**
 * Behavioral tests for format JA OSS50 key and term encoding.
 */
public class FormatJAOss50Test extends SAITester
{
    private static final WithProperties PROPERTIES = new WithProperties().set(CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE,
                                                                              StorageCompatibilityMode.NONE.name());

    @AfterClass
    public static void restoreProperties()
    {
        PROPERTIES.close();
    }

    @After
    public void resetVersion()
    {
        SAIUtil.resetCurrentVersion();
    }

    @Test
    public void testClusteringKeyBlocksMatchTrieOss50Paths() throws Throwable
    {
        SSTableFormat<?, ?> previousFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(TrieTableFormat.getInstance());
        try
        {
            SAIUtil.setCurrentVersion(Version.JA);
            createTable("CREATE TABLE %s (" +
                        "pk int, " +
                        "ck1 text, " +
                        "ck2 bigint, " +
                        "ck3 varint, " +
                        "ck4 decimal, " +
                        "ck5 frozen<tuple<int, text>>, " +
                        "s int static, " +
                        "v int, " +
                        "PRIMARY KEY (pk, ck1, ck2, ck3, ck4, ck5)) " +
                        "WITH CLUSTERING ORDER BY (ck1 ASC, ck2 DESC, ck3 ASC, ck4 DESC, ck5 ASC) " +
                        "AND memtable = 'trie'");
            disableCompaction();
            createIndex("CREATE INDEX ON %s(s) USING 'sai'");
            createIndex("CREATE INDEX ON %s(v) USING 'sai'");
            waitForTableIndexesQueryable();

            ByteBuffer omittedTrailingNull = TupleType.buildValue(new ByteBuffer[]{ Int32Type.instance.decompose(7) });
            ByteBuffer explicitTrailingNull = TupleType.buildValue(new ByteBuffer[]{ Int32Type.instance.decompose(8), null });
            ByteBuffer leadingNull = TupleType.buildValue(new ByteBuffer[]{ null, ByteBuffer.wrap("y".getBytes()) });
            ByteBuffer emptyTextField = TupleType.buildValue(new ByteBuffer[]{ Int32Type.instance.decompose(6), ByteBufferUtil.EMPTY_BYTE_BUFFER });
            ByteBuffer allNullTuple = TupleType.buildValue(new ByteBuffer[]{ null, null });
            ByteBuffer nonNullTuple = TupleType.buildValue(new ByteBuffer[]{ Int32Type.instance.decompose(9), ByteBuffer.wrap("z".getBytes()) });

            // 9-byte sign-padded varint equal to 128
            ByteBuffer paddedVarint128 = ByteBuffer.wrap(new byte[]{ 0, 0, 0, 0, 0, 0, 0, 0, (byte) 0x80 });
            BigInteger largeVarint = BigInteger.ONE.shiftLeft(70).add(BigInteger.valueOf(42));

            execute("INSERT INTO %s (pk, s) VALUES (?, ?)", 1, 999);
            execute("INSERT INTO %s (pk, ck1, ck2, ck3, ck4, ck5, v) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    1, "", Long.MIN_VALUE, BigInteger.valueOf(-129), new BigDecimal("-1.5"), allNullTuple, 10);
            execute("INSERT INTO %s (pk, ck1, ck2, ck3, ck4, ck5, v) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    1, "", 0L, BigInteger.ZERO, BigDecimal.ZERO, leadingNull, 20);
            execute("INSERT INTO %s (pk, ck1, ck2, ck3, ck4, ck5, v) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    1, "", 1L << 56, paddedVarint128, new BigDecimal("1.10"), omittedTrailingNull, 30);
            execute("INSERT INTO %s (pk, ck1, ck2, ck3, ck4, ck5, v) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    1, "a", Long.MAX_VALUE, largeVarint, new BigDecimal("1E+50"), explicitTrailingNull, 40);
            execute("INSERT INTO %s (pk, ck1, ck2, ck3, ck4, ck5, v) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    1, "a", 128L, BigInteger.valueOf(128), new BigDecimal("2.5"), emptyTextField, 45);
            execute("INSERT INTO %s (pk, ck1, ck2, ck3, ck4, ck5, v) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    1, "b", -1L, BigInteger.valueOf(127), new BigDecimal("1.1"), nonNullTuple, 50);

            flush();

            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            SSTableReader sstable = cfs.getLiveSSTables().iterator().next();
            assertThat(sstable).isInstanceOf(TrieTableReader.class);
            verifySAIVersionInUse(Version.JA);

            assertRows(execute("SELECT ck1, ck2, ck3, v FROM %s WHERE pk = 1"),
                       row("", 1L << 56, BigInteger.valueOf(128), 30),
                       row("", 0L, BigInteger.ZERO, 20),
                       row("", Long.MIN_VALUE, BigInteger.valueOf(-129), 10),
                       row("a", Long.MAX_VALUE, largeVarint, 40),
                       row("a", 128L, BigInteger.valueOf(128), 45),
                       row("b", -1L, BigInteger.valueOf(127), 50));

            assertRowsIgnoringOrder(execute("SELECT v FROM %s WHERE s = 999"),
                                    row(10), row(20), row(30), row(40), row(45), row(50));
            assertRowsIgnoringOrder(execute("SELECT ck1, ck2, v FROM %s WHERE s = 999 AND v >= 20 AND v <= 45"),
                                    row("", 0L, 20),
                                    row("", 1L << 56, 30),
                                    row("a", Long.MAX_VALUE, 40),
                                    row("a", 128L, 45));
            assertRows(execute("SELECT ck1, ck2, v FROM %s WHERE v = 30"), row("", 1L << 56, 30));
            assertRows(execute("SELECT v FROM %s ORDER BY v ASC LIMIT 6"),
                       row(10), row(20), row(30), row(40), row(45), row(50));
            assertRows(execute("SELECT v FROM %s ORDER BY v DESC LIMIT 6"),
                       row(50), row(45), row(40), row(30), row(20), row(10));
            assertRows(execute("SELECT v FROM %s WHERE s = 999 ORDER BY v DESC LIMIT 3"),
                       row(50), row(45), row(40));
        }
        finally
        {
            DatabaseDescriptor.setSelectedSSTableFormat(previousFormat);
        }
    }

    @Test
    public void testMapEntriesOss50BigintVarintTuple() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (" +
                    "pk int PRIMARY KEY, " +
                    "m_bigint map<text, bigint>, " +
                    "m_varint map<bigint, varint>, " +
                    "m_tuple map<text, frozen<tuple<int, text>>>)");
        disableCompaction();
        createIndex("CREATE INDEX idx_mb ON %s(ENTRIES(m_bigint)) USING 'sai'");
        createIndex("CREATE INDEX idx_mv ON %s(ENTRIES(m_varint)) USING 'sai'");
        createIndex("CREATE INDEX idx_mt ON %s(ENTRIES(m_tuple)) USING 'sai'");
        waitForTableIndexesQueryable();

        ByteBuffer omittedNull = TupleType.buildValue(new ByteBuffer[]{ Int32Type.instance.decompose(1) });
        ByteBuffer explicitNull = TupleType.buildValue(new ByteBuffer[]{ Int32Type.instance.decompose(1), null });
        ByteBuffer tupleTwo = TupleType.buildValue(new ByteBuffer[]{ Int32Type.instance.decompose(2), ByteBuffer.wrap("two".getBytes()) });
        ByteBuffer paddedVarint128 = ByteBuffer.wrap(new byte[]{ 0, 0, 0, 0, 0, 0, 0, 0, (byte) 0x80 });
        BigInteger largeVarint = BigInteger.ONE.shiftLeft(72).add(BigInteger.valueOf(7));

        long[] bigints = new long[]{ Long.MIN_VALUE, -129L, -1L, 0L, 1L, 127L, 128L, 1L << 55, 1L << 56, Long.MAX_VALUE };

        for (int i = 0; i < 5; i++)
        {
            execute("UPDATE %s SET m_bigint['k'] = ?, m_varint[?] = ?, m_tuple['t'] = ? WHERE pk = ?",
                    bigints[i], bigints[i], BigInteger.valueOf(bigints[i]), i % 2 == 0 ? omittedNull : tupleTwo, i);
        }

        assertMapEntriesQueries(bigints, 5, omittedNull, explicitNull, tupleTwo, paddedVarint128, largeVarint, false);
        flush();

        for (int i = 5; i < bigints.length; i++)
        {
            Object varintVal = i == 6 ? paddedVarint128 : (i == 8 ? largeVarint : BigInteger.valueOf(bigints[i]));
            execute("UPDATE %s SET m_bigint['k'] = ?, m_varint[?] = ?, m_tuple['t'] = ? WHERE pk = ?",
                    bigints[i], bigints[i], varintVal, i % 2 == 0 ? explicitNull : tupleTwo, i);
        }

        assertMapEntriesQueries(bigints, bigints.length, omittedNull, explicitNull, tupleTwo, paddedVarint128, largeVarint, true);
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertEquals(2, cfs.getLiveSSTables().size());
        verifySAIVersionInUse(Version.JA);
        assertMapEntriesQueries(bigints, bigints.length, omittedNull, explicitNull, tupleTwo, paddedVarint128, largeVarint, true);

        compact();
        assertEquals(1, cfs.getLiveSSTables().size());
        verifySAIVersionInUse(Version.JA);
        assertMapEntriesQueries(bigints, bigints.length, omittedNull, explicitNull, tupleTwo, paddedVarint128, largeVarint, true);
    }

    private void assertMapEntriesQueries(long[] bigints,
                                         int count,
                                         ByteBuffer omittedNull,
                                         ByteBuffer explicitNull,
                                         ByteBuffer tupleTwo,
                                         ByteBuffer paddedVarint128,
                                         BigInteger largeVarint,
                                         boolean hasSecondBatch) throws Throwable
    {
        for (int i = 0; i < count; i++)
        {
            assertRows(execute("SELECT pk FROM %s WHERE m_bigint['k'] = ?", bigints[i]), row(i));
            Object expectedVarint = (hasSecondBatch && i == 6) ? BigInteger.valueOf(128)
                                                               : ((hasSecondBatch && i == 8) ? largeVarint : BigInteger.valueOf(bigints[i]));
            assertRows(execute("SELECT pk FROM %s WHERE m_varint[?] = ?", bigints[i], expectedVarint), row(i));
        }

        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE m_bigint['k'] >= ? AND m_bigint['k'] <= ?", -1L, 128L),
                                hasSecondBatch ? new Object[][]{ row(2), row(3), row(4), row(5), row(6) }
                                               : new Object[][]{ row(2), row(3), row(4) });
        if (hasSecondBatch)
        {
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE m_bigint['k'] > ?", 1L << 55), row(8), row(9));
            assertRows(execute("SELECT pk FROM %s WHERE m_varint[?] = ?", 128L, paddedVarint128), row(6));
            assertRows(execute("SELECT pk FROM %s WHERE m_varint[?] > ?", 1L << 56, BigInteger.ONE.shiftLeft(70)), row(8));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE m_tuple['t'] = ?", omittedNull),
                                    row(0), row(2), row(4), row(6), row(8));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE m_tuple['t'] = ?", explicitNull),
                                    row(0), row(2), row(4), row(6), row(8));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE m_tuple['t'] = ?", tupleTwo),
                                    row(1), row(3), row(5), row(7), row(9));
        }
    }

    @Test
    public void testMixedGaAndJaSSTablesWithFrozenTuples() throws Throwable
    {
        createTable("CREATE TABLE %s (" +
                    "pk int PRIMARY KEY, " +
                    "bi bigint, " +
                    "vi varint, " +
                    "t_dec frozen<tuple<decimal, text>>, " +
                    "m_bi map<text, bigint>, " +
                    "m_tup map<text, frozen<tuple<int, text>>>)");
        disableCompaction();

        SAIUtil.setCurrentVersion(Version.GA);
        createIndex("CREATE INDEX ON %s(bi) USING 'sai'");
        createIndex("CREATE INDEX ON %s(vi) USING 'sai'");
        createIndex("CREATE INDEX ON %s(t_dec) USING 'sai'");
        createIndex("CREATE INDEX ON %s(ENTRIES(m_bi)) USING 'sai'");
        createIndex("CREATE INDEX ON %s(ENTRIES(m_tup)) USING 'sai'");
        waitForTableIndexesQueryable();

        ByteBuffer intOmitted = TupleType.buildValue(new ByteBuffer[]{ Int32Type.instance.decompose(10) });
        ByteBuffer intExplicit = TupleType.buildValue(new ByteBuffer[]{ Int32Type.instance.decompose(10), null });
        ByteBuffer decOmitted = TupleType.buildValue(new ByteBuffer[]{ DecimalType.instance.decompose(new BigDecimal("2.5")) });
        ByteBuffer decExplicit = TupleType.buildValue(new ByteBuffer[]{ DecimalType.instance.decompose(new BigDecimal("2.50")), null });
        ByteBuffer paddedVarint128 = ByteBuffer.wrap(new byte[]{ 0, 0, 0, 0, 0, 0, 0, 0, (byte) 0x80 });

        execute("UPDATE %s SET bi = ?, vi = ?, t_dec = ?, m_bi['k'] = ?, m_tup['k'] = ? WHERE pk = ?",
                100L, BigInteger.valueOf(128), decOmitted, 100L, intOmitted, 1);
        execute("UPDATE %s SET bi = ?, vi = ?, t_dec = ?, m_bi['k'] = ?, m_tup['k'] = ? WHERE pk = ?",
                1L << 56, BigInteger.valueOf(-129), decExplicit, 1L << 56, intExplicit, 2);
        flush();

        SAIUtil.setCurrentVersion(Version.JA);
        execute("UPDATE %s SET bi = ?, vi = ?, t_dec = ?, m_bi['k'] = ?, m_tup['k'] = ? WHERE pk = ?",
                100L, paddedVarint128, decExplicit, 100L, intExplicit, 3);
        execute("UPDATE %s SET bi = ?, vi = ?, t_dec = ?, m_bi['k'] = ?, m_tup['k'] = ? WHERE pk = ?",
                1L << 56, BigInteger.valueOf(-129), decOmitted, 1L << 56, intOmitted, 4);
        flush();

        execute("UPDATE %s SET bi = ?, vi = ?, t_dec = ?, m_bi['k'] = ?, m_tup['k'] = ? WHERE pk = ?",
                200L, BigInteger.valueOf(128), decExplicit, 200L, intOmitted, 5);

        verifySAIVersionInUse(Version.GA, Version.JA);
        assertMixedGaJaQueries(intOmitted, intExplicit, decOmitted, decExplicit, paddedVarint128);

        compact();
        assertEquals(1, getCurrentColumnFamilyStore().getLiveSSTables().size());
        verifySAIVersionInUse(Version.JA);
        assertMixedGaJaQueries(intOmitted, intExplicit, decOmitted, decExplicit, paddedVarint128);
    }

    private void assertMixedGaJaQueries(ByteBuffer intOmitted,
                                        ByteBuffer intExplicit,
                                        ByteBuffer decOmitted,
                                        ByteBuffer decExplicit,
                                        ByteBuffer paddedVarint128) throws Throwable
    {
        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE bi = ?", 100L), row(1), row(3));
        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE bi >= ?", 200L), row(2), row(4), row(5));
        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE vi = ?", BigInteger.valueOf(128)), row(1), row(3), row(5));
        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE vi = ?", paddedVarint128), row(1), row(3), row(5));
        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE t_dec = ?", decOmitted), row(1), row(2), row(3), row(4), row(5));
        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE t_dec = ?", decExplicit), row(1), row(2), row(3), row(4), row(5));
        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE m_bi['k'] = ?", 100L), row(1), row(3));
        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE m_bi['k'] >= ?", 200L), row(2), row(4), row(5));
        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE m_tup['k'] = ?", intOmitted), row(1), row(2), row(3), row(4), row(5));
        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE m_tup['k'] = ?", intExplicit), row(1), row(2), row(3), row(4), row(5));
    }

    @Test
    public void testOrderByDescBigintAcrossGaJaAndMemtable() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.GA);
        createTable("CREATE TABLE %s (pk int, ck bigint, v int, v_bigint bigint, PRIMARY KEY (pk, ck)) " +
                    "WITH CLUSTERING ORDER BY (ck DESC)");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(ck) USING 'sai'");
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        createIndex("CREATE INDEX ON %s(v_bigint) USING 'sai'");
        waitForTableIndexesQueryable();

        execute("INSERT INTO %s (pk, ck, v, v_bigint) VALUES (?, ?, 1, ?)", 1, Long.MIN_VALUE, Long.MIN_VALUE);
        execute("INSERT INTO %s (pk, ck, v, v_bigint) VALUES (?, ?, 1, ?)", 2, -129L, -129L);
        execute("INSERT INTO %s (pk, ck, v, v_bigint) VALUES (?, ?, 1, ?)", 1, 0L, 0L);
        execute("INSERT INTO %s (pk, ck, v, v_bigint) VALUES (?, ?, 1, ?)", 2, 128L, 128L);
        execute("INSERT INTO %s (pk, ck, v, v_bigint) VALUES (?, ?, 1, ?)", 3, 1L << 56, 1L << 56);
        flush();

        SAIUtil.setCurrentVersion(Version.JA);
        execute("INSERT INTO %s (pk, ck, v, v_bigint) VALUES (?, ?, 1, ?)", 1, -1000L, -1000L);
        execute("INSERT INTO %s (pk, ck, v, v_bigint) VALUES (?, ?, 1, ?)", 2, -1L, -1L);
        execute("INSERT INTO %s (pk, ck, v, v_bigint) VALUES (?, ?, 1, ?)", 1, 1L, 1L);
        execute("INSERT INTO %s (pk, ck, v, v_bigint) VALUES (?, ?, 1, ?)", 3, 127L, 127L);
        execute("INSERT INTO %s (pk, ck, v, v_bigint) VALUES (?, ?, 1, ?)", 3, Long.MAX_VALUE, Long.MAX_VALUE);
        flush();

        execute("INSERT INTO %s (pk, ck, v, v_bigint) VALUES (?, ?, 1, ?)", 2, -128L, -128L);
        execute("INSERT INTO %s (pk, ck, v, v_bigint) VALUES (?, ?, 1, ?)", 3, 50L, 50L);
        execute("INSERT INTO %s (pk, ck, v, v_bigint) VALUES (?, ?, 1, ?)", 1, 1L << 55, 1L << 55);

        verifySAIVersionInUse(Version.GA, Version.JA);
        assertOrderByDescBigintQueries();

        compact();
        assertEquals(1, getCurrentColumnFamilyStore().getLiveSSTables().size());
        verifySAIVersionInUse(Version.JA);
        assertOrderByDescBigintQueries();
    }

    private void assertOrderByDescBigintQueries() throws Throwable
    {
        Object[][] ascending = new Object[][]{
            row(1, Long.MIN_VALUE),
            row(1, -1000L),
            row(2, -129L),
            row(2, -128L),
            row(2, -1L),
            row(1, 0L),
            row(1, 1L),
            row(3, 50L),
            row(3, 127L),
            row(2, 128L),
            row(1, 1L << 55),
            row(3, 1L << 56),
            row(3, Long.MAX_VALUE)
        };
        Object[][] descending = new Object[ascending.length][];
        for (int i = 0; i < ascending.length; i++)
            descending[i] = ascending[ascending.length - 1 - i];

        assertRows(execute("SELECT pk, ck FROM %s ORDER BY v_bigint ASC LIMIT 20"), ascending);
        assertRows(execute("SELECT pk, ck FROM %s ORDER BY v_bigint DESC LIMIT 20"), descending);
        assertRows(execute("SELECT pk, ck FROM %s ORDER BY v_bigint ASC LIMIT 5"),
                   ascending[0], ascending[1], ascending[2], ascending[3], ascending[4]);
        assertRows(execute("SELECT pk, ck FROM %s ORDER BY v_bigint DESC LIMIT 5"),
                   descending[0], descending[1], descending[2], descending[3], descending[4]);
        assertRows(execute("SELECT pk, ck FROM %s WHERE ck >= ? AND ck <= ? ORDER BY v_bigint ASC LIMIT 10", -129L, 128L),
                   row(2, -129L), row(2, -128L), row(2, -1L), row(1, 0L), row(1, 1L), row(3, 50L), row(3, 127L), row(2, 128L));
        assertRows(execute("SELECT pk, ck FROM %s WHERE ck >= ? AND ck <= ? ORDER BY v_bigint DESC LIMIT 10", -129L, 128L),
                   row(2, 128L), row(3, 127L), row(3, 50L), row(1, 1L), row(1, 0L), row(2, -1L), row(2, -128L), row(2, -129L));
        assertRows(execute("SELECT pk, ck FROM %s ORDER BY v ASC, ck ASC LIMIT 20"), ascending);
        assertRows(execute("SELECT pk, ck FROM %s ORDER BY v ASC, ck DESC LIMIT 20"), descending);
        assertRows(execute("SELECT pk, ck FROM %s WHERE pk IN (1, 2, 3) ORDER BY ck ASC LIMIT 20"), ascending);
        assertRows(execute("SELECT pk, ck FROM %s WHERE pk IN (1, 2, 3) ORDER BY ck DESC LIMIT 20"), descending);
    }

    @Test
    public void testRuntimeGaJaVersionTransitionWithLiveMemtable() throws Throwable
    {
        String warn = Guardrails.instance.getSaiStringTermSizeWarnThreshold();
        String fail = Guardrails.instance.getSaiStringTermSizeFailThreshold();
        Guardrails.instance.setSaiStringTermSizeThreshold(null, "32KiB");
        try
        {
            // Encoded map<text, bigint> entry sizes straddle IndexContext.MAX_ON_DISK_TERM_SIZE (32766) between
            // OSS41 (fixed 8-byte bigint) and OSS50 (1-byte 0L, 9-byte Long.MAX_VALUE).
            String oss50OnlyKey = "a\0".repeat(8180) + "a".repeat(8211);
            String oss41OnlyKey = "a\0".repeat(8180) + "a".repeat(8209);

            for (Version[] transition : new Version[][]{ { Version.GA, Version.JA }, { Version.JA, Version.GA } })
            {
                Version initialVersion = transition[0];
                Version targetVersion = transition[1];

                SAIUtil.setCurrentVersion(initialVersion);
                createTable("CREATE TABLE %s (" +
                            "pk int, " +
                            "ck bigint, " +
                            "v bigint, " +
                            "m map<text, bigint>, " +
                            "td frozen<tuple<decimal, text>>, " +
                            "PRIMARY KEY (pk, ck)) " +
                            "WITH CLUSTERING ORDER BY (ck DESC)");
                disableCompaction();
                createIndex("CREATE INDEX ON %s(ck) USING 'sai'");
                createIndex("CREATE INDEX ON %s(v) USING 'sai'");
                createIndex("CREATE INDEX ON %s(ENTRIES(m)) USING 'sai'");
                createIndex("CREATE INDEX ON %s(td) USING 'sai'");
                waitForTableIndexesQueryable();

                ByteBuffer decOmitted = TupleType.buildValue(new ByteBuffer[]{ DecimalType.instance.decompose(new BigDecimal("2.5")) });
                ByteBuffer decExplicit = TupleType.buildValue(new ByteBuffer[]{ DecimalType.instance.decompose(new BigDecimal("2.50")), null });

                for (int i = 0; i < 5; i++)
                {
                    long val = (long) i * 100L;
                    execute("UPDATE %s SET v = ?, m['k'] = ?, td = ? WHERE pk = ? AND ck = ?",
                            val, val, decOmitted, i, val);
                }

                // Refresh the table's cached version while the original memtable remains live.
                SAIUtil.setCurrentVersion(targetVersion);
                for (int i = 5; i < 10; i++)
                {
                    long val = i == 9 ? (1L << 56) : (long) i * 100L;
                    execute("UPDATE %s SET v = ?, m['k'] = ?, td = ? WHERE pk = ? AND ck = ?",
                            val, val, decExplicit, i, val);
                }
                execute("UPDATE %s SET m[?] = ? WHERE pk = ? AND ck = ?", oss50OnlyKey, 0L, 10, 1000L);
                execute("UPDATE %s SET m[?] = ? WHERE pk = ? AND ck = ?", oss41OnlyKey, Long.MAX_VALUE, 11, 1100L);

                assertTransitionQueries(decOmitted, decExplicit);
                assertBoundaryEntries(initialVersion, oss50OnlyKey, oss41OnlyKey);

                flush();
                verifySAIVersionInUse(targetVersion);
                assertTransitionQueries(decOmitted, decExplicit);
                assertBoundaryEntries(targetVersion, oss50OnlyKey, oss41OnlyKey);
            }
        }
        finally
        {
            Guardrails.instance.setSaiStringTermSizeThreshold(warn, fail);
        }
    }

    private void assertBoundaryEntries(Version activeVersion, String oss50OnlyKey, String oss41OnlyKey) throws Throwable
    {
        if (activeVersion == Version.JA)
        {
            assertRows(execute("SELECT pk FROM %s WHERE m[?] = ?", oss50OnlyKey, 0L), row(10));
            assertEmpty(execute("SELECT pk FROM %s WHERE m[?] = ?", oss41OnlyKey, Long.MAX_VALUE));
        }
        else
        {
            assertEmpty(execute("SELECT pk FROM %s WHERE m[?] = ?", oss50OnlyKey, 0L));
            assertRows(execute("SELECT pk FROM %s WHERE m[?] = ?", oss41OnlyKey, Long.MAX_VALUE), row(11));
        }
    }

    private void assertTransitionQueries(ByteBuffer decOmitted, ByteBuffer decExplicit) throws Throwable
    {
        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE ck >= ? AND ck <= ?", 200L, 700L),
                                row(2), row(3), row(4), row(5), row(6), row(7));
        assertRows(execute("SELECT pk FROM %s WHERE ck = ?", 1L << 56), row(9));
        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v >= ?", 600L),
                                row(6), row(7), row(8), row(9));
        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE m['k'] >= ? AND m['k'] <= ?", 300L, 800L),
                                row(3), row(4), row(5), row(6), row(7), row(8));
        assertRows(execute("SELECT pk FROM %s WHERE m['k'] = ?", 1L << 56), row(9));
        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE td = ?", decOmitted),
                                row(0), row(1), row(2), row(3), row(4), row(5), row(6), row(7), row(8), row(9));
        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE td = ?", decExplicit),
                                row(0), row(1), row(2), row(3), row(4), row(5), row(6), row(7), row(8), row(9));
    }
}
