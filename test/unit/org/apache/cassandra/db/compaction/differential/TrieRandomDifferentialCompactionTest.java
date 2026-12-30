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

package org.apache.cassandra.db.compaction.differential;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.compaction.CompactionRealm;
import org.apache.cassandra.db.compaction.CompactionTask;
import org.apache.cassandra.db.compaction.writers.CompactionAwareWriter;
import org.apache.cassandra.db.compaction.writers.MaxSSTableSizeWriter;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_DIFFERENTIAL_EXAMPLES;
import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_DIFFERENTIAL_SEED;
import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_SSTABLE_MAX_PACKED_CELLS_SIZE;
import static org.junit.Assert.assertEquals;

/**
 * Random tables, writes, deletions and schema changes. A failure names the seed of its table, which
 * -Dcassandra.test.differential.seed takes to make it the first one.
 */
public class TrieRandomDifferentialCompactionTest extends DifferentialCompactionTester
{
    private static final int DEFAULT_EXAMPLES = 6;

    private static final String[] KEY_TYPES = { "int", "bigint", "smallint", "text", "blob", "decimal", "varint", "uuid", "boolean", "double",
                                                "timestamp", "date", "inet", "frozen<tuple<int, text>>", "frozen<list<int>>", "frozen<set<text>>" };
    private static final String[] SIMPLE_TYPES = { "int", "bigint", "smallint", "text", "blob", "decimal", "varint", "uuid", "boolean", "double",
                                                   "timestamp", "date", "inet", "frozen<tuple<int, text>>", "frozen<list<int>>", "frozen<map<text, int>>",
                                                   "vector<float, 3>", "duration" };
    private static final String[] COMPLEX_TYPES = { "set<int>", "set<text>", "set<decimal>", "map<text, int>", "map<int, text>",
                                                    "map<frozen<tuple<int, text>>, blob>", "list<int>", "list<text>" };
    private static final int[] TTLS = { 100, 5000, 1000000 };
    private static final int PACKED_SIZE_OF_SOME = 40;
    /** Limits of the size of the collections that trie sstables pack, for all, none and some of those here. */
    private static final int[] PACKED_SIZES = { 16384, 0, PACKED_SIZE_OF_SOME };
    private boolean changesPackedSize;
    private final WithProperties properties = new WithProperties();

    private boolean readThresholdsEnabled;

    @Before
    public void selectFormat()
    {
        selectSSTableFormat(TrieTableFormat.NAME);
        // reading back a whole table with a large static column goes over the thresholds of the test configuration
        readThresholdsEnabled = DatabaseDescriptor.getReadThresholdsEnabled();
        DatabaseDescriptor.setReadThresholdsEnabled(false);
    }

    @After
    public void restoreFormat()
    {
        properties.close();
        restoreSelectedFormat();
        DatabaseDescriptor.setReadThresholdsEnabled(readThresholdsEnabled);
    }

    @Test
    public void purgeNextToPartitionsWithOnlyDroppedColumns() throws Throwable
    {
        runWithEachFormat(226725488180239L);
    }

    @Test
    public void expiredInputWithDataOfDroppedColumn() throws Throwable
    {
        runWithEachFormat(32709399021679L);
    }

    private void runWithEachFormat(long seed) throws Throwable
    {
        for (String format : new String[]{ BtiFormat.NAME, TrieTableFormat.NAME })
        {
            restoreSelectedFormat();
            selectSSTableFormat(format);
            new Example(seed).run();
        }
    }

    @Test
    public void randomTables() throws Throwable
    {
        long firstSeed = TEST_DIFFERENTIAL_SEED.getLong(1);
        for (int i = 0; i < TEST_DIFFERENTIAL_EXAMPLES.getInt(DEFAULT_EXAMPLES); i++)
        {
            long seed = firstSeed + i;
            Example example = new Example(seed);
            try
            {
                example.run();
            }
            catch (Throwable t)
            {
                throw new AssertionError("failed with -D" + TEST_DIFFERENTIAL_SEED.getKey() + '=' + seed + " for " +
                                         example.schema + "\nafter\n" + example.lastStatements(), t);
            }
        }
    }

    @Override
    protected boolean comparesTries()
    {
        return true;
    }

    @Override
    protected boolean packsSameElementsAlike()
    {
        return !changesPackedSize && TRIE_SSTABLE_MAX_PACKED_CELLS_SIZE.getInt() != PACKED_SIZE_OF_SOME;
    }

    private static final class Column
    {
        final String name;
        final String type;

        Column(String name, String type)
        {
            this.name = name;
            this.type = type;
        }

        boolean isComplex()
        {
            return type.startsWith("set<") || type.startsWith("map<") || type.startsWith("list<");
        }
    }

    private final class Example
    {
        private final Random random;
        /** Another one, so that the limits don't change which table a seed gives. */
        private final Random packedSizes;
        private final DifferentialTimestamps timestamps;
        private final List<Column> partitionKey = new ArrayList<>();
        private final List<Column> clustering = new ArrayList<>();
        private final List<Column> regulars = new ArrayList<>();
        private final List<Column> statics = new ArrayList<>();
        private final int partitions;
        /** The number of values of each clustering column. */
        private final int clusterings;
        private final int deletionPercent;
        private final int ttlPercent;
        private final int valuePadding;
        private final int gcGrace;
        private final List<String> statements = new ArrayList<>();
        private final Set<String> droppedNames = new HashSet<>();
        private int nextColumn;
        private String schema;

        Example(long seed)
        {
            random = new Random(seed);
            packedSizes = new Random(seed);
            timestamps = DifferentialTimestamps.forSeed(seed);
            addColumns(partitionKey, "pk", 1 + random.nextInt(2), KEY_TYPES);
            addColumns(clustering, "ck", random.nextInt(4), KEY_TYPES);
            for (int i = 1 + random.nextInt(5); i > 0; i--)
                regulars.add(newColumn("v"));
            if (!clustering.isEmpty())
                for (int i = random.nextInt(3); i > 0; i--)
                    statics.add(newColumn("s"));
            boolean wide = random.nextInt(4) == 0;
            partitions = wide ? 1 + random.nextInt(2) : 1 + random.nextInt(12);
            clusterings = wide ? 40 : 2 + random.nextInt(8);
            deletionPercent = random.nextInt(60);
            ttlPercent = random.nextInt(3) * random.nextInt(40);
            valuePadding = random.nextInt(3) == 0 ? 1 + random.nextInt(300) : 0;
            gcGrace = random.nextInt(3) == 0 ? 0 : 3000;
        }

        private void addColumns(List<Column> columns, String prefix, int count, String[] types)
        {
            for (int i = 0; i < count; i++)
                columns.add(new Column(prefix + i, pick(types)));
        }

        private Column newColumn(String prefix)
        {
            return new Column(prefix + nextColumn++, random.nextInt(5) < 2 ? pick(COMPLEX_TYPES) : pick(SIMPLE_TYPES));
        }

        private String pick(String[] values)
        {
            return values[random.nextInt(values.length)];
        }

        private <T> T pick(List<T> values)
        {
            return values.get(random.nextInt(values.size()));
        }

        String lastStatements()
        {
            return String.join("\n", statements.subList(Math.max(0, statements.size() - 400), statements.size()));
        }

        void run() throws Throwable
        {
            changesPackedSize = packedSizes.nextBoolean();
            pickPackedSize();
            createTable();
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            cfs.disableAutoCompaction();

            int rounds = 2 + random.nextInt(4);
            int operations = random.nextInt(4) == 0 ? 600 : 5 + random.nextInt(120);
            for (int round = 0; round < rounds; round++)
            {
                if (round > 0 && random.nextInt(3) == 0)
                    changeSchema();
                for (int i = 0; i < operations; i++)
                    write();
                if (random.nextInt(8) == 0)
                    changeSchema();
                if (changesPackedSize)
                    pickPackedSize();
                run("-- flush");
                TrieRandomDifferentialCompactionTest.this.flush();
            }
            if (random.nextInt(4) == 0)
                changeSchema();
            if (cfs.getLiveSSTables().isEmpty())
                return;

            long now = FBUtilities.nowInSeconds();
            for (long later : new long[]{ now, now + 200, now + 10000, now + 2000000 })
            {
                if (changesPackedSize)
                    pickPackedSize();
                assertCursorMatchesIterator(cfs, cfs.getLiveSSTables(), taskWithFixedNow(later), cfs.gcBefore(later));
            }
            for (SSTableReader sstable : cfs.getLiveSSTables())
                assertCursorMatchesIterator(cfs, Collections.singleton(sstable), taskWithFixedNow(now + 10000), cfs.gcBefore(now + 10000));

            List<SSTableReader> subset = new ArrayList<>(cfs.getLiveSSTables());
            subset.remove(random.nextInt(subset.size()));
            if (!subset.isEmpty())
                assertCursorMatchesIterator(cfs, new HashSet<>(subset), taskWithFixedNow(now + 10000), cfs.gcBefore(now + 10000));

            Token token = cfs.getPartitioner().getRandomToken(random);
            Token minimum = cfs.getPartitioner().getMinimumToken();
            for (Range<Token> range : List.of(new Range<>(minimum, token), new Range<>(token, minimum)))
                assertCursorMatchesIterator(cfs, cfs.getLiveSSTables(), taskOver(range, now), cfs.gcBefore(now));
            assertCursorMatchesIterator(cfs, cfs.getLiveSSTables(), sizeCapped(2048, now), cfs.gcBefore(now));

            List<String> before = select(false);
            assertEquals(before, select(true));
            if (changesPackedSize)
                pickPackedSize();
            commitCompaction(cfs, cfs.getLiveSSTables(), true, cfs.gcBefore(now), () -> now);
            assertEquals(before, select(false));
            assertEquals(before, select(true));
            if (!cfs.getLiveSSTables().isEmpty())
                assertCursorMatchesIterator(cfs, cfs.getLiveSSTables(), taskWithFixedNow(now + 10000), cfs.gcBefore(now + 10000));
        }

        private void pickPackedSize()
        {
            properties.set(TRIE_SSTABLE_MAX_PACKED_CELLS_SIZE, PACKED_SIZES[packedSizes.nextInt(PACKED_SIZES.length)]);
        }

        private TaskFactory taskOver(Range<Token> range, long now)
        {
            return withFixedNow(now, (cfs, txn, gcBefore) -> new CompactionTask(cfs, txn, gcBefore, true, null)
            {
                @Override
                protected Range<Token> tokenRange()
                {
                    return range;
                }
            });
        }

        private TaskFactory sizeCapped(long maxBytes, long now)
        {
            return withFixedNow(now, (cfs, txn, gcBefore) -> new CompactionTask(cfs, txn, gcBefore, true, null)
            {
                @Override
                public CompactionAwareWriter getCompactionAwareWriter(CompactionRealm realm, Directories directories, Set<SSTableReader> nonExpiredSSTables)
                {
                    return new MaxSSTableSizeWriter(realm, directories, transaction, nonExpiredSSTables, maxBytes, 0, true);
                }
            });
        }

        /** The rows of every partition, sorted, as the order of the partitions does not matter. */
        private List<String> select(boolean reversed) throws Throwable
        {
            List<String> rows = new ArrayList<>();
            for (int i = 0; i < partitions; i++)
            {
                String order = !reversed || clustering.isEmpty() ? "" : " ORDER BY ck0 " + (descending(0) ? "ASC" : "DESC");
                Object[][] result = getRows(TrieRandomDifferentialCompactionTest.this.execute("SELECT * FROM %s WHERE " + partition(i) + order));
                for (Object[] row : result)
                    rows.add(java.util.Arrays.deepToString(row));
            }
            Collections.sort(rows);
            return rows;
        }

        private boolean descending(int column)
        {
            return schema.contains("ck" + column + " DESC");
        }

        private void createTable()
        {
            StringBuilder sb = new StringBuilder("CREATE TABLE %s (");
            for (List<Column> columns : List.of(partitionKey, clustering, regulars))
                for (Column column : columns)
                    sb.append(column.name).append(' ').append(column.type).append(", ");
            for (Column column : statics)
                sb.append(column.name).append(' ').append(column.type).append(" static, ");
            sb.append("PRIMARY KEY ((").append(names(partitionKey)).append(')');
            if (!clustering.isEmpty())
                sb.append(", ").append(names(clustering));
            sb.append(")) WITH bloom_filter_fp_chance = 0.0001 AND gc_grace_seconds = ").append(gcGrace);
            if (random.nextBoolean())
                sb.append(" AND compression = {'enabled': 'false'}");
            if (!clustering.isEmpty())
            {
                sb.append(" AND CLUSTERING ORDER BY (");
                for (int i = 0; i < clustering.size(); i++)
                    sb.append(i == 0 ? "" : ", ").append("ck").append(i).append(random.nextInt(3) == 0 ? " DESC" : " ASC");
                sb.append(')');
            }
            schema = sb.toString();
            TrieRandomDifferentialCompactionTest.this.createTable(schema);
        }

        private String names(List<Column> columns)
        {
            List<String> names = new ArrayList<>();
            for (Column column : columns)
                names.add(column.name);
            return String.join(", ", names);
        }

        private void run(String statement)
        {
            statements.add(statement);
            if (!statement.startsWith("--"))
                TrieRandomDifferentialCompactionTest.this.execute(statement);
        }

        private void changeSchema()
        {
            boolean isStatic = !statics.isEmpty() && random.nextInt(3) == 0;
            List<Column> columns = isStatic ? statics : regulars;
            int chosen = random.nextInt(columns.size());
            // a column can't be dropped again with an older timestamp
            if (columns.size() > 1 && random.nextInt(4) != 0 && droppedNames.add(columns.get(chosen).name))
            {
                Column dropped = columns.remove(chosen);
                Long timestamp = timestamps.next();
                alter("ALTER TABLE %s DROP " + dropped.name + (timestamp == null || random.nextBoolean() ? "" : " USING TIMESTAMP " + timestamp));
                if (random.nextBoolean())
                {
                    alter("ALTER TABLE %s ADD " + dropped.name + ' ' + dropped.type + (isStatic ? " static" : ""));
                    columns.add(dropped);
                }
            }
            else
            {
                Column added = newColumn(isStatic ? "s" : "v");
                alter("ALTER TABLE %s ADD " + added.name + ' ' + added.type + (isStatic ? " static" : ""));
                columns.add(added);
            }
        }

        private void alter(String statement)
        {
            statements.add(statement);
            alterTable(statement);
        }

        private String partition(int i)
        {
            StringBuilder sb = new StringBuilder();
            for (int c = 0; c < partitionKey.size(); c++)
                sb.append(c == 0 ? "" : " AND ").append(partitionKey.get(c).name).append(" = ")
                  .append(keyValue(partitionKey.get(c).type, c == 0 || !partitionKey.get(0).type.equals("boolean") ? i : i / 2, false));
            return sb.toString();
        }

        private String clustering(int count)
        {
            StringBuilder sb = new StringBuilder();
            for (int c = 0; c < count; c++)
                sb.append(" AND ck").append(c).append(" = ").append(keyValue(clustering.get(c).type, random.nextInt(clusterings), true));
            return sb.toString();
        }

        private String usingTimestamp(boolean nonNegative)
        {
            Long timestamp = nonNegative ? timestamps.nextNonNegative() : timestamps.next();
            return timestamp == null ? "" : " USING TIMESTAMP " + timestamp;
        }

        private void write()
        {
            if (random.nextInt(100) < deletionPercent)
                delete();
            else if (random.nextBoolean())
                insert();
            else
                update();
        }

        private String withTTL(String using)
        {
            if (random.nextInt(100) >= ttlPercent)
                return using;
            return using + (using.isEmpty() ? " USING" : " AND") + " TTL " + TTLS[random.nextInt(TTLS.length)];
        }

        private void insert()
        {
            String where = partition(random.nextInt(partitions));
            boolean staticOnly = !statics.isEmpty() && random.nextInt(10) == 0;
            if (!staticOnly)
                where += clustering(clustering.size());
            StringBuilder names = new StringBuilder();
            StringBuilder values = new StringBuilder();
            for (String restriction : where.split(" AND (?=pk|ck)"))
            {
                int equals = restriction.indexOf(" = ");
                names.append(names.length() == 0 ? "" : ", ").append(restriction, 0, equals);
                values.append(values.length() == 0 ? "" : ", ").append(restriction.substring(equals + 3));
            }
            boolean any = false;
            for (List<Column> columns : List.of(statics, staticOnly ? Collections.<Column>emptyList() : regulars))
            {
                for (Column column : columns)
                {
                    if (random.nextInt(3) == 0 && (any || !staticOnly))
                        continue;
                    any = true;
                    names.append(", ").append(column.name);
                    values.append(", ").append(random.nextInt(8) == 0 ? "null" : value(column.type));
                }
            }
            run("INSERT INTO %s (" + names + ") VALUES (" + values + ')' + withTTL(usingTimestamp(false)));
        }

        private void update()
        {
            boolean isStatic = !statics.isEmpty() && random.nextInt(4) == 0;
            List<String> assignments = new ArrayList<>();
            List<Column> columns = isStatic ? statics : regulars;
            for (Column column : columns)
                if (assignments.isEmpty() || random.nextInt(3) == 0)
                    assignments.add(assignment(column));
            run("UPDATE %s" + withTTL(usingTimestamp(false)) + " SET " + String.join(", ", assignments) + " WHERE " +
                partition(random.nextInt(partitions)) + (isStatic ? "" : clustering(clustering.size())));
        }

        private String assignment(Column column)
        {
            String name = column.name;
            if (!column.isComplex() || random.nextInt(4) == 0)
                return name + " = " + (random.nextInt(8) == 0 ? "null" : value(column.type));
            if (column.type.startsWith("map<") && random.nextBoolean())
            {
                String[] types = mapTypes(column.type);
                return name + '[' + value(types[0]) + "] = " + (random.nextInt(4) == 0 ? "null" : value(types[1]));
            }
            if (column.type.startsWith("set<") && random.nextInt(3) == 0)
                return name + " = " + name + " - " + value(column.type);
            return name + " = " + name + " + " + value(column.type);
        }

        private void delete()
        {
            String partition = partition(random.nextInt(partitions));
            int kind = random.nextInt(10);
            if (kind == 0)
            {
                run("DELETE FROM %s" + usingTimestamp(true) + " WHERE " + partition);
            }
            else if (kind < 4 && !clustering.isEmpty())
            {
                int prefix = random.nextInt(clustering.size());
                String restrictions = clustering(prefix);
                Column next = clustering.get(prefix);
                int shape = random.nextInt(4);
                if (shape != 0)
                    restrictions += " AND " + next.name + pick(new String[]{ " > ", " >= " }) + keyValue(next.type, random.nextInt(clusterings), true);
                if (shape != 1)
                    restrictions += " AND " + next.name + pick(new String[]{ " < ", " <= " }) + keyValue(next.type, random.nextInt(clusterings), true);
                run("DELETE FROM %s" + usingTimestamp(true) + " WHERE " + partition + restrictions);
            }
            else if (kind < 7)
            {
                run("DELETE FROM %s" + usingTimestamp(true) + " WHERE " + partition + clustering(clustering.size()));
            }
            else
            {
                boolean isStatic = !statics.isEmpty() && random.nextInt(4) == 0;
                Column column = pick(isStatic ? statics : regulars);
                String element = "";
                if (column.type.startsWith("map<") && random.nextBoolean())
                    element = '[' + value(mapTypes(column.type)[0]) + ']';
                run("DELETE " + column.name + element + " FROM %s" + usingTimestamp(true) + " WHERE " + partition +
                    (isStatic ? "" : clustering(clustering.size())));
            }
        }

        private String[] mapTypes(String type)
        {
            int comma = type.lastIndexOf(", ");
            return new String[]{ type.substring("map<".length(), comma), type.substring(comma + 2, type.length() - 1) };
        }

        private String value(String type)
        {
            if (type.startsWith("frozen<") && !type.startsWith("frozen<tuple"))
                type = type.substring("frozen<".length(), type.length() - 1);
            int size = random.nextInt(8) == 0 ? 0 : 1 + random.nextInt(4);
            List<String> elements = new ArrayList<>();
            if (type.startsWith("set<") || type.startsWith("list<"))
            {
                String elementType = type.substring(type.indexOf('<') + 1, type.length() - 1);
                for (int i = 0; i < size; i++)
                    elements.add(value(elementType));
                return type.startsWith("set<") ? '{' + String.join(", ", new HashSet<>(elements)) + '}' : '[' + String.join(", ", elements) + ']';
            }
            if (type.startsWith("map<"))
            {
                String[] types = mapTypes(type);
                Set<String> keys = new HashSet<>();
                for (int i = 0; i < size; i++)
                {
                    String key = value(types[0]);
                    if (keys.add(key))
                        elements.add(key + ": " + value(types[1]));
                }
                return '{' + String.join(", ", elements) + '}';
            }
            if (type.startsWith("vector<"))
                return "[" + random.nextInt(3) + ".5, 0, " + random.nextInt(3) + ']';
            if (type.equals("duration"))
                return random.nextInt(5) + "h3m";
            if (type.equals("text") && valuePadding > 0)
                return '\'' + "p".repeat(random.nextInt(valuePadding)) + random.nextInt(4) + '\'';
            return keyValue(type, random.nextInt(6), true);
        }

        /** The i-th literal of a type; some have more bytes, a zero byte or no bytes. */
        private String keyValue(String type, int i, boolean allowEmpty)
        {
            switch (type)
            {
                case "int":
                case "bigint":
                case "smallint":
                    return Integer.toString(i % 3 == 0 ? -i * 300 : i);
                case "varint":
                    return i % 3 == 0 ? i + "00000000000000000000" + i : Integer.toString(-i);
                case "decimal":
                    return i % 3 == 0 ? i + ".25" : i % 3 == 1 ? -i + "0000" : "0.000" + (i + 1);
                case "double":
                    return (i % 2 == 0 ? "-" : "") + i + ".5";
                case "text":
                    return i == 0 && allowEmpty ? "''" : "'" + (i % 3 == 0 ? "é\u0001" : "a".repeat(i % 5)) + i + "'";
                case "blob":
                    return i == 0 && allowEmpty ? "0x" : "0x" + (i % 3 == 0 ? "00" : i % 3 == 1 ? "ff" : "00ff00") + String.format("%02x", i);
                case "uuid":
                    return String.format("%08x-0000-%d000-8000-%012x", i * 77777, i % 2 == 0 ? 1 : 4, i);
                case "boolean":
                    return i % 2 == 0 ? "true" : "false";
                case "timestamp":
                    return Long.toString((i - 2) * 86400123L);
                case "date":
                    return String.format("'20%02d-01-%02d'", i, 1 + i % 28);
                case "inet":
                    return i % 2 == 0 ? "'10.0.0." + i + "'" : "'2001:db8::" + i + "'";
                case "frozen<tuple<int, text>>":
                    return "(" + i / 2 + ", " + (i % 5 == 4 ? "null" : "'t" + i + "'") + ')';
                case "frozen<list<int>>":
                    return i == 0 ? "[]" : i % 2 == 0 ? "[" + i + ']' : "[" + i / 2 + ", " + i + ']';
                case "frozen<set<text>>":
                    return i == 0 ? "{}" : i % 2 == 0 ? "{'" + i + "'}" : "{'" + i / 2 + "', 'z" + i + "'}";
                default:
                    throw new AssertionError(type);
            }
        }
    }
}
