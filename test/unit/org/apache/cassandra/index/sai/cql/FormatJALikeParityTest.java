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

import java.text.Normalizer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.regex.Pattern;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.cache.ChunksInUse;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.ComponentsBuildId;
import org.apache.cassandra.index.sai.disk.format.SSTableIndexComponentsState;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Differential CQL parity tests comparing SAI {@code LIKE} queries across format JA (uncompressed,
 * LZ4, Zstd), format GA, mixed GA+JA SSTables with live memtable mutations, and unindexed tables
 * evaluated with {@code ALLOW FILTERING}. {@link FormatJALikeParityNetworkStorageTest} runs them without mapped files.
 */
public class FormatJALikeParityTest extends SAITester
{
    private StorageCompatibilityMode savedMode;

    @Before
    public void saveDefaults()
    {
        savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
    }

    @After
    public void restoreDefaults()
    {
        SAIUtil.resetCurrentVersion();
        SegmentBuilder.updateLastValidSegmentRowId(-1L);
        if (savedMode != null)
            DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
        if (ChunkCache.instance != null)
            ChunkCache.instance.clear();
        ChunksInUse.assertNone();
    }

    @Test
    public void testDifferentialLikeParityAcrossGAJAMixedAndMemtable() throws Throwable
    {
        List<RowData> batch1 = buildBatch1();
        List<RowData> batch2 = buildBatch2();
        List<RowData> memtableMutations = buildMemtableMutations();

        String unindexed = createTable("CREATE TABLE %s (pk int, ck text, v text, PRIMARY KEY (pk, ck)) WITH CLUSTERING ORDER BY (ck DESC)");
        populateUnindexed(unindexed, batch1, batch2, memtableMutations);

        String gaTable = createAndPopulateTable(Version.GA, null, batch1, batch2, memtableMutations, false);
        String jaUncomp = createAndPopulateTable(Version.JA, null, batch1, batch2, memtableMutations, false);
        String jaLz4 = createAndPopulateTable(Version.JA, "{\"class\": \"LZ4Compressor\"}", batch1, batch2, memtableMutations, false);
        String jaZstd = createAndPopulateTable(Version.JA, "{\"class\": \"ZstdCompressor\", \"compression_level\": 1}", batch1, batch2, memtableMutations, false);
        String mixedGaJa = createAndPopulateTable(Version.GA, null, batch1, batch2, memtableMutations, true);

        // Verify mixed table actually has both GA and JA SSTable index components alongside memtable data.
        ColumnFamilyStore mixedCfs = getCurrentColumnFamilyStore();
        String vIdxName = mixedCfs.indexManager.listIndexes().stream()
                                               .map(i -> i.getIndexMetadata().name)
                                               .filter(n -> n.contains("_v_"))
                                               .findFirst()
                                               .orElseThrow(AssertionError::new);
        int gaSSTables = 0;
        int jaSSTables = 0;
        for (SSTableReader sstable : mixedCfs.getLiveSSTables())
        {
            ComponentsBuildId build = SSTableIndexComponentsState.of(sstable).perIndexBuild(vIdxName);
            assertThat(build).isNotNull();
            if (build.version().equals(Version.GA))
                gaSSTables++;
            else if (build.version().equals(Version.JA))
                jaSSTables++;
        }
        assertThat(gaSSTables).isGreaterThan(0);
        assertThat(jaSSTables).isGreaterThan(0);

        String[] unorderedHits = new String[]
        {
            "SELECT pk, ck FROM %s WHERE v LIKE 'https://tenant-01.example.com/%%'",
            "SELECT pk, ck FROM %s WHERE v LIKE '%%item-0042'",
            "SELECT pk, ck FROM %s WHERE v LIKE '%%proj-02%%'",
            "SELECT pk, ck FROM %s WHERE v LIKE 'a_b%%c_d'",
            "SELECT pk, ck FROM %s WHERE v LIKE '_'",
            "SELECT pk, ck FROM %s WHERE v LIKE '__'",
            "SELECT pk, ck FROM %s WHERE v LIKE '%%_%%'",
            "SELECT pk, ck FROM %s WHERE v LIKE 'exact-shared-term'",
            "SELECT pk, ck FROM %s WHERE v LIKE '日_本'",
            "SELECT pk, ck FROM %s WHERE v LIKE '%%😀%%'",
            "SELECT pk, ck FROM %s WHERE v LIKE 'caf_'",
            "SELECT pk, ck FROM %s WHERE v LIKE 'esc!_%%' ESCAPE '!'",
            "SELECT pk, ck FROM %s WHERE v LIKE '%%!%%%%' ESCAPE '!'",
            "SELECT pk, ck FROM %s WHERE v LIKE 'esc!!_' ESCAPE '!'",
            "SELECT pk, ck FROM %s WHERE v LIKE '%%a.b*c+d?%%'",
            "SELECT pk, ck FROM %s WHERE v LIKE '%%[x](y)%%'",
            "SELECT pk, ck FROM %s WHERE v LIKE 'mem_updated_%%'",
            "SELECT pk, ck FROM %s WHERE ck LIKE '%%_003_'",
            "SELECT pk, ck FROM %s WHERE ck LIKE 'ck_02%%'",
            "SELECT pk, ck FROM %s WHERE ck LIKE '%%_015%%'"
        };

        String[] orderedHits = new String[]
        {
            "SELECT pk, ck, v FROM %s WHERE v LIKE 'https://tenant-02.example.com/%%' ORDER BY v ASC LIMIT 12",
            "SELECT pk, ck, v FROM %s WHERE v LIKE 'https://tenant-02.example.com/%%' ORDER BY v DESC LIMIT 12",
            "SELECT pk, ck, v FROM %s WHERE v LIKE '%%proj-01%%' ORDER BY v ASC LIMIT 12",
            "SELECT pk, ck, v FROM %s WHERE v LIKE '%%proj-01%%' ORDER BY v DESC LIMIT 12",
            "SELECT pk, ck, v FROM %s WHERE v LIKE '%%item-005_' ORDER BY v ASC LIMIT 10",
            "SELECT pk, ck, v FROM %s WHERE v LIKE '%%item-005_' ORDER BY v DESC LIMIT 10",
            "SELECT pk, ck, v FROM %s WHERE v LIKE 'a_b%%c_d' ORDER BY v ASC LIMIT 10",
            "SELECT pk, ck, v FROM %s WHERE v LIKE 'a_b%%c_d' ORDER BY v DESC LIMIT 10",
            "SELECT pk, ck, v FROM %s WHERE v LIKE '_' ORDER BY v ASC LIMIT 10",
            "SELECT pk, ck, v FROM %s WHERE v LIKE '_' ORDER BY v DESC LIMIT 10"
        };

        String[] misses = new String[]
        {
            "SELECT pk, ck FROM %s WHERE v LIKE '%%definitely-missing%%'",
            "SELECT pk, ck FROM %s WHERE v LIKE 'zzz_absent_%%'",
            "SELECT pk, ck FROM %s WHERE v LIKE 'deleted-only-marker%%'",
            "SELECT pk, ck FROM %s WHERE v LIKE '%%overwritten-old-marker%%'"
        };

        String[] indexedTables = new String[]{ gaTable, jaUncomp, jaLz4, jaZstd, mixedGaJa };
        assertUnorderedParityAgainstUnindexed(unindexed, indexedTables, unorderedHits, misses);
        assertOrderedParityAgainstGA(gaTable, new String[]{ jaUncomp, jaLz4, jaZstd, mixedGaJa }, orderedHits);

        // Compact mixed GA+JA+memtable to JA and re-verify full parity.
        SAIUtil.setCurrentVersion(Version.JA);
        FormatJAParityTest.compactWithMode(this, savedMode);
        assertUnorderedParityAgainstUnindexed(unindexed, new String[]{ mixedGaJa }, unorderedHits, misses);
        assertOrderedParityAgainstGA(gaTable, new String[]{ mixedGaJa }, orderedHits);
    }

    @Test
    public void testTokenPatternsAndNormalizedRanges() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.GA);
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, body varchar, name text)");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(body) USING 'sai' WITH OPTIONS = {'index_analyzer': "
                    + "'{\"tokenizer\":{\"name\":\"whitespace\"},"
                    + "\"charFilters\":[{\"name\":\"patternreplace\",\"args\":{\"pattern\":\"@\",\"replacement\":\"o\"}}],"
                    + "\"filters\":[{\"name\":\"lowercase\"},{\"name\":\"asciifolding\"}]}'}");
        createIndex("CREATE INDEX ON %s(name) USING 'sai' WITH OPTIONS = "
                    + "{'case_sensitive':'false', 'ascii':'true', 'normalize':'true', 'query_analyzer':'whitespace'}");

        Map<Integer, String> bodies = new HashMap<>();
        Map<Integer, String> names = new HashMap<>();
        String[] text = { "red SHÓE shoelace", "fresh SHOT", "Sh oe", "blue shoes", "red s_oe",
                          "fresh s%oe", "red S😀OE", "red boots", "black SHOE", "red SHOES" };
        String[] cities = { "Ávila", "boston", "CAFE\u0301", "Dublin", "Évora", "frankfurt", "Lima", "Málaga", "Oslo", "Zürich" };
        for (int batch = 0; batch < 2; batch++)
        {
            if (batch == 1)
                SAIUtil.setCurrentVersion(Version.JA);
            for (int i = batch * 100; i < (batch + 1) * 100; i++)
            {
                String body = text[i % text.length] + " term" + i;
                String name = cities[i % cities.length] + " " + i;
                execute("INSERT INTO %s (pk, body, name) VALUES (?, ?, ?)", i, body, name);
                bodies.put(i, body);
                names.put(i, name);
            }
            assertAnalyzedResults(bodies, names);
            flush();
            assertAnalyzedResults(bodies, names);
        }

        for (int pk : new int[]{ 0, 100 })
        {
            execute("UPDATE %s SET body = 'old boots', name = 'Zulu' WHERE pk = ?", pk);
            execute("UPDATE %s SET name = ? WHERE pk = ?", "Zulu " + pk, pk);
            bodies.put(pk, "old boots");
            names.put(pk, "Zulu " + pk);
            execute("DELETE FROM %s WHERE pk = ?", pk + 1);
            bodies.remove(pk + 1);
            names.remove(pk + 1);
            execute("DELETE body FROM %s WHERE pk = ?", pk + 3);
            bodies.remove(pk + 3);
            execute("DELETE name FROM %s WHERE pk = ?", pk + 4);
            names.remove(pk + 4);
        }
        assertAnalyzedResults(bodies, names);
        flush();
        FormatJAParityTest.compactWithMode(this, savedMode);
        assertAnalyzedResults(bodies, names);
    }

    private void assertAnalyzedResults(Map<Integer, String> bodies, Map<Integer, String> names) throws Throwable
    {
        String[][] patterns = { { "SHÓ%", "sho.*" }, { "sh@%", "sho.*" }, { "%OÉ", ".*oe" }, { "%hO%", ".*ho.*" },
                                { "S_OE", "s.oe" }, { "Sh%E", "sh.*e" }, { "shoe", "shoe" },
                                { "s\\_oe", "s_oe" }, { "s\\%oe", "s%oe" }, { "sh oe", "sh oe" },
                                { "term1_3", "term1.3" } };
        for (String[] pair : patterns)
        {
            Pattern regex = Pattern.compile(pair[1]);
            List<Object[]> expected = new ArrayList<>();
            for (Map.Entry<Integer, String> entry : bodies.entrySet())
            {
                if (Arrays.stream(fold(entry.getValue()).split(" ")).anyMatch(term -> regex.matcher(term).matches()))
                    expected.add(row(entry.getKey()));
            }
            String clause = " FROM %s WHERE body TOKEN_LIKE ? ESCAPE ?";
            assertRowsIgnoringOrder(execute("SELECT pk" + clause, pair[0], "\\"), expected.toArray(new Object[0][]));
            assertRows(execute("SELECT count(*)" + clause, pair[0], "\\"), row((long) expected.size()));
        }

        List<Integer> ordered = new ArrayList<>(names.keySet());
        ordered.sort(Comparator.comparing(pk -> fold(names.get(pk))));
        for (String direction : List.of("ASC", "DESC"))
        {
            if (direction.equals("DESC"))
                Collections.reverse(ordered);
            String order = " ORDER BY NORMALIZED(name) " + direction + " LIMIT 17";
            assertRows(execute("SELECT name FROM %s" + order),
                       ordered.stream().limit(17).map(pk -> row(names.get(pk))).toArray(Object[][]::new));
            Object[][] shoes = ordered.stream().filter(pk -> bodies.containsKey(pk) && fold(bodies.get(pk)).contains(" sho"))
                                      .limit(17).map(pk -> row(pk)).toArray(Object[][]::new);
            for (String plan : List.of(FILTER_THEN_SORT, SORT_THEN_FILTER))
                assertRows(execute("SELECT pk FROM %s WHERE body TOKEN_LIKE ?" + order + plan, "sho%"), shoes);

            List<Object[]> range = new ArrayList<>();
            for (int pk : ordered)
            {
                String value = fold(names.get(pk));
                if (value.compareTo("cafe 2") >= 0 && value.compareTo("malaga") < 0)
                    range.add(row(pk));
            }
            String query = "SELECT pk FROM %s WHERE NORMALIZED(name) >= ? AND NORMALIZED(name) < ?";
            assertRowsIgnoringOrder(execute(query, "CAFÉ 2", "MÁLAGA"), range.toArray(new Object[0][]));
            assertRows(execute(query + order, "CAFÉ 2", "MÁLAGA"), range.stream().limit(17).toArray(Object[][]::new));
        }
    }

    private static String fold(String value)
    {
        return Normalizer.normalize(value.toLowerCase(Locale.ROOT), Normalizer.Form.NFD).replaceAll("\\p{M}", "");
    }

    @Test
    public void testTokenPatternCompositionAndValidation() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, body text, normalized text, token_like int, v vector<float, 2>, name text)");
        createIndex("CREATE INDEX ON %s(body) USING 'sai' WITH OPTIONS = {'index_analyzer':'standard'}");
        createIndex("CREATE INDEX ON %s(normalized) USING 'sai'");
        createIndex("CREATE INDEX ON %s(token_like) USING 'sai'");
        createIndex("CREATE INDEX ON %s(name) USING 'sai' WITH OPTIONS = {'case_sensitive':'false'}");
        execute("INSERT INTO %s (pk, body, normalized, token_like, name) VALUES (1, 'RED shoe', 'SHOE', 1, 'Apple')");
        execute("INSERT INTO %s (pk, body, normalized, token_like, name) VALUES (2, 'blue shoe', 'shoe', 2, 'Zoo')");
        execute("INSERT INTO %s (pk, body, normalized, token_like, name) VALUES (3, 'red boots', 'boots', 3, 'bee')");
        flush();
        assertRows(execute("SELECT pk FROM %s WHERE body TOKEN_LIKE ? ORDER BY body BM25 OF 'red' LIMIT 3", "SHO%"), row(1));
        assertRows(execute("SELECT pk FROM %s WHERE body TOKEN_LIKE ? AND token_like = 2", "sh_e"), row(2));
        assertRows(execute("SELECT pk FROM %s WHERE body TOKEN_LIKE ? AND body TOKEN_LIKE ?", "sh_e", "r%"), row(1));
        assertRows(execute("SELECT pk FROM %s WHERE body : 'red' AND body TOKEN_LIKE ?", "sh_e"), row(1));
        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE body TOKEN_LIKE ? OR token_like = 3", "sh_e"),
                                row(1), row(2), row(3));
        assertRows(execute("SELECT pk FROM %s WHERE NORMALIZED(name) > 'APPLE' AND NORMALIZED(name) <= 'BEE'"), row(3));
        assertRows(execute("SELECT pk FROM %s WHERE normalized LIKE ?", "sh%"), row(2));
        assertRows(execute("SELECT pk FROM %s WHERE name TOKEN_LIKE ?", "APP%"), row(1));
        assertRows(execute("SELECT pk FROM %s WHERE name > 'a' ALLOW FILTERING"), row(3));

        String patterns = "SELECT pk FROM %s WHERE name TOKEN_LIKE '%%e' AND name TOKEN_LIKE '%%e%%'";
        assertRowsIgnoringOrder(execute(patterns), row(1), row(3));
        assertRows(execute(patterns + " ORDER BY NORMALIZED(name) LIMIT 5"), row(1), row(3));
        assertRows(execute(patterns + " AND name TOKEN_LIKE 'B%%' ORDER BY NORMALIZED(name) DESC LIMIT 5"), row(3));
        assertRows(execute("SELECT pk FROM %s WHERE name : 'BEE' AND name TOKEN_LIKE 'b%%' ORDER BY NORMALIZED(name) LIMIT 5"), row(3));
        assertRows(execute("SELECT pk FROM %s WHERE name TOKEN_LIKE 'a%%' AND name : 'APPLE' ORDER BY NORMALIZED(name) LIMIT 5"), row(1));

        for (String pattern : List.of("", "%", "%%"))
            assertInvalidMessage("TOKEN_LIKE value can't be empty", "SELECT pk FROM %s WHERE body TOKEN_LIKE ?", pattern);
        assertInvalidMessage("Invalid pattern for TOKEN_LIKE restriction on column body",
                             "SELECT pk FROM %s WHERE body TOKEN_LIKE ?", "%a" + "_".repeat(12) + "b%");
        assertInvalidMessage("Invalid null or unset value for TOKEN_LIKE on column body",
                             "SELECT pk FROM %s WHERE body TOKEN_LIKE ?", unset());
        assertInvalidMessage("ESCAPE for TOKEN_LIKE on column body must be a single character",
                             "SELECT pk FROM %s WHERE body TOKEN_LIKE 'shoe' ESCAPE '!!'");
        assertInvalidMessage("The escape character of a TOKEN_LIKE pattern must be followed by '%', '_' or itself",
                             "SELECT pk FROM %s WHERE body TOKEN_LIKE ? ESCAPE '!'", "s!x");
        assertInvalidMessage("TOKEN_LIKE pattern can't end with its escape character",
                             "SELECT pk FROM %s WHERE body TOKEN_LIKE ? ESCAPE '!'", "s!");
        for (String column : List.of("normalized", "token_like", "v"))
            assertInvalidThrow(InvalidRequestException.class, "SELECT pk FROM %s WHERE " + column + " TOKEN_LIKE 'shoe' ALLOW FILTERING");
        for (String column : List.of("body", "normalized"))
        {
            assertInvalidThrow(InvalidRequestException.class, "SELECT pk FROM %s WHERE NORMALIZED(" + column + ") < 'm' ALLOW FILTERING");
            assertInvalidThrow(InvalidRequestException.class, "SELECT pk FROM %s ORDER BY NORMALIZED(" + column + ") LIMIT 1");
        }
        assertInvalidThrow(InvalidRequestException.class, "SELECT pk FROM %s WHERE name LIKE 'Apple' ALLOW FILTERING");
        assertInvalidThrow(InvalidRequestException.class, "SELECT pk FROM %s ORDER BY name LIMIT 1");
    }

    @Test
    public void testRawAndNormalizedIndexesOnOneColumn() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, name text)");
        createIndex("CREATE INDEX ON %s(name) USING 'sai'");
        createIndex("CREATE INDEX ON %s(name) USING 'sai' WITH OPTIONS = {'case_sensitive':'false'}");
        execute("INSERT INTO %s (pk, name) VALUES (1, 'apple')");
        execute("INSERT INTO %s (pk, name) VALUES (2, 'Banana')");
        execute("INSERT INTO %s (pk, name) VALUES (3, 'cherry')");
        execute("INSERT INTO %s (pk, name) VALUES (4, 'Date')");
        execute("INSERT INTO %s (pk, name) VALUES (5, 'BANANA split')");

        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE name < 'a'"), row(2), row(4), row(5));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE name > 'a'"), row(1), row(3));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE name LIKE 'Ban%%'"), row(2));
            assertRows(execute("SELECT pk FROM %s ORDER BY name LIMIT 5"), row(5), row(2), row(4), row(1), row(3));

            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE NORMALIZED(name) < 'C'"), row(1), row(2), row(5));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE NORMALIZED(name) > 'c'"), row(3), row(4));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE name TOKEN_LIKE 'Ban%%'"), row(2), row(5));
            assertRows(execute("SELECT pk FROM %s ORDER BY NORMALIZED(name) LIMIT 5"), row(1), row(2), row(5), row(3), row(4));
        });
    }

    @Test
    public void testNormalizedRangeComposition() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, name text)");
        createIndex("CREATE INDEX ON %s(name) USING 'sai' WITH OPTIONS = {'case_sensitive':'false'}");
        execute("INSERT INTO %s (pk, name) VALUES (1, 'Apple')");
        execute("INSERT INTO %s (pk, name) VALUES (2, 'Zoo')");
        execute("INSERT INTO %s (pk, name) VALUES (3, 'bee')");
        execute("INSERT INTO %s (pk, name) VALUES (4, 'Bob')");

        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE NORMALIZED(name) < 'b' OR NORMALIZED(name) > 'y'"), row(1), row(2));

            for (String where : List.of("NORMALIZED(name) >= 'B' AND name != 'Bob'",
                                        "name != 'Bob' AND NORMALIZED(name) >= 'B'",
                                        "NORMALIZED(name) >= 'B' AND name NOT IN ('Bob')"))
            {
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE " + where + " ALLOW FILTERING"), row(2), row(3));
                assertRows(execute("SELECT pk FROM %s WHERE " + where + " AND NORMALIZED(name) < 'C' ALLOW FILTERING"), row(3));
                assertInvalidMessage("ALLOW FILTERING", "SELECT pk FROM %s WHERE " + where);
            }

            for (String where : List.of("NORMALIZED(name) >= 'b' AND name < 'z'", "name < 'z' AND NORMALIZED(name) >= 'b'"))
                assertInvalidMessage("Cannot mix raw and NORMALIZED bounds on name", "SELECT pk FROM %s WHERE " + where + " ALLOW FILTERING");
        });
    }

    @Test
    public void testNormalizedColumnKinds() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (pk int, ck text, s text static, a ascii, PRIMARY KEY (pk, ck))");
        for (String column : List.of("ck", "s", "a"))
            createIndex("CREATE INDEX ON %s(" + column + ") USING 'sai' WITH OPTIONS = {'case_sensitive':'false'}");
        execute("INSERT INTO %s (pk, ck, s, a) VALUES (1, 'a', 'Sue', 'Delta')");
        execute("INSERT INTO %s (pk, ck, a) VALUES (1, 'b', 'alpha')");
        execute("INSERT INTO %s (pk, ck, a) VALUES (1, 'c', 'echo')");
        execute("INSERT INTO %s (pk, ck, s, a) VALUES (2, 'a', 'tom', 'Charlie')");
        execute("INSERT INTO %s (pk, ck, a) VALUES (2, 'b', 'BRAVO')");

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT pk, ck FROM %s ORDER BY NORMALIZED(a) LIMIT 4"), row(1, "b"), row(2, "b"), row(2, "a"), row(1, "a"));
            assertRows(execute("SELECT pk, ck FROM %s ORDER BY NORMALIZED(a) DESC LIMIT 4"), row(1, "c"), row(1, "a"), row(2, "a"), row(2, "b"));
            assertRows(execute("SELECT ck FROM %s WHERE pk = 1 ORDER BY NORMALIZED(a) LIMIT 2"), row("b"), row("a"));
            assertRowsIgnoringOrder(execute("SELECT a FROM %s WHERE NORMALIZED(a) > 'ALPHA' AND NORMALIZED(a) <= 'charlie'"),
                                    row("BRAVO"), row("Charlie"));
            assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE NORMALIZED(s) >= 'T'"), row(2, "a"), row(2, "b"));

            for (String column : List.of("ck", "s"))
                assertInvalidMessage("ORDER BY NORMALIZED requires a non-tokenizing normalized index on regular column " + column,
                                     "SELECT pk FROM %s ORDER BY NORMALIZED(" + column + ") LIMIT 1");
            assertInvalidMessage("NORMALIZED requires a non-tokenizing normalized index on ck",
                                 "SELECT pk FROM %s WHERE NORMALIZED(ck) < 'b' ALLOW FILTERING");
            assertInvalidMessage("TOKEN_LIKE is not supported on primary key column ck",
                                 "SELECT pk FROM %s WHERE ck TOKEN_LIKE 'a%%' ALLOW FILTERING");
        });
    }

    @Test
    public void testTokenPatternsMatchStoredTerms() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, body text, code text)");
        createIndex("CREATE INDEX ON %s(body) USING 'sai' WITH OPTIONS = {'index_analyzer':'english'}");
        createIndex("CREATE INDEX ON %s(code) USING 'sai' WITH OPTIONS = {'index_analyzer': "
                    + "'{\"tokenizer\":{\"name\":\"whitespace\"},"
                    + "\"charFilters\":[{\"name\":\"patternreplace\",\"args\":{\"pattern\":\"@\",\"replacement\":\"\"}}]}'}");
        execute("INSERT INTO %s (pk, body, code) VALUES (1, 'Running shoes', 'a@b c')");
        execute("INSERT INTO %s (pk, body, code) VALUES (2, 'the shoe shop', 'ac')");
        execute("INSERT INTO %s (pk, body, code) VALUES (3, 'a run', 'b')");

        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE body TOKEN_LIKE 'SHOE%%'"), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE body TOKEN_LIKE 'r_n'"), row(1), row(3));
            assertEmpty(execute("SELECT pk FROM %s WHERE body TOKEN_LIKE 'shoes'"));
            assertEmpty(execute("SELECT pk FROM %s WHERE body TOKEN_LIKE 'the'"));

            assertRows(execute("SELECT pk FROM %s WHERE code TOKEN_LIKE 'a@b@'"), row(1));
            for (String pattern : List.of("@", "%@%", "%@%@"))
                assertInvalidMessage("TOKEN_LIKE value can't be empty", "SELECT pk FROM %s WHERE code TOKEN_LIKE ?", pattern);
        });
    }

    @Test
    public void testLargeExplodingEmptyAndDeepPrefixPatternsOnJA() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        String unindexed = createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        String jaUncomp = createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        String jaZstd = createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'compression': '{\"class\": \"ZstdCompressor\", \"compression_level\": 1}'}");

        String[] tables = new String[]{ unindexed, jaUncomp, jaZstd };
        Random rng = new Random(4242L);
        String[] alpha = new String[]{ "a", "b", "c", "é", "日" };
        for (int pk = 0; pk < 600; pk++)
        {
            StringBuilder sb = new StringBuilder();
            int len = 10 + rng.nextInt(10);
            for (int i = 0; i < len; i++)
                sb.append(alpha[rng.nextInt(alpha.length)]);
            String val = sb.toString();
            for (String t : tables)
                execute("INSERT INTO " + KEYSPACE + '.' + t + " (pk, v) VALUES (?, ?)", pk, val);
        }

        // Deep shared prefix (>4 KiB) across multiple leaf blocks exercises iterative upper-trie traversal.
        String longPrefix = "p".repeat(4200);
        for (int i = 0; i < 60; i++)
        {
            int pk = 1000 + i;
            String val = longPrefix + String.format("_%03d_%s", i, (i % 5 == 0) ? "deephit" : "deepmiss");
            for (String t : tables)
                execute("INSERT INTO " + KEYSPACE + '.' + t + " (pk, v) VALUES (?, ?)", pk, val);
        }

        flush(KEYSPACE, jaUncomp);
        flush(KEYSPACE, jaZstd);

        // Large ~80k-state DFA exceeds DfaLiveTable cache cap and uses sequential fallback safely.
        String largePattern = "%a" + "_".repeat(10) + "b%";
        Object[][] expectedLarge = getRows(execute("SELECT pk FROM " + KEYSPACE + '.' + unindexed + " WHERE v LIKE ? ALLOW FILTERING", largePattern));
        assertThat(expectedLarge).isNotEmpty();
        for (String ja : new String[]{ jaUncomp, jaZstd })
            assertRowsIgnoringOrder(execute("SELECT pk FROM " + KEYSPACE + '.' + ja + " WHERE v LIKE ?", largePattern), expectedLarge);

        // Deep-prefix suffix and infix patterns must match ALLOW FILTERING without stack overflow.
        for (String pat : new String[]{ "%deephit", "%_025_deephit", "p%030_deephit" })
        {
            Object[][] expectedDeep = getRows(execute("SELECT pk FROM " + KEYSPACE + '.' + unindexed + " WHERE v LIKE ? ALLOW FILTERING", pat));
            assertThat(expectedDeep).as(pat).isNotEmpty();
            for (String ja : new String[]{ jaUncomp, jaZstd })
                assertRowsIgnoringOrder(execute("SELECT pk FROM " + KEYSPACE + '.' + ja + " WHERE v LIKE ?", pat), expectedDeep);
        }

        // Exploding automaton and empty patterns are rejected cleanly at the coordinator.
        String exploding = "%a" + "_".repeat(12) + "b%";
        for (String ja : new String[]{ jaUncomp, jaZstd })
        {
            assertThatThrownBy(() -> execute("SELECT pk FROM " + KEYSPACE + '.' + ja + " WHERE v LIKE ?", exploding))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageStartingWith("Invalid pattern for LIKE '<term>' restriction on column v: ");
            assertThatThrownBy(() -> execute("SELECT pk FROM " + KEYSPACE + '.' + ja + " WHERE v LIKE '%%'"))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("LIKE value can't be empty");
            assertThatThrownBy(() -> execute("SELECT pk FROM " + KEYSPACE + '.' + ja + " WHERE v LIKE ''"))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("LIKE value can't be empty");
        }
    }

    @Test
    public void testLikeOverManyPages() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);

        String unindexed = createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        String jaUncomp = createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        String jaZstd = createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'compression': '{\"class\": \"ZstdCompressor\", \"compression_level\": 1}'}");

        // Write enough distinct terms across many 4 KiB pages so uncompressed blocks straddle page boundaries.
        for (int i = 0; i < 1500; i++)
        {
            String val = String.format("blk_%02d/seg_%02d/term_%04d_%s", i % 17, (i / 17) % 11, i, (i % 9 == 0) ? "tail" : "body");
            execute("INSERT INTO " + KEYSPACE + '.' + unindexed + " (pk, v) VALUES (?, ?)", i, val);
            execute("INSERT INTO " + KEYSPACE + '.' + jaUncomp + " (pk, v) VALUES (?, ?)", i, val);
            execute("INSERT INTO " + KEYSPACE + '.' + jaZstd + " (pk, v) VALUES (?, ?)", i, val);
        }
        flush(KEYSPACE, jaUncomp);
        flush(KEYSPACE, jaZstd);
        if (ChunkCache.instance != null)
            ChunkCache.instance.clear();

        String[] patterns = new String[]
        {
            "blk_05/%",
            "%_tail",
            "%/seg_03/%",
            "blk_0_/seg_0_/term_01__%_tail"
        };
        for (String pat : patterns)
        {
            Object[][] expected = getRows(execute("SELECT pk FROM " + KEYSPACE + '.' + unindexed + " WHERE v LIKE ? ALLOW FILTERING", pat));
            assertThat(expected).as(pat).isNotEmpty();
            for (String ja : new String[]{ jaUncomp, jaZstd })
            {
                if (ChunkCache.instance != null)
                    ChunkCache.instance.clear();
                assertRowsIgnoringOrder(execute("SELECT pk FROM " + KEYSPACE + '.' + ja + " WHERE v LIKE ?", pat), expected);
            }
        }

        for (String order : new String[]{ "ASC", "DESC" })
        {
            if (ChunkCache.instance != null)
                ChunkCache.instance.clear();
            Object[][] expected = getRows(execute("SELECT pk, v FROM " + KEYSPACE + '.' + jaUncomp + " WHERE v LIKE '%%_tail' ORDER BY v " + order + " LIMIT 25"));
            assertThat(expected).hasDimensions(25, 2);
            if (ChunkCache.instance != null)
                ChunkCache.instance.clear();
            assertRows(execute("SELECT pk, v FROM " + KEYSPACE + '.' + jaZstd + " WHERE v LIKE '%%_tail' ORDER BY v " + order + " LIMIT 25"), expected);
        }
    }

    @Test
    public void testFuzzyAndPatternsOverManyBlocks() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        String unindexed = createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        // w has the values of v with some letters in upper case
        String indexed = createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text, w text)");
        disableCompaction();

        Random random = new Random(17);
        String letters = "abcdeé日";
        Set<String> values = new LinkedHashSet<>(List.of("abcde", "日abcé", "ab"));
        while (values.size() < 6000)
        {
            StringBuilder value = new StringBuilder();
            for (int length = 3 + random.nextInt(6); length > 0; length--)
                value.append(letters.charAt(random.nextInt(letters.length())));
            values.add(value.toString());
        }
        int pk = 0;
        for (String value : values)
        {
            execute("INSERT INTO " + KEYSPACE + '.' + unindexed + " (pk, v) VALUES (?, ?)", pk, value);
            execute("INSERT INTO " + KEYSPACE + '.' + indexed + " (pk, v, w) VALUES (?, ?, ?)", pk, value, value.replace('b', 'B').replace('é', 'É'));
            if (++pk % 3000 == 0)
                flush(KEYSPACE, indexed);
        }
        // two segments in each sstable
        SegmentBuilder.updateLastValidSegmentRowId(1500);
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(w) USING 'StorageAttachedIndex' WITH OPTIONS = {'case_sensitive': 'false'}");

        String[] filters = { "v FUZZY 'abcde'~1", "v FUZZY 'abcde'~2", "v FUZZY '日abcé'~2", "v FUZZY 'ab'~2",
                             "v LIKE 'abc%%'", "v LIKE 'a_c%%'", "v LIKE '__c%%'", "v LIKE '__日_'", "v LIKE '%%cde'", "v LIKE '_%%bcd%%'",
                             "v LIKE '%%ab%%de%%'", "v LIKE '%%é日%%a'" };
        for (String filter : filters)
        {
            Object[][] expected = getRows(execute("SELECT pk, v FROM " + KEYSPACE + '.' + unindexed + " WHERE " + filter + " ALLOW FILTERING"));
            assertThat(expected).as(filter).isNotEmpty();
            clearChunkCache();
            assertRowsIgnoringOrder(execute("SELECT pk, v FROM " + KEYSPACE + '.' + indexed + " WHERE " + filter), expected);
            clearChunkCache();
            assertRowsIgnoringOrder(execute("SELECT pk, v FROM " + KEYSPACE + '.' + indexed + " WHERE " + filter.replaceFirst("v ", "w TOKEN_")), expected);

            Comparator<Object[]> byValue = Comparator.comparing(row -> (String) row[1]);
            for (boolean isReversed : new boolean[]{ false, true })
            {
                Arrays.sort(expected, isReversed ? byValue.reversed() : byValue);
                clearChunkCache();
                assertRows(execute("SELECT pk, v FROM " + KEYSPACE + '.' + indexed + " WHERE " + filter + " ORDER BY v " + (isReversed ? "DESC" : "ASC") + " LIMIT 25"),
                           Arrays.copyOf(expected, Math.min(25, expected.length)));
            }
        }
    }

    private static void clearChunkCache()
    {
        if (ChunkCache.instance != null)
            ChunkCache.instance.clear();
    }

    @Test
    public void testLikeContainsPlanningAndOptimizerSelection() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, tag text, title text)");
        createIndex("CREATE CUSTOM INDEX tag_idx ON %s(tag) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX title_idx ON %s(title) USING 'StorageAttachedIndex'");

        int totalRows = 2500;
        String pad = "x".repeat(90);
        for (int i = 0; i < totalRows; i++)
        {
            String tag = (i < 6) ? "rare_tag" : (i % 5 == 0 ? "broad_tag" : "other_" + (i % 50));
            String title;
            if (i == 0 || i == 2 || i == 4)
                title = String.format("doc_%05d_commonword_%s", i, pad);
            else if (i == 100 || i == 500 || i == 1500)
                title = String.format("doc_%05d_uniqueneedle_%s", i, pad);
            else if (i % 4 == 0)
                title = String.format("doc_%05d_commonword_%s", i, pad);
            else
                title = String.format("doc_%05d_filler_%s", i, pad);
            execute("INSERT INTO %s (pk, tag, title) VALUES (?, ?, ?)", i, tag, title);
        }
        flush();

        // With use_term_statistics=false, JA leaf sampling lets the optimizer drop title_idx for a selective
        // sibling and keep title_idx for a broad sibling paired with a rare LIKE substring.
        String noStats = "WITH optimizer_options = {'use_term_statistics': 'false'}";
        assertThatPlanFor("SELECT pk FROM %s WHERE tag = 'rare_tag' AND title LIKE '%%commonword%%' LIMIT 20 " + noStats,
                          row(0), row(2), row(4))
            .uses("tag_idx");
        assertThatPlanFor("SELECT pk FROM %s WHERE tag = 'broad_tag' AND title LIKE '%%uniqueneedle%%' LIMIT 20 " + noStats,
                          row(100), row(500), row(1500))
            .uses("title_idx");
        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE title LIKE '%%uniqueneedle%%' LIMIT 20 " + noStats),
                                row(100), row(500), row(1500));

        // With use_term_statistics=true, histogram estimation is preserved so a selective sibling still drops title_idx
        // and all queries return exact results.
        String withStats = "WITH optimizer_options = {'use_term_statistics': 'true'}";
        assertThatPlanFor("SELECT pk FROM %s WHERE tag = 'rare_tag' AND title LIKE '%%commonword%%' LIMIT 20 " + withStats,
                          row(0), row(2), row(4))
            .uses("tag_idx");
        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE tag = 'broad_tag' AND title LIKE '%%uniqueneedle%%' LIMIT 20 " + withStats),
                                row(100), row(500), row(1500));
        assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE title LIKE '%%uniqueneedle%%' LIMIT 20 " + withStats),
                                row(100), row(500), row(1500));
    }

    @Test
    public void testNotLikeWithAdjacentFirstByteOnFlushedSSTables() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        for (String compression : new String[]{ null, "{\"class\": \"LZ4Compressor\"}" })
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
            String opts = compression == null ? "" : " WITH OPTIONS = {'compression': '" + compression + "'}";
            createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'" + opts);

            String[] values = new String[]
            {
                "bcbx12345",
                "bcbx12345_suffix",
                "course_materials",
                "course_materials_2",
                "nurse practitioner x",
                "bcat_and_more_text",
                "de_01234567",
                "ut_01234567",
                "has_bb_here",
                "has_re_here",
                "has_bat_here",
                "has_ee_here",
                "has_tt_here"
            };
            for (int i = 0; i < values.length; i++)
                execute("INSERT INTO %s (pk, v) VALUES (?, ?)", i, values[i]);
            flush();

            String[] needles = new String[]{ "bb", "re", "bat", "ee", "tt" };
            for (String needle : needles)
            {
                List<Object[]> expectedLike = new ArrayList<>();
                List<Object[]> expectedNotLike = new ArrayList<>();
                for (int i = 0; i < values.length; i++)
                {
                    if (values[i].contains(needle))
                        expectedLike.add(row(i));
                    else
                        expectedNotLike.add(row(i));
                }
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v LIKE ?", '%' + needle + '%'),
                                        expectedLike.toArray(new Object[0][]));
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE v NOT LIKE ?", '%' + needle + '%'),
                                        expectedNotLike.toArray(new Object[0][]));
            }
        }
    }

    @Test
    public void testNonJaAndMixedGaJaLikeContainsPlanningFallback() throws Throwable
    {
        for (boolean mixedWithJa : new boolean[]{ false, true })
        {
            String tagIdx = mixedWithJa ? "mixed_tag_idx" : "ga_tag_idx";
            String titleIdx = mixedWithJa ? "mixed_title_idx" : "ga_title_idx";
            SAIUtil.setCurrentVersion(Version.GA);
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, tag text, title text)");
            disableCompaction();
            createIndex("CREATE CUSTOM INDEX " + tagIdx + " ON %s(tag) USING 'StorageAttachedIndex'");
            createIndex("CREATE CUSTOM INDEX " + titleIdx + " ON %s(title) USING 'StorageAttachedIndex'");

            String pad = "p".repeat(80);
            for (int i = 0; i < 600; i++)
            {
                String tag = (i < 3) ? "rare_tag" : (i % 4 == 0 ? "broad_tag" : "other_" + (i % 20));
                String title = (i == 0 || i == 2)
                               ? String.format("ga_%04d_commonword_%s", i, pad)
                               : (i == 100 || i == 200)
                                 ? String.format("ga_%04d_uniqueneedle_%s", i, pad)
                                 : (i % 3 == 0)
                                   ? String.format("ga_%04d_commonword_%s", i, pad)
                                   : String.format("ga_%04d_filler_%s", i, pad);
                execute("INSERT INTO %s (pk, tag, title) VALUES (?, ?, ?)", i, tag, title);
            }
            flush();

            if (mixedWithJa)
            {
                SAIUtil.setCurrentVersion(Version.JA);
                for (int i = 600; i < 1200; i++)
                {
                    String tag = (i % 4 == 0) ? "broad_tag" : "other_" + (i % 20);
                    String title = (i == 800)
                                   ? String.format("ja_%04d_uniqueneedle_%s", i, pad)
                                   : (i % 3 == 0)
                                     ? String.format("ja_%04d_commonword_%s", i, pad)
                                     : String.format("ja_%04d_filler_%s", i, pad);
                    execute("INSERT INTO %s (pk, tag, title) VALUES (?, ?, ?)", i, tag, title);
                }
                flush();
            }

            // On non-JA or mixed GA+JA SSTables with use_term_statistics=false, planning falls back to exact
            // index-based selectivity rather than returning full row counts.
            String noStats = "WITH optimizer_options = {'use_term_statistics': 'false'}";
            assertThatPlanFor("SELECT pk FROM %s WHERE tag = 'rare_tag' AND title LIKE '%%commonword%%' LIMIT 20 " + noStats,
                              row(0), row(2))
                .uses(tagIdx);
            Object[][] expectedRare = mixedWithJa
                                      ? new Object[][]{ row(100), row(200), row(800) }
                                      : new Object[][]{ row(100), row(200) };
            assertThatPlanFor("SELECT pk FROM %s WHERE tag = 'broad_tag' AND title LIKE '%%uniqueneedle%%' LIMIT 20 " + noStats,
                              expectedRare)
                .uses(titleIdx);
        }
    }

    private void assertUnorderedParityAgainstUnindexed(String unindexed,
                                                       String[] indexedTables,
                                                       String[] hits,
                                                       String[] misses) throws Throwable
    {
        for (String q : hits)
        {
            Object[][] expected = getRows(execute(q.replace("%s", KEYSPACE + '.' + unindexed) + " ALLOW FILTERING"));
            assertThat(expected.length).as("Expected non-empty ALLOW FILTERING hit for: %s", q).isGreaterThan(0);
            for (String tbl : indexedTables)
                assertRowsIgnoringOrder(execute(q.replace("%s", KEYSPACE + '.' + tbl)), expected);
        }
        for (String q : misses)
        {
            Object[][] expected = getRows(execute(q.replace("%s", KEYSPACE + '.' + unindexed) + " ALLOW FILTERING"));
            assertThat(expected).as("Expected empty ALLOW FILTERING miss for: %s", q).isEmpty();
            for (String tbl : indexedTables)
                assertRows(execute(q.replace("%s", KEYSPACE + '.' + tbl)));
        }
    }

    private void assertOrderedParityAgainstGA(String gaTable, String[] jaTables, String[] orderedHits) throws Throwable
    {
        for (String q : orderedHits)
        {
            Object[][] expected = getRows(execute(q.replace("%s", KEYSPACE + '.' + gaTable)));
            assertThat(expected.length).as("Expected non-empty ordered hit for: %s", q).isGreaterThan(0);
            for (String tbl : jaTables)
                assertRows(execute(q.replace("%s", KEYSPACE + '.' + tbl)), expected);
        }
    }

    private String createAndPopulateTable(Version initialVersion,
                                          String compressionJson,
                                          List<RowData> batch1,
                                          List<RowData> batch2,
                                          List<RowData> memtableMutations,
                                          boolean switchToJAAfterBatch1) throws Throwable
    {
        SAIUtil.setCurrentVersion(initialVersion);
        String table = createTable("CREATE TABLE %s (pk int, ck text, v text, PRIMARY KEY (pk, ck)) WITH CLUSTERING ORDER BY (ck DESC)");
        disableCompaction();
        String opts = compressionJson == null ? "" : " WITH OPTIONS = {'compression': '" + compressionJson + "'}";
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'" + opts);
        createIndex("CREATE CUSTOM INDEX ON %s(ck) USING 'StorageAttachedIndex'" + opts);

        applyRows(table, batch1);
        flush();

        if (switchToJAAfterBatch1)
            SAIUtil.setCurrentVersion(Version.JA);

        applyRows(table, batch2);
        flush();

        applyRows(table, memtableMutations);
        return table;
    }

    private void populateUnindexed(String table, List<RowData> batch1, List<RowData> batch2, List<RowData> memtableMutations)
    {
        applyRows(table, batch1);
        applyRows(table, batch2);
        applyRows(table, memtableMutations);
    }

    private void applyRows(String table, List<RowData> rows)
    {
        for (RowData r : rows)
        {
            if (r.delete)
                execute("DELETE FROM " + KEYSPACE + '.' + table + " WHERE pk = ? AND ck = ?", r.pk, r.ck);
            else
                execute("INSERT INTO " + KEYSPACE + '.' + table + " (pk, ck, v) VALUES (?, ?, ?)", r.pk, r.ck, r.v);
        }
    }

    private static List<RowData> buildBatch1()
    {
        List<RowData> rows = new ArrayList<>();
        for (int i = 0; i < 160; i++)
        {
            String url = String.format("https://tenant-%02d.example.com/v1/proj-%02d/item-%04d", i % 5, (i / 5) % 4, i);
            rows.add(RowData.insert(i % 20, String.format("ck_%04d", i), url));
        }
        // Single-char, empty string, multi-byte UTF-8, escape literals, regex metachars, wildcard patterns.
        rows.add(RowData.insert(50, "ck_s0", ""));
        rows.add(RowData.insert(50, "ck_s1", "x"));
        rows.add(RowData.insert(50, "ck_s2", "é"));
        rows.add(RowData.insert(50, "ck_s3", "😀"));
        rows.add(RowData.insert(50, "ck_s4", "ab"));
        rows.add(RowData.insert(50, "ck_s5", "日_本"));
        rows.add(RowData.insert(50, "ck_s6", "日x本"));
        rows.add(RowData.insert(50, "ck_s7", "café"));
        rows.add(RowData.insert(50, "ck_s8", "hello😀world"));
        rows.add(RowData.insert(50, "ck_s9", "a1b_mid_c2d"));
        rows.add(RowData.insert(50, "ck_s10", "a😀bc日d"));
        rows.add(RowData.insert(50, "ck_s11", "esc_prefix_1"));
        rows.add(RowData.insert(50, "ck_s12", "has_%_percent"));
        rows.add(RowData.insert(50, "ck_s13", "esc!q"));
        rows.add(RowData.insert(50, "ck_s14", "pre_a.b*c+d?_post"));
        rows.add(RowData.insert(50, "ck_s15", "meta_[x](y)_end"));
        // Rows to be overwritten or deleted in batch2 / memtable.
        rows.add(RowData.insert(60, "ck_del1", "deleted-only-marker-1"));
        rows.add(RowData.insert(60, "ck_ovr1", "overwritten-old-marker-1"));
        return rows;
    }

    private static List<RowData> buildBatch2()
    {
        List<RowData> rows = new ArrayList<>();
        for (int i = 160; i < 320; i++)
        {
            String url = String.format("https://tenant-%02d.example.com/v1/proj-%02d/item-%04d", i % 5, (i / 5) % 4, i);
            rows.add(RowData.insert(i % 20, String.format("ck_%04d", i), url));
        }
        // Force external posting list (> MAX_INLINE_ROWS) for a shared term.
        for (int i = 0; i < V10PostingsWriter.MAX_INLINE_ROWS + 25; i++)
            rows.add(RowData.insert(100 + (i / 10), String.format("ck_ext_%04d", i), "exact-shared-term"));
        rows.add(RowData.insert(51, "ck_s16", "aXb---cYd"));
        rows.add(RowData.insert(51, "ck_s17", "日😀本"));
        rows.add(RowData.insert(51, "ck_s18", "cafe"));
        rows.add(RowData.insert(51, "ck_s19", "esc_prefix_2"));
        rows.add(RowData.insert(60, "ck_del2", "deleted-only-marker-2"));
        rows.add(RowData.insert(60, "ck_ovr2", "overwritten-old-marker-2"));
        return rows;
    }

    private static List<RowData> buildMemtableMutations()
    {
        List<RowData> rows = new ArrayList<>();
        rows.add(RowData.delete(60, "ck_del1"));
        rows.add(RowData.delete(60, "ck_del2"));
        rows.add(RowData.insert(60, "ck_ovr1", "mem_updated_1"));
        rows.add(RowData.insert(60, "ck_ovr2", "mem_updated_2"));
        rows.add(RowData.insert(61, "ck_mem1", "a9b_mem_c8d"));
        rows.add(RowData.insert(61, "ck_mem2", "mem_😀_tail"));
        rows.add(RowData.insert(61, "ck_mem3", "z"));
        rows.add(RowData.insert(61, "ck_mem4", ""));
        return rows;
    }

    private static final class RowData
    {
        final int pk;
        final String ck;
        final String v;
        final boolean delete;

        private RowData(int pk, String ck, String v, boolean delete)
        {
            this.pk = pk;
            this.ck = ck;
            this.v = v;
            this.delete = delete;
        }

        static RowData insert(int pk, String ck, String v)
        {
            return new RowData(pk, ck, v, false);
        }

        static RowData delete(int pk, String ck)
        {
            return new RowData(pk, ck, null, true);
        }
    }
}
