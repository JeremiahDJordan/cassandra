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

package org.apache.cassandra.index.sai.json;

import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.datastax.driver.core.exceptions.DriverException;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.slf4j.LoggerFactory;

import static org.apache.cassandra.config.CassandraRelevantProperties.JSON_INDEX_MAPPED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Damage matrix across mapped, chunk-cache, text and compressed SSTable segments.
 */
@RunWith(Parameterized.class)
public class DamagedSegmentsOfSSTablesTest extends SegmentsOfSSTablesTester
{
    public enum Mode
    {
        MAPPED,
        UNMAPPED,
        TEXT,
        READ_TEXT,
        COMPRESSED
    }

    @Parameterized.Parameter
    public Mode mode;

    @Parameterized.Parameters(name = "{0}")
    public static List<Mode> modes()
    {
        return Arrays.asList(Mode.values());
    }

    private WithProperties properties;
    private Config.DiskAccessMode accessMode;

    @Before
    public void configureMode()
    {
        if (mode == Mode.UNMAPPED)
            properties = new WithProperties().set(JSON_INDEX_MAPPED, false);
        if (mode == Mode.READ_TEXT)
        {
            accessMode = DatabaseDescriptor.getIndexAccessMode();
            DatabaseDescriptor.setIndexAccessMode(Config.DiskAccessMode.standard);
        }
    }

    @After
    public void restoreMode()
    {
        if (properties != null)
        {
            properties.close();
            properties = null;
        }
        if (accessMode != null)
        {
            DatabaseDescriptor.setIndexAccessMode(accessMode);
            accessMode = null;
        }
    }

    @Override
    protected String[] damagedFiles()
    {
        if (mode == Mode.TEXT || mode == Mode.READ_TEXT)
            return new String[]{ "TextRows.db", "TextWords.db", "TextLengths.db", "TextStarts.db", "TextBits.db" };
        return super.damagedFiles();
    }

    @Override
    protected String[] filesOfMerges()
    {
        if (mode == Mode.TEXT || mode == Mode.READ_TEXT)
            return new String[]{ "TextRows.db", "TextWords.db", "TextLengths.db" };
        return super.filesOfMerges();
    }

    @Override
    protected boolean isLengthCompared(String file)
    {
        if (mode == Mode.UNMAPPED)
            return file.equals("JsonMeta.db");
        if (mode == Mode.READ_TEXT)
            return false;
        return true;
    }

    @Override
    protected String indexOptions()
    {
        if (mode == Mode.TEXT || mode == Mode.READ_TEXT)
            return "{'text_paths': 'text'}";
        if (mode == Mode.COMPRESSED)
            return "{'compression': '{\"class\": \"ZstdCompressor\", \"compression_level\": 1}'}";
        return super.indexOptions();
    }

    @Override
    protected String filter()
    {
        if (mode == Mode.TEXT || mode == Mode.READ_TEXT)
            return "{\"match\":{\"text\":\"kind3 kind1\"}}";
        return super.filter();
    }

    /**
     * A segment isn't used any more when a verification found it damaged, also when no search has opened it yet.
     */
    @Test
    public void testDamageThatAVerificationFinds() throws Exception
    {
        for (String file : damagedFiles())
        {
            for (Damage damage : new Damage[]{ Damage.HALF, Damage.WRONG_FOOTER })
            {
                for (boolean isOpen : new boolean[]{ true, false })
                {
                    String message = mode + ", " + file + ' ' + damage + (isOpen ? ", open" : "");
                    createTableWithSegments(2);
                    ColumnFamilyStore table = getCurrentColumnFamilyStore();
                    if (!isOpen)
                        new JsonIndex(table, stopIndex().getIndexMetadata()).register(table.indexManager);
                    else // the words are opened by the first search
                        assertThat(sorted()).as(message).isEqualTo(expected());
                    damage(file, damage);
                    // what is open are the files from before, but nobody has that of Meta open
                    boolean isRight = isOpen && !file.equals("JsonMeta.db");
                    assertThat(table.indexManager.validateSSTableAttachedIndexes(table.getLiveSSTables(), false, true)).as(message).isEqualTo(isRight);
                    if (isRight)
                        continue;
                    // this one finds the damage of the second sstable
                    table.indexManager.validateSSTableAttachedIndexes(table.getLiveSSTables(), false, true);
                    table.indexManager.buildMissingSSTableAttachedIndexes(table.getLiveSSTables());
                    waitForAssert(() -> assertThat(table.indexManager.validateSSTableAttachedIndexes(table.getLiveSSTables(), false, true)).as(message).isTrue(), 60, TimeUnit.SECONDS);
                }
            }
        }
    }

    /**
     * As they come from an import or another node.
     */
    @Test
    public void testSSTablesThatArentInTheTableYet() throws Exception
    {
        for (String file : damagedFiles())
        {
            for (Damage damage : Damage.values())
            {
                String message = mode + ", " + file + ' ' + damage;
                createTableWithSegments(1);
                ColumnFamilyStore table = getCurrentColumnFamilyStore();
                SSTableReader before = table.getLiveSSTables().iterator().next();
                damage(file, damage);
                Index stopped = stopIndex();
                table.clearUnsafe();
                before.selfRef().release();
                startIndex(stopped);
                SSTableReader sstable = SSTableReader.open(table, before.descriptor);
                table.indexManager.buildMissingSSTableAttachedIndexes(Collections.singleton(sstable));
                if (!table.indexManager.validateSSTableAttachedIndexes(Collections.singleton(sstable), false, true))
                {
                    // only the checksum tells, or nothing was read yet
                    assertThat(damage == Damage.WRONG_FOOTER || !isLengthCompared(file)).as(message).isTrue();
                    table.indexManager.buildMissingSSTableAttachedIndexes(Collections.singleton(sstable));
                }
                assertThat(table.indexManager.validateSSTableAttachedIndexes(Collections.singleton(sstable), false, true)).as(message).isTrue();
                table.getTracker().addInitialSSTables(Collections.singleton(sstable));
                assertThat(sorted()).as(message).isEqualTo(expected());
            }
        }
    }

    @Test
    public void testFilesThatCantBeUsedAtTheStart() throws Exception
    {
        for (String file : damagedFiles())
        {
            for (Damage damage : Damage.values())
            {
                createTableWithSegments(2);
                Index stopped = stopIndex();
                damage(file, damage);
                startIndex(stopped);
                assertAnswersInTheEnd(mode + ", " + file + ' ' + damage);
            }
        }
    }

    /**
     * The searches find that a file is gone or too short, and nothing else looks at it.
     */
    @Test
    public void testSearchesOfFilesThatEndTooEarly() throws Exception
    {
        List<String> searches = List.of(sortedExpression(), "{\"filter\": {\"kind\": {\"$in\": [1, 3]}}}",
                                        "{\"filter\": {\"text\": {\"$gte\": \"a\"}}, \"sort\": {\"text\": 1}}");
        for (String file : damagedFiles())
        {
            for (Damage damage : new Damage[]{ Damage.DELETED, Damage.WITHOUT_A_PAGE, Damage.WITHOUT_THE_END })
            {
                String message = mode + ", " + file + ' ' + damage;
                createTableWithSegments(2);
                List<List<String>> expected = new ArrayList<>();
                for (String search : searches)
                    expected.add(ids(search));
                List<File> before = files("JsonMeta.db");
                Index stopped = stopIndex();
                damage(file, damage);
                startIndex(stopped);
                for (int i = 0; i < searches.size(); i++)
                    assertAnswerInTheEnd(message, searches.get(i), expected.get(i));
                // no search needs a page that only has the end of the checksum. Of the words here these only read the bits, and the length of the other files is only compared if they are mapped
                boolean isNeeded = mode != Mode.READ_TEXT || file.equals("TextWords.db") || file.equals("TextBits.db");
                if (damage != Damage.WITHOUT_THE_END && isNeeded)
                    waitForAssert(() -> assertThat(files("JsonMeta.db")).as(message).hasSize(2).doesNotContainAnyElementsOf(before));
                assertThat(sorted()).as(message).isEqualTo(expected());
            }
        }
    }

    /**
     * Each search can find another damaged segment.
     */
    private void assertAnswerInTheEnd(String message, String search, List<String> expected)
    {
        List<List<String>> answers = new ArrayList<>();
        waitForAssert(() -> {
            try
            {
                answers.add(ids(search));
            }
            catch (DriverException e)
            {
                throw new AssertionError(message, e);
            }
        }, 60, TimeUnit.SECONDS);
        assertThat(answers.get(0)).as(message + ", " + search).isEqualTo(expected);
    }

    /**
     * The compaction goes on, whatever has become of the files.
     */
    @Test
    public void testCompactionWithFilesThatCantBeUsed() throws Exception
    {
        for (String file : damagedFiles())
        {
            for (Damage damage : Damage.values())
            {
                createTableWithSegments(2);
                damage(file, damage);
                compact();
                assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(1);
                assertAnswersInTheEnd(mode + ", " + file + ' ' + damage);
            }
        }
    }

    /**
     * A merge that has read damaged keys isn't made right by the clean files that a build has written meanwhile.
     */
    @Test
    public void testCompactionOfDamagedSegmentsThatAreBuiltAgain() throws Throwable
    {
        for (String file : filesOfMerges())
        {
            createTableWithSegments(2);
            damageBlocks(file);
            Injections.Barrier barrier = hold(OperationSegments.class, "write", "SSTableSegmentWriter");
            Thread compaction = new Thread(this::compact);
            compaction.start();
            await(barrier);
            rebuild();
            barrier.countDown();
            compaction.join();
            assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).as(mode + ", " + file).hasSize(1);
            assertAnswersInTheEnd(mode + ", " + file);
        }
    }

    @Test
    public void testDamageThatAQueryMeets() throws Exception
    {
        for (String file : damagedFiles())
        {
            createTableWithSegments(2);
            damageBlocks(file);
            assertAnswersInTheEnd(mode + ", " + file);
        }
    }

    /**
     * The log names the file, and the client's error doesn't.
     */
    @Test
    public void testDamagedFilesOfWords() throws Exception
    {
        Assume.assumeTrue(mode == Mode.TEXT || mode == Mode.READ_TEXT);
        for (String file : damagedFiles())
        {
            String match = "{\"match\":{\"text\":\"red\"}}";
            // a filter reads the bits, and a ranked search the lists
            String search = file.equals("TextStarts.db") ? "{\"match_bool_prefix\":{\"text\":\"sho\"}}" : file.equals("TextBits.db") ? "{\"bool\":{\"filter\":" + match + "}}" : match;
            assertDamagedFileOfWords(file, "{\"query\":" + search + "}");
        }
    }

    private void assertDamagedFileOfWords(String name, String search) throws Exception
    {
        createTableWithSegments(0);
        for (int i = 0; i < 2500; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"text\": \"shoe" + i % 40 + (i % 2 == 0 ? " red" : "") + "\"}");
        flush();
        File file = files(name).get(0);
        byte[] bytes = Files.readAllBytes(file.toPath());
        bytes[0] ^= 1;
        Files.write(file.toPath(), bytes);

        ListAppender<ILoggingEvent> log = new ListAppender<>();
        log.start();
        Logger logger = (Logger) LoggerFactory.getLogger(SSTableSegments.class);
        logger.addAppender(log);
        try
        {
            assertThatThrownBy(() -> executeNet("SELECT id FROM %s WHERE expr(" + index + ", '" + search + "') LIMIT 10"))
            .isInstanceOf(DriverException.class).hasMessageNotContaining(name).hasMessageNotContaining(file.parentPath());
            assertThat(log.list).extracting(ILoggingEvent::getFormattedMessage).anyMatch(message -> message.contains(file.name()) && message.contains("is damaged"));
        }
        finally
        {
            logger.detachAppender(log);
        }
        // the search fails until the segment is built again
        waitForAssert(() -> {
            try
            {
                assertThat(executeNet("SELECT id FROM %s WHERE expr(" + index + ", '" + search + "') LIMIT 10").all()).hasSize(10);
            }
            catch (DriverException e)
            {
                throw new AssertionError(e);
            }
        }, 60, TimeUnit.SECONDS);
    }
}
