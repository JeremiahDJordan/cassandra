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

package org.apache.cassandra.db.guardrails;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.simple.SimpleCompactionTest;
import org.apache.cassandra.db.guardrails.GuardrailEvent.GuardrailEventType;
import org.apache.cassandra.diag.DiagnosticEventService;

import static java.nio.ByteBuffer.allocate;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * The collection size guardrail warns about a collection that a compaction merges from two sstables, neither of
 * which crosses the threshold on its own, by cursors and by iterators.
 * <p>
 * This lives in the guardrails package for {@link GuardrailEvent}, which is package-private.
 */
public class CollectionSizeGuardrailCompactionTest extends SimpleCompactionTest
{
    /** Small enough that the two halves of one set cross it only once they merge. */
    private static final String WARN_THRESHOLD = "1024B";
    private static final String FAIL_THRESHOLD = "4096B";

    private final WarningCollector collector = new WarningCollector();
    private String originalWarn;
    private String originalFail;
    private boolean originalDiagnostics;

    @Before
    public void armGuardrails()
    {
        originalWarn = Guardrails.instance.getCollectionSizeWarnThreshold();
        originalFail = Guardrails.instance.getCollectionSizeFailThreshold();
        originalDiagnostics = DatabaseDescriptor.diagnosticEventsEnabled();

        Guardrails.instance.setCollectionSizeThreshold(WARN_THRESHOLD, FAIL_THRESHOLD);
        Guardrails.collectionSize.resetLastNotifyTime();
        DatabaseDescriptor.setDiagnosticEventsEnabled(true);
        DiagnosticEventService.instance().subscribe(GuardrailEvent.class, collector);
    }

    @After
    public void disarmGuardrails()
    {
        DiagnosticEventService.instance().unsubscribe(collector);
        DatabaseDescriptor.setDiagnosticEventsEnabled(originalDiagnostics);
        Guardrails.instance.setCollectionSizeThreshold(originalWarn, originalFail);
    }

    @Test
    public void testOversizedCollection() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v set<blob>)");
        testWarningOnCompaction("INSERT INTO %s (k, v) VALUES (1, ?)",
                                "UPDATE %s SET v = v + ? WHERE k = 1");
    }

    @Test
    public void testOversizedStaticCollection() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, s set<blob> static, PRIMARY KEY (k, c))");
        testWarningOnCompaction("INSERT INTO %s (k, s) VALUES (1, ?)",
                                "UPDATE %s SET s = s + ? WHERE k = 1");
    }

    /**
     * Writes 768 bytes of the collection, then 256 more, each in its own sstable, and compacts them: the merged
     * collection holds 1024 value bytes in two cells, which their cell sizes carry past the threshold, to the same
     * size by cursors and by iterators.
     */
    private void testWarningOnCompaction(String insert, String update) throws Throwable
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();

        execute(insert, set(allocate(768)));
        flush();
        execute(update, set(allocate(256)));
        flush();
        assertEquals(2, cfs.getLiveSSTables().size());
        assertEquals(List.of(), collector.drain());

        majorCompact(cfs);
        List<String> warnings = collector.drain();
        assertEquals(1, warnings.size());
        assertTrue(warnings.get(0), warnings.get(0).contains("of size 1076, this exceeds the warning threshold of 1024"));
    }

    /** Records the redacted text of each collection_size warning, in the order the events arrive. */
    private static final class WarningCollector implements Consumer<GuardrailEvent>
    {
        private final List<String> warnings = new CopyOnWriteArrayList<>();

        @Override
        public void accept(GuardrailEvent event)
        {
            if (event.getType() != GuardrailEventType.WARNED)
                return;
            Map<String, Serializable> map = event.toMap();
            if (Guardrails.collectionSize.name.equals(map.get("name")))
                warnings.add(String.valueOf(map.get("message")));
        }

        List<String> drain()
        {
            List<String> drained = new ArrayList<>(warnings);
            warnings.clear();
            return drained;
        }
    }
}
