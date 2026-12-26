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

package org.apache.cassandra.db.repair;

import java.util.Collection;
import java.util.Collections;

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.ScannerList;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.service.ActiveRepairService;
import org.apache.cassandra.streaming.PreviewKind;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.inject.Expression.quote;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;

public class CassandraValidationIteratorTest extends CQLTester
{
    @Test
    public void testFailureInConstructor() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        disableCompaction();
        for (int pk = 0; pk < 100; pk++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, pk);
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader sstable = cfs.getLiveSSTables().iterator().next();
        Collection<Range<Token>> ranges = Collections.singleton(new Range<>(cfs.getPartitioner().getMinimumToken(), cfs.getPartitioner().getMinimumToken()));
        TimeUUID parent = TimeUUID.Generator.nextTimeUUID();
        ActiveRepairService.instance().registerParentRepairSession(parent, FBUtilities.getBroadcastAddressAndPort(), Collections.singletonList(cfs), ranges, false,
                                                                   ActiveRepairService.UNREPAIRED_SSTABLE, false, PreviewKind.NONE);

        int references = sstable.selfRef().globalCount();
        // the scanners are open by then
        Injection failure = Injections.newCustom("fail_estimate")
                                      .add(InvokePointBuilder.newInvokePoint().onClass(sstable.getClass()).onMethod("estimatedKeysForRanges"))
                                      .add(ActionBuilder.newActionBuilder().actions().doThrow(RuntimeException.class, quote("Injected failure!")))
                                      .build();
        Injection closeFailure = Injections.newCustom("fail_close")
                                           .add(InvokePointBuilder.newInvokePoint().onClass(ScannerList.class).onMethod("close").atExit())
                                           .add(ActionBuilder.newActionBuilder().actions().doThrow(RuntimeException.class, quote("Injected failure of close!")))
                                           .build();
        Injections.inject(failure, closeFailure);
        try
        {
            assertThatThrownBy(() -> cfs.getRepairManager().getValidationIterator(ranges, parent, TimeUUID.Generator.nextTimeUUID(), false, FBUtilities.nowInSeconds(), null))
            .hasMessage("Injected failure!")
            .satisfies(t -> assertEquals("Injected failure of close!", t.getSuppressed()[0].getMessage()));
        }
        finally
        {
            Injections.deleteAll();
            ActiveRepairService.instance().removeParentRepairSession(parent);
        }
        assertEquals(references, sstable.selfRef().globalCount());
    }
}
