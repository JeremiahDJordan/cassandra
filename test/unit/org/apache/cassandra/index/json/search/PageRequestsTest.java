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

package org.apache.cassandra.index.json.search;

import java.net.UnknownHostException;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.MessageParams;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.filter.LocalReadSizeTooLargeException;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.ReadSizeAbortException;
import org.apache.cassandra.locator.EndpointsForRange;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.net.ParamType;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.AsyncPromise;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class PageRequestsTest extends CQLTester
{
    /**
     * A page is asked for again when a node was full, but not when the read of one was too large.
     */
    @Test
    public void testFullNodeBesideAReadThatIsTooLarge() throws UnknownHostException
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, doc text)");
        ReadCommand command = parseReadCommand("SELECT * FROM %s");
        command.trackWarnings();
        InetAddressAndPort node = FBUtilities.getBroadcastAddressAndPort();
        Token token = getCurrentColumnFamilyStore().getPartitioner().getMinimumToken();
        Range<Token> ring = new Range<>(token, token);
        Replica replica = Replica.fullReplica(node, ring);
        Replica spare = Replica.fullReplica(InetAddressAndPort.getByName("127.0.0.2"), ring);
        Keyspace keyspace = Keyspace.open(KEYSPACE);
        ReplicaPlan.ForRangeRead plan = new ReplicaPlan.ForRangeRead(keyspace, keyspace.getReplicationStrategy(), ConsistencyLevel.ONE, Range.makeRowRange(ring),
                                                                     EndpointsForRange.of(replica, spare), EndpointsForRange.of(replica), 1);
        for (boolean isTooLarge : new boolean[]{ false, true })
        {
            PageRequests requests = new PageRequests(command, Dispatcher.RequestTime.forImmediateExecution(), QueryInfoTracker.ReadTracker.NOOP);
            AsyncPromise<ReplicaAnswer<String>> ofFull = new AsyncPromise<>();
            AsyncPromise<ReplicaAnswer<String>> ofOther = new AsyncPromise<>();
            requests.send(node, Verb.JSON_STATISTICS_REQ, "", () -> ofFull);
            requests.send(node, Verb.JSON_STATISTICS_REQ, "", () -> ofOther);
            ofFull.setFailure(new TooManySearchesException());
            ofOther.setSuccess(ReplicaAnswer.of(() -> {
                if (!isTooLarge)
                    return "rows";
                MessageParams.add(ParamType.LOCAL_READ_SIZE_FAIL, 1000L);
                throw new LocalReadSizeTooLargeException("too large");
            }, true, "nothing"));
            assertThat(requests.canAskOthers()).isFalse();
            requests.checkSpare(List.of(plan));
            assertThat(requests.canAskOthers()).isEqualTo(!isTooLarge);
            if (isTooLarge)
                assertThatThrownBy(() -> requests.checkRefusal(ConsistencyLevel.ALL, 1, 3)).isInstanceOfSatisfying(ReadSizeAbortException.class, e -> assertThat(e.received).isEqualTo(1));
        }
        MessageParams.reset();
    }
}
