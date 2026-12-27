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

package org.apache.cassandra.service.reads.trie;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.service.AsyncRequest;
import org.apache.cassandra.service.StorageProxy;

/// A trie read of one or more partitions, whose requests have been sent, that completes without a waiting thread. `resolver`
/// makes its result as it does for a thread that waits, and finds the requests decided. If they are those of several
/// partitions, or the responses can't be used as they are, it runs on the request executor, as it may read from the replicas
/// again.
public final class AsyncTrieRead<T> extends AsyncRequest<T>
{
    private final TrieCoordinatorExecutor.AsyncSinglePartitionRead[] reads;
    private final Supplier<T> resolver;

    /// The read has a permit of [StorageProxy#asyncReads] for each partition (see [#tryStart]).
    public AsyncTrieRead(TrieCoordinatorExecutor.AsyncSinglePartitionRead[] reads, Supplier<T> resolver)
    {
        super(requests(reads), reads[0].deadlineNanos, StorageProxy.asyncReads);
        this.reads = reads;
        this.resolver = resolver;

        long speculationTime = NO_SPECULATION;
        for (TrieCoordinatorExecutor.AsyncSinglePartitionRead read : reads)
            speculationTime = Math.min(speculationTime, read.initialRequest.speculationTime());
        boolean speculates = speculationTime < reads[0].deadlineNanos;
        if (speculates)
            speculateAtNanos = speculationTime;
        for (TrieCoordinatorExecutor.AsyncSinglePartitionRead read : reads)
            read.initialRequest.leaveSpeculationToCaller(speculates);
    }

    private static List<TrieReadRequest> requests(TrieCoordinatorExecutor.AsyncSinglePartitionRead[] reads)
    {
        List<TrieReadRequest> requests = new ArrayList<>(reads.length);
        for (TrieCoordinatorExecutor.AsyncSinglePartitionRead read : reads)
            requests.add(read.initialRequest);
        return requests;
    }

    /// Whether to read the given partitions without waiting for them, which takes their permits. A read that contacts only
    /// this node waits, as it has no other node to wait for.
    public static boolean tryStart(List<TrieReadPlan.SinglePartitionPlan> plans)
    {
        return !contactsOnlySelf(plans) && StorageProxy.startAsyncRead(plans.size());
    }

    private static boolean contactsOnlySelf(List<TrieReadPlan.SinglePartitionPlan> plans)
    {
        for (int i = 0; i < plans.size(); i++)
        {
            EndpointsForToken contacts = plans.get(i).replicaPlan.contacts();
            if (contacts.size() != 1 || !contacts.get(0).isSelf())
                return false;
        }
        return true;
    }

    @Override
    protected void speculate()
    {
        for (TrieCoordinatorExecutor.AsyncSinglePartitionRead read : reads)
            read.initialRequest.speculate();
    }

    @Override
    protected boolean isReady()
    {
        return reads.length == 1 && reads[0].hasUsableResponses();
    }

    @Override
    protected Object resolve()
    {
        try
        {
            return resolver.get();
        }
        catch (Throwable t)
        {
            // it can fail before it has taken all the responses
            for (TrieCoordinatorExecutor.AsyncSinglePartitionRead read : reads)
                read.cancel();
            throw t;
        }
    }
}
