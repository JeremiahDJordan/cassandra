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
package org.apache.cassandra.distributed.test.streaming;

import java.io.IOException;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.Test;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.FieldValue;
import net.bytebuddy.implementation.bind.annotation.RuntimeType;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import net.bytebuddy.implementation.bind.annotation.This;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.streaming.CassandraIncomingFile;
import org.apache.cassandra.db.streaming.CassandraStreamReceiver;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.io.sstable.SSTableMultiWriter;
import org.apache.cassandra.io.sstable.format.RangeAwareSSTableWriter;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableZeroCopyWriter;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.streaming.StreamSession;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A file whose reading completes after its stream session failed can't be received anymore: its writer must be
 * aborted. A file the session already received is the receiver's, and must not be aborted when a later read on the
 * same channel fails.
 */
public class StreamFileReadAfterSessionFailedTest extends TestBaseImpl
{
    @Test
    public void zeroCopy() throws IOException
    {
        testFileReadAfterSessionFailed(true);
    }

    @Test
    public void notZeroCopy() throws IOException
    {
        testFileReadAfterSessionFailed(false);
    }

    private void testFileReadAfterSessionFailed(boolean zeroCopyStreaming) throws IOException
    {
        try (Cluster cluster = Cluster.build(2)
                                      .withInstanceInitializer(BBHelper::install)
                                      .withConfig(c -> c.with(Feature.values())
                                                        .set("stream_entire_sstables", zeroCopyStreaming)
                                                        .set("autocompaction_on_startup_enabled", false))
                                      .start())
        {
            init(cluster);

            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY)"));
            IInvokableInstance node1 = cluster.get(1);
            IInvokableInstance node2 = cluster.get(2);
            for (int i = 1; i <= 100; i++)
                node1.executeInternal(withKeyspace("INSERT INTO %s.tbl (pk) VALUES (?)"), i);
            node1.flush(KEYSPACE);

            node2.runOnInstance(() -> BBHelper.failAfterRead = true);
            node2.nodetoolResult("repair", "-full", KEYSPACE, "tbl");

            node2.runOnInstance(() -> {
                assertThat(BBHelper.failedFile).isNotNull();
                assertThat(BBHelper.failedFileIsEntireSSTable).isEqualTo(zeroCopyStreaming);
                await().atMost(1, TimeUnit.MINUTES)
                       .untilAsserted(() -> assertThat(BBHelper.aborted).contains(BBHelper.failedFile));
                assertThat(BBHelper.timedOut).isFalse();
            });
        }
    }

    @Test
    public void testReceivedFileKeptWhenNextReadFails() throws IOException
    {
        try (Cluster cluster = Cluster.build(2)
                                      .withDataDirCount(1)
                                      .withInstanceInitializer(BBHelper::install)
                                      .withConfig(c -> c.with(Feature.values())
                                                        .set("stream_entire_sstables", false)
                                                        .set("autocompaction_on_startup_enabled", false))
                                      .start())
        {
            init(cluster);

            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl1 (pk int PRIMARY KEY)"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl2 (pk int PRIMARY KEY)"));
            IInvokableInstance node1 = cluster.get(1);
            IInvokableInstance node2 = cluster.get(2);
            for (int i = 1; i <= 100; i++)
            {
                node1.executeInternal(withKeyspace("INSERT INTO %s.tbl1 (pk) VALUES (?)"), i);
                node1.executeInternal(withKeyspace("INSERT INTO %s.tbl2 (pk) VALUES (?)"), i);
            }
            node1.flush(KEYSPACE);

            // the first table's file is received and waits to be added while the session fails reading the other table's
            // file on the same channel
            node2.runOnInstance(() -> BBHelper.failNextRead = true);
            node2.nodetoolResult("rebuild", "--keyspace", KEYSPACE);

            node2.runOnInstance(() -> {
                await().atMost(1, TimeUnit.MINUTES).until(() -> BBHelper.finishedDone.getCount() == 0
                                                                && BBHelper.failedReadDone.getCount() == 0);
                assertThat(BBHelper.timedOut).isFalse();
                ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(BBHelper.firstTable);
                assertThat(cfs.getLiveSSTables()).isNotEmpty();
                for (SSTableReader sstable : cfs.getLiveSSTables())
                    assertThat(new File(sstable.getFilename()).exists()).isTrue();
            });
        }
    }

    public static class BBHelper
    {
        static volatile boolean failAfterRead;
        static volatile boolean failNextRead;
        static volatile boolean timedOut;
        static volatile SSTableMultiWriter failedFile;
        static volatile boolean failedFileIsEntireSSTable;
        static volatile String firstTable;
        static volatile Thread firstReadThread;
        static volatile Throwable sessionFailure;
        static final AtomicBoolean sessionFailed = new AtomicBoolean();
        static final Set<SSTableMultiWriter> aborted = ConcurrentHashMap.newKeySet();
        static final CountDownLatch receiverAborted = new CountDownLatch(1);
        static final CountDownLatch finishedEntered = new CountDownLatch(1);
        static final CountDownLatch releaseFinished = new CountDownLatch(1);
        static final CountDownLatch finishedDone = new CountDownLatch(1);
        static final CountDownLatch failedReadDone = new CountDownLatch(1);

        // the session is failed before the sender is told, so any channel the sender then closes sees it failed
        static void failSession(StreamSession session)
        {
            sessionFailure = new RuntimeException("session failed while a file is received");
            session.onError(sessionFailure);
            if (!Uninterruptibles.awaitUninterruptibly(receiverAborted, 1, TimeUnit.MINUTES))
                timedOut = true;
        }

        public static void install(ClassLoader classLoader, Integer num)
        {
            if (num != 2)
                return;

            new ByteBuddy().rebase(CassandraIncomingFile.class)
                           .method(named("read").and(takesArguments(2)))
                           .intercept(MethodDelegation.to(ReadHelper.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(CassandraStreamReceiver.class)
                           .method(named("abort").and(takesArguments(0)))
                           .intercept(MethodDelegation.to(ReceiverAbortHelper.class))
                           .method(named("finished").and(takesArguments(0)))
                           .intercept(MethodDelegation.to(ReceiverFinishedHelper.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(StreamSession.class)
                           .method(named("onError").and(takesArguments(1)))
                           .intercept(MethodDelegation.to(SessionErrorHelper.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(RangeAwareSSTableWriter.class)
                           .method(named("abort").and(takesArguments(1)))
                           .intercept(MethodDelegation.to(WriterAbortHelper.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(SSTableZeroCopyWriter.class)
                           .method(named("abort").and(takesArguments(1)))
                           .intercept(MethodDelegation.to(WriterAbortHelper.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
        }
    }

    public static class ReadHelper
    {
        // CassandraIncomingFile.read
        @SuppressWarnings("unused")
        public static void read(@This CassandraIncomingFile file, @FieldValue("cfs") ColumnFamilyStore cfs, @SuperCall Callable<Void> zuper) throws Exception
        {
            if (BBHelper.failNextRead && BBHelper.firstTable != null && !cfs.name.equals(BBHelper.firstTable)
                && BBHelper.sessionFailed.compareAndSet(false, true))
            {
                if (!Uninterruptibles.awaitUninterruptibly(BBHelper.finishedEntered, 1, TimeUnit.MINUTES))
                    BBHelper.timedOut = true;
                BBHelper.failSession(file.session());
                BBHelper.failedReadDone.countDown();
                throw new IOException("read failed after the session failed");
            }

            zuper.call();
            if (BBHelper.firstTable == null)
            {
                BBHelper.firstTable = cfs.name;
                BBHelper.firstReadThread = Thread.currentThread();
            }
            if (BBHelper.failAfterRead && BBHelper.sessionFailed.compareAndSet(false, true))
            {
                BBHelper.failedFile = file.getSSTable();
                BBHelper.failedFileIsEntireSSTable = file.getSSTable() instanceof SSTableZeroCopyWriter;
                BBHelper.failSession(file.session());
            }
        }
    }

    public static class ReceiverAbortHelper
    {
        // CassandraStreamReceiver.abort
        @SuppressWarnings("unused")
        public static void abort(@SuperCall Callable<Void> zuper) throws Exception
        {
            zuper.call();
            BBHelper.receiverAborted.countDown();
        }
    }

    public static class ReceiverFinishedHelper
    {
        // CassandraStreamReceiver.finished: the first table's sstables are added once its channel handled the session failure
        @SuppressWarnings("unused")
        public static void finished(@FieldValue("cfs") ColumnFamilyStore cfs, @SuperCall Callable<Void> zuper) throws Exception
        {
            if (BBHelper.failNextRead && cfs.name.equals(BBHelper.firstTable))
            {
                BBHelper.finishedEntered.countDown();
                if (!Uninterruptibles.awaitUninterruptibly(BBHelper.releaseFinished, 1, TimeUnit.MINUTES))
                    BBHelper.timedOut = true;
            }
            try
            {
                zuper.call();
            }
            finally
            {
                if (cfs.name.equals(BBHelper.firstTable))
                    BBHelper.finishedDone.countDown();
            }
        }
    }

    public static class SessionErrorHelper
    {
        // StreamSession.onError
        @RuntimeType
        @SuppressWarnings("unused")
        public static Object onError(Throwable e, @SuperCall Callable<?> zuper) throws Exception
        {
            try
            {
                return zuper.call();
            }
            finally
            {
                if (Thread.currentThread() == BBHelper.firstReadThread && e != BBHelper.sessionFailure)
                    BBHelper.releaseFinished.countDown();
            }
        }
    }

    public static class WriterAbortHelper
    {
        // RangeAwareSSTableWriter.abort, SSTableZeroCopyWriter.abort
        @SuppressWarnings("unused")
        public static Throwable abort(Throwable accumulate, @This SSTableMultiWriter writer, @SuperCall Callable<Throwable> zuper) throws Exception
        {
            Throwable result = zuper.call();
            BBHelper.aborted.add(writer);
            return result;
        }
    }
}
