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
package org.apache.cassandra.hints;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Queue;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.RateLimiter;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.DebuggableTask.RunnableDebuggableTask;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.exceptions.CoordinatorBehindException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.RequestExecutionException;
import org.apache.cassandra.exceptions.RequestFailure;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.exceptions.RetryOnDifferentSystemException;
import org.apache.cassandra.exceptions.UnknownTableException;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.metrics.HintsServiceMetrics;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.RequestCallback;
import org.apache.cassandra.service.AccordTimestamps;
import org.apache.cassandra.service.accord.IAccordService.IAccordResult;
import org.apache.cassandra.service.accord.txn.TxnResult;
import org.apache.cassandra.service.consensus.migration.ConsensusMigrationMutationHelper;
import org.apache.cassandra.service.consensus.migration.ConsensusMigrationMutationHelper.SplitMutation;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ownership.DataPlacement;
import org.apache.cassandra.tcm.ownership.VersionedEndpoints;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.MonotonicClock;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.concurrent.Condition;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.UncheckedInterruptedException;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static org.apache.cassandra.hints.HintsDispatcher.Callback.Outcome.FAILURE;
import static org.apache.cassandra.hints.HintsDispatcher.Callback.Outcome.INTERRUPTED;
import static org.apache.cassandra.hints.HintsDispatcher.Callback.Outcome.RETRY_DIFFERENT_SYSTEM;
import static org.apache.cassandra.hints.HintsDispatcher.Callback.Outcome.SUCCESS;
import static org.apache.cassandra.hints.HintsDispatcher.Callback.Outcome.TIMEOUT;
import static org.apache.cassandra.hints.HintsService.RETRY_ON_DIFFERENT_SYSTEM_UUID;
import static org.apache.cassandra.metrics.HintsServiceMetrics.ACCORD_HINT_ENDPOINT;
import static org.apache.cassandra.metrics.HintsServiceMetrics.updateDelayMetrics;
import static org.apache.cassandra.net.Verb.HINT_REQ;
import static org.apache.cassandra.service.accord.txn.TxnResult.Kind.retry_new_protocol;
import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;
import static org.apache.cassandra.utils.concurrent.Condition.newOneTimeCondition;

/**
 * Dispatches a single hints file to a specified node in a batched manner.
 *
 * Uses either {@link HintMessage.Encoded} - when dispatching hints into a node with the same messaging version as the hints file,
 * or {@link HintMessage}, when conversion is required.
 */
final class HintsDispatcher implements AutoCloseable
{
    private static final Logger logger = LoggerFactory.getLogger(HintsDispatcher.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);

    private enum Action { CONTINUE, ABORT }

    private final HintsReader reader;
    final UUID hostId;

    @Nullable
    final InetAddressAndPort address;
    private final int messagingVersion;
    private final BooleanSupplier abortRequested;

    private InputPosition currentPagePosition;

    // Hints from the batch log that were attempted on Accord don't have a list of hosts that need hinting
    // since Accord doesn't expose that on failure. If Accord no longer manages the range for this hint then we need
    // to send the hint to all replicas after the page succeeds. The same goes for hints of a node that has left, as the
    // new owners of its ranges may have streamed them from it.
    private final Queue<Hint> hintsNeedingRehinting = new LinkedList<>();

    private HintsDispatcher(HintsReader reader, UUID hostId, @Nullable InetAddressAndPort address, int messagingVersion, BooleanSupplier abortRequested)
    {
        checkArgument(address == null || !hostId.equals(RETRY_ON_DIFFERENT_SYSTEM_UUID), "address must be null if hostId is " + RETRY_ON_DIFFERENT_SYSTEM_UUID);
        currentPagePosition = null;

        this.reader = reader;
        this.hostId = hostId;
        this.address = address;
        this.messagingVersion = messagingVersion;
        this.abortRequested = abortRequested;
    }

    static HintsDispatcher create(File file, RateLimiter rateLimiter, @Nullable InetAddressAndPort address, UUID hostId, BooleanSupplier abortRequested)
    {
        int messagingVersion = address == null ? MessagingService.current_version : MessagingService.instance().versions.get(address);
        HintsDispatcher dispatcher = new HintsDispatcher(HintsReader.open(file, rateLimiter), hostId, address, messagingVersion, abortRequested);
        HintDiagnostics.dispatcherCreated(dispatcher);
        return dispatcher;
    }

    public void close()
    {
        HintDiagnostics.dispatcherClosed(this);
        reader.close();
    }

    String destination()
    {
        if (address != null)
            return address.toString();
        return hostId.equals(RETRY_ON_DIFFERENT_SYSTEM_UUID) ? "RETRY_ON_DIFFERENT_SYSTEM" : "the current replicas";
    }

    void seek(InputPosition position)
    {
        reader.seek(position);
    }

    /**
     * @return whether or not dispatch completed entirely and successfully
     */
    boolean dispatch()
    {
        for (HintsReader.Page page : reader)
        {
            currentPagePosition = page.position;
            if (dispatch(page) != Action.CONTINUE)
                return false;
        }

        return true;
    }

    /**
     * @return offset of the first non-delivered page
     */
    InputPosition dispatchPosition()
    {
        return currentPagePosition;
    }


    // retry in case of a timeout; stop in case of a failure, host going down, or delivery paused
    private Action dispatch(HintsReader.Page page)
    {
        HintDiagnostics.dispatchPage(this);
        return sendHintsAndAwait(page);
    }

    private Action sendHintsAndAwait(HintsReader.Page page)
    {
        try
        {
            return doSendHintsAndAwait(page, null);
        }
        catch (InvalidRequestException e)
        {
            // the table of a hint was dropped after the hint was read
            logger.info("Could not route the hints of file {} to {}: {}", reader.descriptor().fileName(), destination(), e.getMessage());
            return Action.ABORT;
        }
        finally
        {
            hintsNeedingRehinting.clear();
        }
    }

    /**
     * @param retriedHints the hints of the page to send again, or null to send the whole page
     */
    private Action doSendHintsAndAwait(HintsReader.Page page, @Nullable List<Hint> retriedHints)
    {
        List<Callback> callbacks = new ArrayList<>();
        // the hint each callback is for, encoded or not
        List<ByteBuffer> sentBuffers = new ArrayList<>();
        List<Hint> sentHints = new ArrayList<>();

        /*
         * If hints file messaging version matches the version of the target host, we'll use the optimised path -
         * skipping the redundant decoding/encoding cycle of the already encoded hint.
         *
         * If that is not the case, we'll need to perform conversion to a newer (or an older) format, and decoding the hint
         * is an unavoidable intermediate step.
         *
         * If these hints are from the batchlog and were originally attempted on Accord, or if their node has left, then
         * we also need to decode so we can route the Hint contents appropriately.
         *
         * Hints that are retried because they got retry on different system errors are sent decoded, since the
         * sendEncodedHints path won't re-route the mutation and will trigger the same retry on different system error.
         */
        boolean hasNoTarget = address == null;
        boolean sendEncodedHints = reader.descriptor().messagingVersion() == messagingVersion && !hasNoTarget && retriedHints == null;
        Action action = sendEncodedHints
                      ? sendHints(page.buffersIterator(), callbacks, sentBuffers, this::sendEncodedHint)
                      : sendHints(retriedHints == null ? page.hintsIterator() : retriedHints.iterator(), callbacks, sentHints, this::sendHint);

        if (action == Action.ABORT)
            return action;

        List<ByteBuffer> retryDifferentSystemBuffers = new ArrayList<>();
        List<Hint> retryDifferentSystemHints = new ArrayList<>();
        long success = 0, failures = 0, timeouts = 0, retryDifferentSystem = 0;
        for (int i = 0; i < callbacks.size(); i++)
        {
            Callback cb = callbacks.get(i);
            Callback.Outcome outcome = cb.await();
            if (outcome == Callback.Outcome.SUCCESS) success++;
            else if (outcome == Callback.Outcome.FAILURE) failures++;
            else if (outcome == Callback.Outcome.TIMEOUT) timeouts++;
            else if (outcome == RETRY_DIFFERENT_SYSTEM)
            {
                if (sendEncodedHints)
                    retryDifferentSystemBuffers.add(sentBuffers.get(i));
                else
                    retryDifferentSystemHints.add(sentHints.get(i));
                retryDifferentSystem++;
            }
            else throw new IllegalStateException("Unhandled outcome: " + outcome);
        }

        if (failures + timeouts + retryDifferentSystem == 0)
        {
            long notApplied = applyLocally();
            success -= notApplied;
            failures += notApplied;
        }

        updateMetrics(success, failures, timeouts, retryDifferentSystem);

        // If the only errors were retryDifferentSystem and we aren't already filtering the hints then retry
        // immediately otherwise we will repeat the page later including any successful hints we may have already delivered
        // Hints without a target can hit RETRY_DIFFERENT_SYSTEM but don't need to be retried here and it could result
        // in the same hint ending up in hintsNeedingRehinting twice
        boolean failedRetryDifferentSystem = false;
        if (retryDifferentSystem > 0 && failures < 1 && timeouts < 1 && retriedHints == null && !hasNoTarget)
        {
            if (sendEncodedHints)
                retryDifferentSystemHints = decode(retryDifferentSystemBuffers);

            Action retryResult = Action.ABORT;
            if (retryDifferentSystemHints != null)
            {
                // as the reader does, leave out the hints that have expired since they were read
                retryDifferentSystemHints.removeIf(hint -> !hint.isLive());
                retryResult = doSendHintsAndAwait(page, retryDifferentSystemHints);
            }
            if (retryResult != Action.CONTINUE)
                failedRetryDifferentSystem = true;
        }

        // Hints without a target need to return abort if any hint needs to be retried and retry the whole page
        // since we don't want hints to ping pong back and forth via hintsNeedingRehinting. A retried hint that is
        // rejected again is not delivered either.
        if (failures > 0 || timeouts > 0 || failedRetryDifferentSystem || ((hasNoTarget || retriedHints != null) && retryDifferentSystem > 0))
        {
            HintDiagnostics.pageFailureResult(this, success, failures, timeouts, retryDifferentSystem);
            return Action.ABORT;
        }
        else
        {
            HintDiagnostics.pageSuccessResult(this, success, failures, timeouts, retryDifferentSystem);
            return rehintHintsNeedingRehinting() ? Action.CONTINUE : Action.ABORT;
        }
    }

    /**
     * Writes the hints for the current replicas.
     *
     * @return false if that failed, so that the page is dispatched again later
     */
    private boolean rehintHintsNeedingRehinting()
    {
        if (hintsNeedingRehinting.isEmpty())
            return true;

        try
        {
            long failedDiskWrites = HintsService.instance.failedDiskWrites();
            ClusterMetadata cm = ClusterMetadata.current();
            Set<UUID> hostIds = new HashSet<>();
            for (Hint hint : hintsNeedingRehinting)
            {
                // dropped after the hint was read
                if (cm.schema.maybeGetKeyspaceMetadata(hint.mutation.getKeyspaceName()).isEmpty())
                    continue;

                hostIds.addAll(HintsService.instance.writeForAllReplicas(hint));
            }
            // the file of these hints is deleted after its last page
            HintsService.instance.flushAndFsyncBlockingly(hostIds, failedDiskWrites);
            return true;
        }
        catch (UncheckedInterruptedException e)
        {
            throw e;
        }
        catch (Throwable t)
        {
            JVMStabilityInspector.inspectThrowable(t);
            logger.warn("Failed to write the hints for {} again for the current replicas, will retry", hostId, t);
            return false;
        }
    }

    /**
     * Applies the hints that need rehinting on this node if it is a replica, because it's possible that we never applied
     * them locally. No hints are written for this node.
     *
     * @return the number of hints that weren't applied, counted from the first one that failed or didn't finish in time
     */
    private long applyLocally()
    {
        ClusterMetadata cm = ClusterMetadata.current();
        List<Future<?>> writes = new ArrayList<>();
        for (Hint hint : hintsNeedingRehinting)
        {
            // dropped after the hint was read
            if (cm.schema.maybeGetKeyspaceMetadata(hint.mutation.getKeyspaceName()).isEmpty())
                continue;

            Mutation mutation = hint.mutation;
            DataPlacement dataPlacement = cm.placement(cm.schema.getKeyspace(mutation.getKeyspaceName()).getMetadata().params.replication);
            VersionedEndpoints.ForToken forToken = dataPlacement.writes.forToken(mutation.key().getToken());
            Replica self = forToken.get().selfIfPresent();
            if (self != null)
            {
                writes.add(Stage.MUTATION.submit(new RunnableDebuggableTask()
                {
                    private final long approxCreationTimeNanos = MonotonicClock.Global.approxTime.now();
                    private volatile long approxStartTimeNanos;

                    @Override
                    public void run()
                    {
                        approxStartTimeNanos = MonotonicClock.Global.approxTime.now();
                        Mutation filtered = hint.filterOutdated(mutation);
                        if (filtered != null)
                            filtered.apply();
                    }

                    @Override
                    public long creationTimeNanos()
                    {
                        return approxCreationTimeNanos;
                    }

                    @Override
                    public long startTimeNanos()
                    {
                        return approxStartTimeNanos;
                    }

                    @Override
                    public String description()
                    {
                        return "HintsService rehinting Accord txn";
                    }
                }));
            }
        }

        for (int i = 0; i < writes.size(); i++)
        {
            Future<?> write = writes.get(i);
            // each write has its own deadline, so that a page with many of them can complete on a slow node
            if (write.awaitUntilThrowUncheckedOnInterrupt(HINT_REQ.expiresAtNanos(approxTime.now())) && write.isSuccess())
                continue;

            noSpamLogger.warn("Failed to apply a hint locally, it will be dispatched again", write.cause());
            return writes.size() - i;
        }
        return 0;
    }

    private void updateMetrics(long success, long failures, long timeouts, long retryDifferentSystem)
    {
        HintsServiceMetrics.hintsSucceeded.mark(success);
        HintsServiceMetrics.hintsFailed.mark(failures);
        HintsServiceMetrics.hintsTimedOut.mark(timeouts);
        HintsServiceMetrics.hintsRetryDifferentSystem.mark(retryDifferentSystem);
    }

    /**
     * Decodes encoded hints of this file, leaving out those for tables that have been dropped.
     *
     * @return the hints, or null if one of them is for a table this node doesn't know
     */
    @Nullable
    private List<Hint> decode(List<ByteBuffer> buffers)
    {
        List<Hint> hints = new ArrayList<>(buffers.size());
        for (ByteBuffer buffer : buffers)
        {
            try (DataInputBuffer in = new DataInputBuffer(buffer, true))
            {
                hints.add(Hint.serializer.deserialize(in, reader.descriptor().messagingVersion()));
            }
            catch (CoordinatorBehindException e)
            {
                // the table has been dropped
            }
            catch (UnknownTableException e)
            {
                return null;
            }
            catch (IOException e)
            {
                throw new FSReadError(e, reader.descriptor().fileName());
            }
        }
        return hints;
    }

    /*
     * Sending hints in compatibility mode.
     */
    private <T> Action sendHints(Iterator<T> hints, Collection<Callback> callbacks, List<T> sent, Function<T, Callback> sendFunction)
    {
        while (hints.hasNext())
        {
            if (abortRequested.getAsBoolean())
            {
                HintDiagnostics.abortRequested(this);
                return Action.ABORT;
            }

            T hint = hints.next();
            callbacks.add(sendFunction.apply(hint));
            sent.add(hint);
        }
        return Action.CONTINUE;
    }

    private Callback sendHint(Hint hint)
    {
        ClusterMetadata cm = ClusterMetadata.current();
        SplitHint splitHint = splitHintIntoAccordAndNormal(cm, hint);
        Mutation accordHintMutation = splitHint.accordMutation;
        Dispatcher.RequestTime requestTime;
        IAccordResult<TxnResult> accordTxnResult = null;
        if (accordHintMutation != null)
        {
            requestTime = Dispatcher.RequestTime.forImmediateExecution();
            accordTxnResult = accordHintMutation != null ? ConsensusMigrationMutationHelper.instance().mutateWithAccordAsync(cm, accordHintMutation, null, requestTime, AccordTimestamps.DECLARED) : null;
        }

        Hint normalHint = splitHint.normalHint;
        Callback callback = new Callback(address, hint.creationTime, accordTxnResult);
        if (normalHint != null)
        {
            // Without an address, the hint was supposed to be done on Accord for the batch log, but Accord no longer manages
            // that table/range, or its node has left. We don't know which nodes (if any) are missing the Mutation.
            // Convert them to per replica hints *after* all the hints in this page have been applied so we can be reasonably sure
            // this page isn't going to be played again thus avoiding any futher amplification from the same hint being
            // replayed and repeatedly converted to per replica hints
            if (address == null)
            {
                callback.onResponse(null);
                hintsNeedingRehinting.add(normalHint);
            }
            else
            {
                Message<?> message = Message.out(HINT_REQ, new HintMessage(hostId, normalHint));
                MessagingService.instance().sendWithCallback(message, address, callback);
            }
        }
        else
        {
            // Don't wait for a normal response that will never come since no hints were sent
            callback.onResponse(null);
        }

        return callback;
    }

    /**
     * Result of splitting a hint across Accord and non-transactional boundaries
     */
    private class SplitHint
    {
        private final Mutation accordMutation;
        private final Hint normalHint;

        public SplitHint(Mutation accordMutation, Hint normalHint)
        {
            this.accordMutation = accordMutation;
            this.normalHint = normalHint;
        }

        @Override
        public String toString()
        {
            return "SplitHint{" +
                   "accordMutation=" + accordMutation +
                   ", normalHint=" + normalHint +
                   '}';
        }
    }

    private SplitHint splitHintIntoAccordAndNormal(ClusterMetadata cm, Hint hint)
    {
        SplitMutation<Mutation> splitMutation = ConsensusMigrationMutationHelper.instance().splitMutationIntoAccordAndNormal(hint.mutation, cm);
        if (splitMutation.accordMutation == null)
            return new SplitHint(null, hint);
        // unlike the normal part, it isn't filtered by the replicas
        Mutation accordMutation = hint.filterOutdated(splitMutation.accordMutation);
        if (splitMutation.normalMutation == null)
            return new SplitHint(accordMutation, null);
        Hint normalHint = Hint.create(splitMutation.normalMutation, hint.creationTime, hint.ttl());
        return new SplitHint(accordMutation, normalHint);
    }

    /*
     * Sending hints in raw mode.
     */

    private Callback sendEncodedHint(ByteBuffer hint)
    {
        HintMessage.Encoded message = new HintMessage.Encoded(hostId, hint, messagingVersion);
        Callback callback = new Callback(address, message.getHintCreationTime());
        MessagingService.instance().sendWithCallback(Message.out(HINT_REQ, message), address, callback);
        return callback;
    }

    static final class Callback implements RequestCallback, BiConsumer<TxnResult, Throwable>
    {
        enum Outcome { SUCCESS, TIMEOUT, FAILURE, INTERRUPTED, RETRY_DIFFERENT_SYSTEM }

        private final long start = approxTime.now();
        private final Condition condition = newOneTimeCondition();
        private Outcome normalOutcome;
        private Outcome accordOutcome;
        @Nullable
        private final InetAddressAndPort to;
        private final long hintCreationNanoTime;

        private Callback(@Nonnull InetAddressAndPort to, long hintCreationTimeMillisSinceEpoch)
        {
            this(to, hintCreationTimeMillisSinceEpoch, null);
        }

        @VisibleForTesting
        Callback(@Nullable InetAddressAndPort to, long hintCreationTimeMillisSinceEpoch, @Nullable IAccordResult<TxnResult> accordTxnResult)
        {
            this.to = to != null ? to : ACCORD_HINT_ENDPOINT;
            this.hintCreationNanoTime = approxTime.translate().fromMillisSinceEpoch(hintCreationTimeMillisSinceEpoch);
            if (accordTxnResult != null)
                accordTxnResult.addCallback(this);
            else
                accordOutcome = SUCCESS;
        }

        Outcome await()
        {
            boolean timedOut;
            try
            {
                timedOut = !condition.awaitUntil(HINT_REQ.expiresAtNanos(start));
            }
            catch (InterruptedException e)
            {
                logger.warn("Hint dispatch was interrupted", e);
                return INTERRUPTED;
            }
            normalOutcome = timedOut ? TIMEOUT : normalOutcome;

            return outcome();
        }

        private Outcome outcome()
        {
            checkState((normalOutcome != null && accordOutcome != null) || (normalOutcome != SUCCESS || accordOutcome != SUCCESS), "Outcome for both normal and accord hint delivery should be known");
            if (normalOutcome == TIMEOUT || accordOutcome == TIMEOUT)
                return TIMEOUT;
            if (normalOutcome == FAILURE || accordOutcome == FAILURE)
                return FAILURE;
            if (normalOutcome == RETRY_DIFFERENT_SYSTEM || accordOutcome == RETRY_DIFFERENT_SYSTEM)
                return RETRY_DIFFERENT_SYSTEM;
            checkState(normalOutcome == SUCCESS && accordOutcome == SUCCESS, "Hint delivery should have been successful");
            return SUCCESS;
        }

        private synchronized void maybeSignal()
        {
            if ((normalOutcome != null && accordOutcome != null) || normalOutcome == FAILURE || accordOutcome == FAILURE)
            {
                updateDelayMetrics(to, approxTime.now() - this.hintCreationNanoTime);
                condition.signalAll();
            }
        }

        @Override
        public boolean invokeOnFailure()
        {
            return true;
        }

        @Override
        public void onFailure(InetAddressAndPort from, RequestFailure failureMessage)
        {
            if (failureMessage.reason == RequestFailureReason.RETRY_ON_DIFFERENT_TRANSACTION_SYSTEM)
                normalOutcome = RETRY_DIFFERENT_SYSTEM;
            else
                normalOutcome = FAILURE;
            maybeSignal();
        }

        @Override
        public void onResponse(Message msg)
        {
            normalOutcome = SUCCESS;
            maybeSignal();
        }

        @Override
        public void accept(TxnResult success, Throwable fail)
        {
            if (fail != null)
            {
                if (fail instanceof RequestExecutionException || fail instanceof RetryOnDifferentSystemException)
                {
                    if (fail instanceof RetryOnDifferentSystemException)
                        accordOutcome = RETRY_DIFFERENT_SYSTEM;
                    else
                        accordOutcome = TIMEOUT;
                    String msg = "Accord hint delivery transaction failed retriably";
                    if (noSpamLogger.getStatement(msg).shouldLog(Clock.Global.nanoTime()))
                        logger.error(msg, fail);
                }
                else
                {
                    accordOutcome = FAILURE;
                    String msg = "Accord hint delivery transaction failed permanently";
                    if (noSpamLogger.getStatement(msg).shouldLog(Clock.Global.nanoTime()))
                        logger.error(msg, fail);
                }
            }
            else
            {
                if (success.kind() == retry_new_protocol)
                    accordOutcome = RETRY_DIFFERENT_SYSTEM;
                else
                    accordOutcome = SUCCESS;
            }
            maybeSignal();
        }
    }
}
