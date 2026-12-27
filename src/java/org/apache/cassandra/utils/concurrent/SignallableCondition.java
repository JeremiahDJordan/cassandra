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

package org.apache.cassandra.utils.concurrent;

import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;

import static org.apache.cassandra.utils.concurrent.Condition.newOneTimeCondition;

/**
 * A one-time {@link Condition} that a deadline can end too, and that can run a task once it ends instead of waking a
 * thread that waits for it.
 */
public final class SignallableCondition
{
    private static final int WAITING = 0, SIGNALLED = 1, EXPIRED = 2;

    private static final AtomicIntegerFieldUpdater<SignallableCondition> stateUpdater
        = AtomicIntegerFieldUpdater.newUpdater(SignallableCondition.class, "state");
    private static final AtomicReferenceFieldUpdater<SignallableCondition, Runnable> onEndUpdater
        = AtomicReferenceFieldUpdater.newUpdater(SignallableCondition.class, Runnable.class, "onEnd");

    private final Condition condition = newOneTimeCondition();
    private volatile int state = WAITING;
    private volatile Runnable onEnd;

    /**
     * Returns true once signalled or expired, whichever is first.
     */
    public boolean isSignalled()
    {
        return state != WAITING;
    }

    public boolean isExpired()
    {
        return state == EXPIRED;
    }

    public void signalAll()
    {
        end(SIGNALLED);
    }

    /**
     * Ends the condition as if every wait for it had timed out.
     */
    public void expire()
    {
        end(EXPIRED);
    }

    /**
     * @return false if the deadline passed first, or the condition expired
     */
    public boolean awaitUntil(long deadlineNanos) throws InterruptedException
    {
        // the state is set before the waiting threads are woken
        if (state == WAITING)
            condition.awaitUntil(deadlineNanos);
        return state == SIGNALLED;
    }

    /**
     * Runs the task once the condition ends, on the thread that ends it. Returns false if it has already, and then
     * doesn't run the task. A task given before is dropped.
     */
    public boolean whenSignalled(Runnable task)
    {
        if (state != WAITING)
            return false;

        onEnd = task;
        // if the condition ends meanwhile, the thread that takes the task runs it
        return state == WAITING || !onEndUpdater.compareAndSet(this, task, null);
    }

    private void end(int endState)
    {
        if (state != WAITING || !stateUpdater.compareAndSet(this, WAITING, endState))
            return;

        condition.signalAll();
        if (onEnd != null)
        {
            Runnable task = onEndUpdater.getAndSet(this, null);
            if (task != null)
                task.run();
        }
    }
}
