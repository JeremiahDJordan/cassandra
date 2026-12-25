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

package org.apache.cassandra.distributed.test.sai;

import java.util.concurrent.TimeUnit;

import org.apache.cassandra.utils.concurrent.CountDownLatch;

/**
 * Holds the threads that reach it for a table until it is released, for one minute at most.
 */
public class TableHold
{
    private volatile String table;
    private volatile CountDownLatch reached = CountDownLatch.newCountDownLatch(1);
    private volatile CountDownLatch released = CountDownLatch.newCountDownLatch(1);

    public void hold(String table)
    {
        reached = CountDownLatch.newCountDownLatch(1);
        released = CountDownLatch.newCountDownLatch(1);
        this.table = table;
    }

    public boolean isHeld()
    {
        return reached.count() == 0;
    }

    public void release()
    {
        table = null;
        released.decrement();
    }

    public void reach(String table)
    {
        if (!table.equals(this.table))
            return;

        reached.decrement();
        released.awaitUninterruptibly(1, TimeUnit.MINUTES);
    }
}
