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

package org.apache.cassandra.io.util;

import org.apache.cassandra.utils.INativeLibrary;

/**
 * Tells whether a thread has waited, as for a read from the disk, or whether others only had its core. A read that took
 * long can be either. Linux counts how often a thread gives up its core by itself, whether it reads a file or touches a
 * page of a mapped one.
 * <p>
 * To wait for a lock or for the end of a garbage collection counts as well.
 * <p>
 * Only for the thread that has made it.
 */
public final class ThreadWaits
{
    private long last = INativeLibrary.instance.getVoluntarySwitches();

    /**
     * @return whether the thread has waited since the last call, or since this was made. Also true where that isn't known,
     * so that the time of a read decides alone.
     */
    public boolean mayHaveWaited()
    {
        long before = last;
        last = INativeLibrary.instance.getVoluntarySwitches();
        return last < 0 || last > before;
    }
}
