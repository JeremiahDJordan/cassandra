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

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Finds what is open and whose clean-up has a reference to itself, as {@link Ref} does every 15 minutes. If nobody closes it, that is never noticed.
 */
public final class SelfReferences
{
    private SelfReferences()
    {
    }

    /**
     * @return what they are, of files their paths
     */
    public static List<String> find() throws Exception
    {
        Ref.Visitor visitor = new Ref.Visitor();
        visitor.haveLoops = Collections.newSetFromMap(new IdentityHashMap<>());
        // the visitors share a map without a lock
        if (Ref.STRONG_LEAK_DETECTOR == null)
            visitor.run();
        else
            Ref.STRONG_LEAK_DETECTOR.submit(visitor).get();
        return visitor.haveLoops.stream().map(Ref.GlobalState::toString).collect(Collectors.toList());
    }
}
