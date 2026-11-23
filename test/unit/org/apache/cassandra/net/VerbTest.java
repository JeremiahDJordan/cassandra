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

package org.apache.cassandra.net;

import java.io.IOException;
import java.util.Arrays;

import org.junit.Test;

import org.apache.cassandra.db.MutationVerbHandler;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class VerbTest
{
    @Test
    public void idsMatch()
    {
        for (Verb v : Verb.getValues())
            assertEquals(v, Verb.fromId(v.id));
    }

    @Test
    public void verbName()
    {
        // MUTATION_RSP is the first
        Verb v = Verb.getValues().get(0);
        assertEquals("MUTATION_RSP", v.toString());
    }

    @Test
    public void invalidVerbIdThrows()
    {
        boolean threw = false;
        try
        {
            Verb.fromId(-1);
        }
        catch (IllegalArgumentException e)
        {
            threw = true;
        }
        assertTrue("Invalid verb identifier was valid", threw);
    }

    @Test
    public void mutationVerbHasMutationHandler()
    {
        Verb mutationReqVerb = Verb.fromId(Verb.MUTATION_REQ.id);
        assertEquals(MutationVerbHandler.instance, mutationReqVerb.handler());
    }

    private static class CountingVerbHandler implements IVerbHandler<Integer>
    {
        public int count;
        @Override
        public void doVerb(Message<Integer> message)
        {
            count++;
        }
    }

    private static class DoubleCaller implements IVerbHandler<Integer>
    {
        IVerbHandler<Integer> handler;
        public DoubleCaller(IVerbHandler<Integer> handler)
        {
           this.handler = handler;
        }

        @Override
        public void doVerb(Message<Integer> message) throws IOException
        {
            handler.doVerb(message);
            handler.doVerb(message);
        }
    }

    @Test
    public void decorateHandler() throws IOException
    {
        CountingVerbHandler handler = new CountingVerbHandler();
        Verb decoratedVerb = Verb.UNUSED_CUSTOM_VERB;
        Verb.decorateHandler(Arrays.asList(decoratedVerb), (oldHandler) -> handler);

        Verb.decorateHandler(Arrays.asList(decoratedVerb), (oldHandler) -> new DoubleCaller((IVerbHandler<Integer>) oldHandler));
        decoratedVerb.handler().doVerb(null);
        assertEquals(2, handler.count);
    }
}
