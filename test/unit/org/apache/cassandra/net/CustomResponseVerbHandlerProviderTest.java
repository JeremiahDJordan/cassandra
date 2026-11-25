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
package org.apache.cassandra.net;

import org.junit.BeforeClass;
import org.junit.Test;

import static org.apache.cassandra.config.CassandraRelevantProperties.CUSTOM_RESPONSE_VERB_HANDLER_PROVIDER;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

public class CustomResponseVerbHandlerProviderTest
{
    public static class TestProvider implements CustomResponseVerbHandlerProvider
    {
        static final IVerbHandler<?> handler = message -> {};

        @Override
        public IVerbHandler<?> get()
        {
            return handler;
        }
    }

    @BeforeClass
    public static void setUpClass()
    {
        // read when CustomResponseVerbHandlerProvider is loaded, with Verb
        CUSTOM_RESPONSE_VERB_HANDLER_PROVIDER.setString(TestProvider.class.getName());
    }

    @Test
    public void testResponsesUseTheCustomHandler()
    {
        for (Verb verb : new Verb[]{ Verb.REQUEST_RSP, Verb.FAILURE_RSP })
        {
            assertSame(verb.name(), TestProvider.handler, verb.handler());
            assertTrue(verb.name(), verb.isManagedResponse());
        }
    }
}
