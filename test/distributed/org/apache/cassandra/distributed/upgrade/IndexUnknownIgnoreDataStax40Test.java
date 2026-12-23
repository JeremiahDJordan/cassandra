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

package org.apache.cassandra.distributed.upgrade;

import org.junit.Test;

/**
 * The cases of {@link IndexUnknownIgnoreTest} that fail on purpose, from DataStax 4.0: there, the failure of the upgrade
 * from Apache Cassandra 4.0 ends the test case before the one from DataStax 4.0.
 */
public class IndexUnknownIgnoreDataStax40Test extends UpgradeTestBase
{
    @Test
    public void testIndexUnknownNoopNeedsAllowFilteringFromDataStax40() throws Throwable
    {
        IndexUnknownIgnoreTest.testIndexUnknownNoopNeedsAllowFiltering(new TestCase().upgradesToCurrentFromDataStax40());
    }

    @Test
    public void testIndexUnknownFailsFromDataStax40() throws Throwable
    {
        IndexUnknownIgnoreTest.testIndexUnknownFails(new TestCase().upgradesToCurrentFromDataStax40());
    }
}
