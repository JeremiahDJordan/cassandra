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

package org.apache.cassandra.tcm.serialization;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class VersionTest
{
    @Test
    public void testDataStaxVersion()
    {
        assertEquals(Version.DS_1, Version.fromInt(1010));
        assertEquals(10, Version.apacheBaseline(Version.DS_1.asInt()));
        assertEquals(1, Version.dataStaxLevel(Version.DS_1.asInt()));
        assertEquals(0, Version.dataStaxLevel(Version.V10.asInt()));

        assertTrue(Version.DS_1.isAtLeast(Version.V10));
        assertTrue(Version.DS_1.isAtLeast(Version.V0));
        assertFalse(Version.DS_1.isAfter(Version.V10));
        assertTrue(Version.DS_1.isAfter(Version.V9));
        assertFalse(Version.DS_1.isBefore(Version.V10));
        assertTrue(Version.V10.isEqualOrBefore(Version.DS_1));
        assertTrue(Version.V9.isEqualOrBefore(Version.DS_1));
        assertFalse(Version.V10.isAtLeast(Version.DS_1));
        assertTrue(Version.V10.isBefore(Version.DS_1));
        assertTrue(Version.V10.isEqualOrBefore(Version.V10));
        assertFalse(Version.DS_1.isEqualOrBefore(Version.V10));
        assertFalse(Version.DS_1.isEqualOrBefore(Version.V9));
        assertTrue(Version.OLD.isBefore(Version.V0));
        assertTrue(Version.UNKNOWN.isAtLeast(Version.DS_1));
    }

    @Test
    public void testLaterApacheVersion()
    {
        // a later Apache version, and the DataStax version on top of it
        int v11 = Version.V11.asInt();
        int ds1v11 = Version.DS_1_V11.asInt();
        assertEquals(1000 + v11, ds1v11);
        assertFalse(Version.isAtLeast(Version.DS_1.asInt(), v11));
        assertFalse(Version.isAtLeast(v11, Version.DS_1.asInt()));
        assertTrue(Version.isAtLeast(v11, Version.V10.asInt()));
        assertTrue(Version.isAtLeast(ds1v11, v11));
        assertTrue(Version.isAtLeast(ds1v11, Version.DS_1.asInt()));
        assertTrue(Version.isAtLeast(ds1v11, Version.V10.asInt()));
    }
}
