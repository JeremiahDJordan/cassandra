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

package org.apache.cassandra.service.reads.thresholds;

import java.util.EnumSet;

import org.junit.Test;

import org.apache.cassandra.net.ParamType;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class WarningContextTest
{
    @Test
    public void testIsSupported()
    {
        assertFalse(WarningContext.isSupported(EnumSet.noneOf(ParamType.class)));
        assertFalse(WarningContext.isSupported(EnumSet.of(ParamType.TRACE_SESSION)));
        assertTrue(WarningContext.isSupported(EnumSet.of(ParamType.TOMBSTONE_WARNING)));
        assertTrue(WarningContext.isSupported(EnumSet.of(ParamType.TRACE_SESSION, ParamType.TOMBSTONE_WARNING)));
    }
}
