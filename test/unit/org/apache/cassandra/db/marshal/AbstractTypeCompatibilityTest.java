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

package org.apache.cassandra.db.marshal;

import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.db.marshal.AbstractTypeTest.RowImplementation;
import org.apache.cassandra.utils.asserts.SoftAssertionsWithLimit;
import org.assertj.core.api.SoftAssertions;

import static org.apache.cassandra.utils.AbstractTypeGenerators.forEachTypesPair;
import static org.apache.cassandra.utils.AbstractTypeGenerators.getTypeSupport;

/**
 * The compatibility of each pair of types that {@link AbstractTypeTest} generates.
 */
@SuppressWarnings({ "unchecked", "rawtypes" })
@RunWith(Parameterized.class)
public class AbstractTypeCompatibilityTest
{
    static
    {
        AbstractTypeTest.configureTypeGenerators();
    }

    @Parameterized.Parameter
    public RowImplementation implementation;

    @Parameterized.Parameters(name = "{0}")
    public static RowImplementation[] implementations()
    {
        return RowImplementation.values();
    }

    @BeforeClass
    public static void beforeClass()
    {
        AbstractTypeTest.beforeClass();
    }

    @Before
    public void setImplementation()
    {
        AbstractTypeTest.implementation = implementation;
    }

    @Test
    public void testImplementedCompatibility()
    {
        SoftAssertions assertions = new SoftAssertionsWithLimit(100);

        forEachTypesPair(true, (l, r) -> {
            if (l instanceof MultiCellCapableType && l.isMultiCell && ((MultiCellCapableType<?>) l).nameComparator().referencesDuration())
                return;
            if (r instanceof MultiCellCapableType && r.isMultiCell && ((MultiCellCapableType<?>) r).nameComparator().referencesDuration())
                return;
            if (l.equals(r) != r.equals(l)) // creating a soft assertion for each of the pairs would take most of the time
                assertions.fail("equals symmetricity for %s and %s", l, r);
            AbstractTypeTest.verifyTypesCompatibility(l, r, getTypeSupport(r).valueGen, assertions);
        });

        assertions.assertAll();
    }
}
