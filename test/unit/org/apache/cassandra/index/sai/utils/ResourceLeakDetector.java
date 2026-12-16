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

package org.apache.cassandra.index.sai.utils;

import java.lang.annotation.Annotation;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import com.carrotsearch.randomizedtesting.rules.StatementAdapter;

import org.junit.rules.TestRule;
import org.junit.runner.Description;
import org.junit.runners.model.Statement;

import org.apache.cassandra.utils.concurrent.Ref;

import static org.junit.Assert.assertEquals;

public class ResourceLeakDetector implements TestRule
{
    private AtomicInteger leaks;

    @Override
    public Statement apply(Statement statement, Description description)
    {
        if (isResourceLeakCheckEnabled(description))
        {
            return new StatementAdapter(statement)
            {
                @Override
                protected void before() throws Throwable
                {
                    ResourceLeakDetector.this.before();
                }

                @Override
                protected void afterAlways(List<Throwable> errors) throws Throwable
                {
                    ResourceLeakDetector.this.afterAlways();
                }

                @Override
                protected void afterIfSuccessful() throws Throwable
                {
                    ResourceLeakDetector.this.afterIfSuccessful();
                }
            };
        }
        return statement;
    }

    protected void before() throws Throwable
    {
        AtomicInteger leaks = new AtomicInteger();
        this.leaks = leaks;
        Ref.setOnLeak(state -> leaks.incrementAndGet());
    }

    protected void afterIfSuccessful()
    {
        assertEquals("Resource leaks were detected during this test. Add -Dcassandra.debugrefcount=true to analyze the leaks", 0, leaks.get());
    }

    protected void afterAlways()
    {
        Ref.setOnLeak(null);
    }

    private boolean isResourceLeakCheckEnabled(Description description)
    {
        return !hasAnnotation(description, SuppressLeakCheck.class);
    }

    private boolean hasAnnotation(Description description, Class<? extends Annotation> annotation)
    {
        return ((description.getAnnotation(annotation) != null) ||
                (description.getTestClass().getAnnotation(annotation) != null));
    }
}
