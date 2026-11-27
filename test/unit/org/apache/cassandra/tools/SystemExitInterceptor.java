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

package org.apache.cassandra.tools;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntConsumer;

import net.bytebuddy.agent.ByteBuddyAgent;
import net.bytebuddy.agent.builder.AgentBuilder;
import net.bytebuddy.asm.Advice;

import org.apache.cassandra.utils.Shared;

import static net.bytebuddy.matcher.ElementMatchers.is;
import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.none;

/**
 * Turns {@link Runtime#exit} and {@link Runtime#halt} into a {@link SystemExitException} between {@link #block()}
 * and {@link #unblock()}. Java 24 and later cannot install a SecurityManager to do this, so an agent adds the check
 * to {@link Runtime}, which can only see JDK classes and so finds the handler in the system properties.
 */
@Shared
public final class SystemExitInterceptor
{
    private static final String HANDLER = "cassandra.test.system_exit_handler";
    private static final AtomicInteger blocked = new AtomicInteger();
    private static boolean installed;

    private SystemExitInterceptor()
    {
    }

    public static synchronized void block()
    {
        if (!installed)
        {
            System.getProperties().put(HANDLER, (IntConsumer) status -> {
                if (blocked.get() > 0)
                    throw new SystemExitException(status);
            });
            new AgentBuilder.Default()
            .disableClassFormatChanges()
            .with(AgentBuilder.RedefinitionStrategy.RETRANSFORMATION)
            .ignore(none())
            .type(is(Runtime.class))
            .transform((builder, type, loader, module, domain) -> builder.visit(Advice.to(ExitAdvice.class).on(named("exit").or(named("halt")))))
            .installOn(ByteBuddyAgent.install());
            installed = true;
        }
        blocked.incrementAndGet();
    }

    public static void unblock()
    {
        blocked.decrementAndGet();
    }

    public static class ExitAdvice
    {
        @Advice.OnMethodEnter
        public static void onEnter(@Advice.Argument(0) int status)
        {
            Object handler = System.getProperties().get(HANDLER);
            if (handler instanceof IntConsumer)
                ((IntConsumer) handler).accept(status);
        }
    }
}
