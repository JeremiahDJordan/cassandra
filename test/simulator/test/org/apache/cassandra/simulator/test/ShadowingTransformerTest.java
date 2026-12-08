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

package org.apache.cassandra.simulator.test;

import java.util.HashMap;
import java.util.Map;

import org.junit.Assert;
import org.junit.Test;
import org.objectweb.asm.ClassReader;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;

import org.apache.cassandra.simulator.asm.InterceptClasses;
import org.apache.cassandra.simulator.asm.NemesisFieldSelectors;
import org.apache.cassandra.simulator.systems.InterceptorOfSystemMethods;

public class ShadowingTransformerTest
{
    // per method name: [calls to Object.hashCode(), calls to InterceptorOfSystemMethods.Global.hashCode(Object)]
    private static Map<String, int[]> hashCodeCalls(byte[] bytes)
    {
        Map<String, int[]> calls = new HashMap<>();
        new ClassReader(bytes).accept(new ClassVisitor(Opcodes.ASM9)
        {
            @Override
            public MethodVisitor visitMethod(int access, String name, String descriptor, String signature, String[] exceptions)
            {
                int[] counts = calls.computeIfAbsent(name, ignore -> new int[2]);
                return new MethodVisitor(Opcodes.ASM9)
                {
                    @Override
                    public void visitMethodInsn(int opcode, String owner, String method, String desc, boolean isInterface)
                    {
                        if (method.equals("hashCode") && owner.equals("java/lang/Object") && desc.equals("()I"))
                            ++counts[0];
                        if (method.equals("hashCode") && owner.equals("org/apache/cassandra/simulator/systems/InterceptorOfSystemMethods$Global"))
                            ++counts[1];
                    }
                };
            }
        }, 0);
        return calls;
    }

    @Test
    public void testBucketHashesUseClassNames()
    {
        InterceptClasses interceptClasses = new InterceptClasses(() -> 0f, () -> 0f, NemesisFieldSelectors.get(), ClassLoader.getSystemClassLoader(), name -> false);
        Map<String, int[]> map = hashCodeCalls(interceptClasses.apply("org.apache.cassandra.simulator.systems.InterceptibleConcurrentHashMap", null));
        Assert.assertEquals(0, map.get("get")[0]);
        Assert.assertEquals(1, map.get("get")[1]);
        Assert.assertEquals(0, map.get("putVal")[0]);
        Assert.assertEquals(1, map.get("putVal")[1]);
        Assert.assertEquals(0, map.get("hashCode")[1]);

        Map<String, int[]> node = hashCodeCalls(interceptClasses.apply("org.apache.cassandra.simulator.systems.InterceptibleConcurrentHashMap$Node", null));
        Assert.assertEquals(2, node.get("hashCode")[0]);
        Assert.assertEquals(0, node.get("hashCode")[1]);

        Assert.assertEquals("java.lang.String".hashCode(), InterceptorOfSystemMethods.Global.hashCode(String.class));
        Assert.assertEquals("a".hashCode(), InterceptorOfSystemMethods.Global.hashCode("a"));
    }
}
