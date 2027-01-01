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

package org.apache.cassandra.cql3.functions.masking;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import com.datastax.driver.core.ColumnDefinitions;
import com.datastax.driver.core.DataType;
import com.datastax.driver.core.ResultSet;

import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.CQL3Type;
import org.apache.cassandra.cql3.functions.Arguments;
import org.apache.cassandra.cql3.functions.NativeFunction;
import org.apache.cassandra.cql3.functions.ScalarFunction;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;

import static java.lang.String.format;

/**
 * Tests for {@link HashMaskingFunction}.
 */
public class HashMaskingFunctionTest extends MaskingFunctionTester
{
    @BeforeClass
    public static void beforeClass()
    {
        requireNetwork();
    }

    @Override
    protected void testMaskingOnColumn(String name, CQL3Type type, Object value) throws Throwable
    {
        ByteBuffer serializedValue = serializedValue(type, value);

        // See CNDB-13393; needed when TrieMemtable is the default in MemtableParams
        if (value instanceof BigDecimal && "ck".equals(name))
        {
            ByteSource byteSource = DecimalType.instance.asComparableBytes(serializedValue, ByteComparable.Version.OSS50);
            serializedValue = DecimalType.instance.fromComparableBytes(ByteSource.peekable(byteSource), ByteComparable.Version.OSS50);
        }

        // with default algorithm
        assertRows(execute(format("SELECT mask_hash(%s) FROM %%s", name)),
                   row(HashMaskingFunction.hash(HashMaskingFunction.messageDigest(HashMaskingFunction.DEFAULT_ALGORITHM),
                                                serializedValue)));

        // with null algorithm
        assertRows(execute(format("SELECT mask_hash(%s, null) FROM %%s", name)),
                   row(HashMaskingFunction.hash(HashMaskingFunction.messageDigest(HashMaskingFunction.DEFAULT_ALGORITHM),
                                                serializedValue)));

        // with manually specified algorithm
        assertRows(execute(format("SELECT mask_hash(%s, 'SHA-512') FROM %%s", name)),
                   row(HashMaskingFunction.hash(HashMaskingFunction.messageDigest("SHA-512"), serializedValue)));

        // with not found ASCII algorithm
        assertInvalidThrowMessage("Hash algorithm not found",
                                  InvalidRequestException.class,
                                  format("SELECT mask_hash(%s, 'unknown-algorithm') FROM %%s", name));

        // with not found UTF-8 algorithm
        assertInvalidThrowMessage("Hash algorithm not found",
                                  InvalidRequestException.class,
                                  format("SELECT mask_hash(%s, 'áéíóú') FROM %%s", name));

        // test result set metadata, it should always be of type blob
        ResultSet rs = executeNet(format("SELECT mask_hash(%s) FROM %%s", name));
        ColumnDefinitions definitions = rs.getColumnDefinitions();
        Assert.assertEquals(1, definitions.size());
        Assert.assertEquals(DataType.blob(), definitions.getType(0));
        Assert.assertEquals(format("%s.mask_hash(%s)", SchemaConstants.SYSTEM_KEYSPACE_NAME, name),
                            definitions.getName(0));
    }

    @Test
    public void testConcurrentRequests() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c))");
        Object[][] hashes = new Object[100][];
        for (int i = 0; i < hashes.length; i++)
        {
            execute("INSERT INTO %s (k, c, v) VALUES (0, ?, ?)", i, "value" + i);
            byte[] hash = MessageDigest.getInstance("SHA-256").digest(("value" + i).getBytes(StandardCharsets.UTF_8));
            hashes[i] = row(ByteBuffer.wrap(hash));
        }

        ExecutorService executor = Executors.newFixedThreadPool(8);
        try
        {
            List<Future<?>> requests = new ArrayList<>();
            for (int i = 0; i < 500; i++)
                requests.add(executor.submit(() -> assertRows(execute("SELECT mask_hash(v) FROM %s"), hashes)));
            for (Future<?> request : requests)
                request.get(1, TimeUnit.MINUTES);
        }
        finally
        {
            executor.shutdownNow();
        }
    }

    @Test
    public void testArgumentsSetByAnotherThread() throws Throwable
    {
        NativeFunction function = HashMaskingFunction.factory()
                                                     .getOrCreateFunction(Arrays.asList(UTF8Type.instance, UTF8Type.instance), null, null, null);
        ExecutorService executor = Executors.newFixedThreadPool(8);
        try
        {
            List<Future<?>> requests = new ArrayList<>();
            for (int i = 0; i < 8; i++)
            {
                ByteBuffer value = UTF8Type.instance.decompose("value" + i);
                Arguments arguments = function.newArguments(ProtocolVersion.CURRENT);
                arguments.set(0, value);
                arguments.set(1, UTF8Type.instance.decompose("SHA-512"));
                ByteBuffer hash = ByteBuffer.wrap(MessageDigest.getInstance("SHA-512").digest(ByteBufferUtil.getArray(value)));
                requests.add(executor.submit(() -> {
                    for (int j = 0; j < 10000; j++)
                        Assert.assertEquals(hash, ((ScalarFunction) function).execute(arguments));
                }));
            }
            for (Future<?> request : requests)
                request.get(1, TimeUnit.MINUTES);
        }
        finally
        {
            executor.shutdownNow();
        }
    }

    private ByteBuffer serializedValue(CQL3Type type, Object value)
    {
        if (isNullOrEmptyMultiCell(type, value))
            return null;

        return makeByteBuffer(value, type.getType());
    }
}
