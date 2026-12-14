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

package org.apache.cassandra;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.util.function.Consumer;

import javax.xml.parsers.DocumentBuilderFactory;

import org.apache.commons.lang3.StringUtils;
import org.apache.tools.ant.taskdefs.optional.junit.JUnitTest;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.LoggerFactory;
import org.w3c.dom.Document;
import org.w3c.dom.Element;

import ch.qos.logback.classic.spi.ILoggingEvent;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.utils.concurrent.Ref;

import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_FAIL_ON_FORBIDDEN_LOG_ENTRIES;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class CassandraXMLJUnitResultFormatterTest
{
    private static final DocumentBuilderFactory DOCUMENT_BUILDER_FACTORY = DocumentBuilderFactory.newInstance();

    private CassandraXMLJUnitResultFormatter formatter;
    private ByteArrayOutputStream out;
    private final JUnitTest suite = new JUnitTest("org.apache.cassandra.SomeTest");
    private Consumer<ILoggingEvent> runnerListener;

    @Before
    public void setUp()
    {
        // the formatters under test replace and clear the listener of the formatter running this test
        runnerListener = ForbiddenLogEntriesFilter.getInstanceIfUsed().setListener(null);
        formatter = new CassandraXMLJUnitResultFormatter();
        out = new ByteArrayOutputStream();
        formatter.setOutput(out);
    }

    @After
    public void tearDown()
    {
        ForbiddenLogEntriesFilter.getInstanceIfUsed().setListener(runnerListener);
    }

    @Test
    public void testLongOutputKeepsHeadAndTail() throws Exception
    {
        String head = StringUtils.repeat('h', 1 << 20);
        String tail = StringUtils.repeat('t', 4 << 20);
        formatter.startTestSuite(suite);
        formatter.setSystemOutput(head + StringUtils.repeat('o', 1000) + tail);
        formatter.setSystemError(head + StringUtils.repeat('e', 10) + tail);
        suite.setCounts(1, 0, 1, 0);
        formatter.endTestSuite(suite);

        Document doc = parseOutput();
        String systemOut = doc.getElementsByTagName("system-out").item(0).getTextContent();
        assertTrue(systemOut.startsWith(head + '\n'));
        assertTrue(systemOut.contains("--- 1000 characters of output omitted"));
        assertTrue(systemOut.endsWith('\n' + tail));
        String systemErr = doc.getElementsByTagName("system-err").item(0).getTextContent();
        assertTrue(systemErr.startsWith(head + '\n'));
        assertTrue(systemErr.contains("--- 10 characters of output omitted"));
        assertTrue(systemErr.endsWith('\n' + tail));
    }

    @Test
    public void testPassingSuiteHasNoSystemOut() throws Exception
    {
        formatter.startTestSuite(suite);
        formatter.setSystemOutput("some output");
        formatter.setSystemError("some error output");
        suite.setCounts(1, 0, 0, 0);
        formatter.endTestSuite(suite);

        Document doc = parseOutput();
        assertEquals(0, doc.getElementsByTagName("system-out").getLength());
        assertEquals("some error output", doc.getElementsByTagName("system-err").item(0).getTextContent());
    }

    @Test
    public void testFailingSuiteKeepsSystemOut() throws Exception
    {
        formatter.startTestSuite(suite);
        formatter.setSystemOutput("some output");
        suite.setCounts(1, 1, 0, 0);
        formatter.endTestSuite(suite);

        assertEquals("some output", parseOutput().getElementsByTagName("system-out").item(0).getTextContent());
    }

    @Test
    public void testSuiteFailingOnForbiddenLogEntryKeepsSystemOut() throws Exception
    {
        try (WithProperties properties = new WithProperties().set(TEST_FAIL_ON_FORBIDDEN_LOG_ENTRIES, true))
        {
            formatter.startTestSuite(suite);
            LoggerFactory.getLogger(Ref.class).error("forbidden entry");
            formatter.setSystemOutput("some output");
            suite.setCounts(1, 0, 0, 0);
            formatter.endTestSuite(suite);
        }

        Document doc = parseOutput();
        assertEquals("Forbidden entries detected", ((Element) doc.getElementsByTagName("failure").item(0)).getAttribute("message"));
        assertEquals("some output", doc.getElementsByTagName("system-out").item(0).getTextContent());
    }

    private Document parseOutput() throws Exception
    {
        return DOCUMENT_BUILDER_FACTORY.newDocumentBuilder().parse(new ByteArrayInputStream(out.toByteArray()));
    }
}
