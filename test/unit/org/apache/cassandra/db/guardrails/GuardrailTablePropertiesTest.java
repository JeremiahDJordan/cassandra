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

package org.apache.cassandra.db.guardrails;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import com.google.common.collect.ImmutableSet;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.cql3.statements.schema.TableAttributes;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;

import static java.lang.String.format;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Tests the guardrail for table properties, {@link Guardrails#tableProperties}.
 */
public class GuardrailTablePropertiesTest extends GuardrailTester
{
    private static final String CREATE_TABLE = "CREATE TABLE %s.%s(pk int, ck int, v int, PRIMARY KEY(pk, ck)) %s";
    private static final String CREATE_VIEW = "CREATE MATERIALIZED VIEW %s.%s as SELECT * FROM %s.%s " +
                                              "WHERE pk IS NOT null and ck IS NOT null PRIMARY KEY(ck, pk) %s";
    private static final String ALTER_VIEW = "ALTER MATERIALIZED VIEW %s.%s WITH %s";

    private static final String WARNED_PROPERTY_NAME = "table_properties_warned";
    private static final String IGNORED_PROPERTY_NAME = "table_properties_ignored";
    private static final String DISALLOWED_PROPERTY_NAME = "table_properties_disallowed";

    public GuardrailTablePropertiesTest()
    {
        super(Guardrails.tableProperties);
    }

    @Before
    public void before()
    {
        // only allow "gc_grace_seconds", "comments" and "default_time_to_live"
        Set<String> allowed = new HashSet<>(Arrays.asList("gc_grace_seconds", "comment", "default_time_to_live"));
        guardrails().setTablePropertiesDisallowed(TableAttributes.validKeywords()
                                                                 .stream()
                                                                 .filter(p -> !allowed.contains(p))
                                                                 .map(String::toUpperCase)
                                                                 .collect(Collectors.toSet()));
        // but actually ignore "comment" and warn about "default_time_to_live"
        guardrails().setTablePropertiesIgnored("comment");
        guardrails().setTablePropertiesWarned("default_time_to_live");
    }

    @Test
    public void testConfigValidation()
    {
        String message = "Invalid value for %s: null is not allowed";
        assertInvalidProperty(Guardrails::setTablePropertiesWarned, (Set<String>) null, message, WARNED_PROPERTY_NAME);
        assertInvalidProperty(Guardrails::setTablePropertiesIgnored, (Set<String>) null, message, IGNORED_PROPERTY_NAME);
        assertInvalidProperty(Guardrails::setTablePropertiesDisallowed, (Set<String>) null, message, DISALLOWED_PROPERTY_NAME);

        assertValidProperty(Collections.emptySet());
        assertValidProperty(TableAttributes.allKeywords());

        assertValidPropertyCSV("");
        assertValidPropertyCSV(String.join(",", TableAttributes.allKeywords()));

        assertInvalidProperty(Collections.singleton("invalid"), Collections.singleton("invalid"));
        assertInvalidProperty(ImmutableSet.of("comment", "invalid1", "invalid2"), ImmutableSet.of("invalid1", "invalid2"));
        assertInvalidProperty(ImmutableSet.of("invalid1", "invalid2", "comment"), ImmutableSet.of("invalid1", "invalid2"));
        assertInvalidProperty(ImmutableSet.of("invalid1", "comment", "invalid2"), ImmutableSet.of("invalid1", "invalid2"));

        assertInvalidPropertyCSV("invalid", "[invalid]");
        assertInvalidPropertyCSV("comment,invalid1,invalid2", "[invalid1, invalid2]");
        assertInvalidPropertyCSV("invalid1,invalid2,comment", "[invalid1, invalid2]");
        assertInvalidPropertyCSV("invalid1,comment,invalid2", "[invalid1, invalid2]");
    }

    private void assertValidProperty(Set<String> properties)
    {
        assertValidProperty(Guardrails::setTablePropertiesWarned, Guardrails::getTablePropertiesWarned, properties);
        assertValidProperty(Guardrails::setTablePropertiesIgnored, Guardrails::getTablePropertiesIgnored, properties);
        assertValidProperty(Guardrails::setTablePropertiesDisallowed, Guardrails::getTablePropertiesDisallowed, properties);
    }

    private void assertValidPropertyCSV(String csv)
    {
        csv = sortCSV(csv);
        assertValidProperty(Guardrails::setTablePropertiesWarnedCSV, g -> sortCSV(g.getTablePropertiesWarnedCSV()), csv);
        assertValidProperty(Guardrails::setTablePropertiesIgnoredCSV, g -> sortCSV(g.getTablePropertiesIgnoredCSV()), csv);
        assertValidProperty(Guardrails::setTablePropertiesDisallowedCSV, g -> sortCSV(g.getTablePropertiesDisallowedCSV()), csv);
    }

    private void assertInvalidProperty(Set<String> properties, Set<String> rejected)
    {
        String message = "Invalid value for %s: '%s' do not parse as valid table properties";
        assertInvalidProperty(Guardrails::setTablePropertiesWarned, properties, message, WARNED_PROPERTY_NAME, rejected);
        assertInvalidProperty(Guardrails::setTablePropertiesIgnored, properties, message, IGNORED_PROPERTY_NAME, rejected);
        assertInvalidProperty(Guardrails::setTablePropertiesDisallowed, properties, message, DISALLOWED_PROPERTY_NAME, rejected);
    }

    private void assertInvalidPropertyCSV(String properties, String rejected)
    {
        String message = "Invalid value for %s: '%s' do not parse as valid table properties";
        assertInvalidProperty(Guardrails::setTablePropertiesWarnedCSV, properties, message, WARNED_PROPERTY_NAME, rejected);
        assertInvalidProperty(Guardrails::setTablePropertiesIgnoredCSV, properties, message, IGNORED_PROPERTY_NAME, rejected);
        assertInvalidProperty(Guardrails::setTablePropertiesDisallowedCSV, properties, message, DISALLOWED_PROPERTY_NAME, rejected);
    }

    @Test
    public void testTableProperties() throws Throwable
    {
        // most table properties are not allowed
        assertValid(this::createTableWithProperties);
        assertFails(() -> createTableWithProperties("with id = " + UUID.randomUUID()), "[id]");
        assertFails(() -> createTableWithProperties("with compression = { 'enabled': 'false' }"), "[compression]");
        assertFails(() -> createTableWithProperties("with compression = { 'enabled': 'false' } AND id = " + UUID.randomUUID()), "[compression, id]");
        assertFails(() -> createTableWithProperties("with compaction = { 'class': 'SizeTieredCompactionStrategy' }"), "[compaction]");
        assertFails(() -> createTableWithProperties("with gc_grace_seconds = 1000 and compression = { 'enabled': 'false' }"), "[compression]");

        // though gc_grace_seconds alone is
        assertValid(() -> createTableWithProperties("with gc_grace_seconds = 1000"));

        // and comment is "ignored". So it should warn, and getting the comment on the created table should be empty,
        // not the one we set.
        AtomicReference<String> tableName = new AtomicReference<>();
        assertWarns(() -> tableName.set(createTableWithProperties("with comment = 'my table'")), "[comment]");
        assertEquals("", executeNet("SELECT comment FROM system_schema.tables WHERE keyspace_name=? AND table_name=?",
                                    keyspace(),
                                    tableName.get()).one().getString("comment"));

        // default_time_to_live is "warned". So it should warn, and getting the default ttl on the created table should
        // not be empty, since we don't ignore it.
        assertWarns(() -> tableName.set(createTableWithProperties("with default_time_to_live = 1000")), "[default_time_to_live]");
        assertEquals(1000, executeNet("SELECT default_time_to_live FROM system_schema.tables WHERE keyspace_name=? AND table_name=?",
                                      keyspace(),
                                      tableName.get()).one().getInt("default_time_to_live"));

        // alter column is allowed
        assertValid(this::createTableWithProperties);
        assertValid("ALTER TABLE %s ADD v1 int");
        assertValid("ALTER TABLE %s DROP v1");
        assertValid("ALTER TABLE %s RENAME pk to pk1");
    }

    @Test
    public void testAllowMultiColumnBm25Guardrails() throws Throwable
    {
        // Disallow allow_multi_column_bm25 while keeping extensions allowed.
        guardrails().setTablePropertiesDisallowed("allow_multi_column_bm25");
        guardrails().setTablePropertiesIgnored();
        guardrails().setTablePropertiesWarned();

        assertFails(() -> createTableWithProperties("WITH allow_multi_column_bm25 = true"), "[allow_multi_column_bm25]");
        assertFails(() -> createTableWithProperties("WITH extensions = {'allow_multi_column_bm25': 0x01}"), "[allow_multi_column_bm25]");

        String table = createTableWithProperties("");
        assertFails(() -> execute(userClientState, format("ALTER TABLE %s.%s WITH allow_multi_column_bm25 = true", keyspace(), table)),
                    "[allow_multi_column_bm25]");
        assertFails(() -> execute(userClientState, format("ALTER TABLE %s.%s WITH extensions = {'allow_multi_column_bm25': 0x01}", keyspace(), table)),
                    "[allow_multi_column_bm25]");

        // Ignore allow_multi_column_bm25 while keeping extensions allowed.
        guardrails().setTablePropertiesDisallowed();
        guardrails().setTablePropertiesIgnored("allow_multi_column_bm25");

        AtomicReference<String> ignoredTopLevel = new AtomicReference<>();
        assertWarns(() -> ignoredTopLevel.set(createTableWithProperties("WITH allow_multi_column_bm25 = true")),
                    "[allow_multi_column_bm25]");
        assertFalse(Schema.instance.getTableMetadata(keyspace(), ignoredTopLevel.get()).params.allowMultiColumnBm25());

        AtomicReference<String> ignoredExt = new AtomicReference<>();
        assertWarns(() -> ignoredExt.set(createTableWithProperties("WITH extensions = {'allow_multi_column_bm25': 0x01, 'custom': 0xab}")),
                    "[allow_multi_column_bm25]");
        TableMetadata ignoredExtMeta = Schema.instance.getTableMetadata(keyspace(), ignoredExt.get());
        assertFalse(ignoredExtMeta.params.allowMultiColumnBm25());
        assertEquals(ByteBufferUtil.hexToBytes("ab"), ignoredExtMeta.params.extensions.get("custom"));

        assertWarns(() -> execute(userClientState, format("ALTER TABLE %s.%s WITH allow_multi_column_bm25 = true", keyspace(), table)),
                    "[allow_multi_column_bm25]");
        assertFalse(Schema.instance.getTableMetadata(keyspace(), table).params.allowMultiColumnBm25());

        assertWarns(() -> execute(userClientState, format("ALTER TABLE %s.%s WITH extensions = {'allow_multi_column_bm25': 0x01, 'other': 0xcd}", keyspace(), table)),
                    "[allow_multi_column_bm25]");
        TableMetadata alteredIgnoredMeta = Schema.instance.getTableMetadata(keyspace(), table);
        assertFalse(alteredIgnoredMeta.params.allowMultiColumnBm25());
        assertEquals(ByteBufferUtil.hexToBytes("cd"), alteredIgnoredMeta.params.extensions.get("other"));

        // Warn on allow_multi_column_bm25 while keeping extensions allowed.
        guardrails().setTablePropertiesIgnored();
        guardrails().setTablePropertiesWarned("allow_multi_column_bm25");

        AtomicReference<String> warnedTopLevel = new AtomicReference<>();
        assertWarns(() -> warnedTopLevel.set(createTableWithProperties("WITH allow_multi_column_bm25 = true")),
                    "[allow_multi_column_bm25]");
        assertTrue(Schema.instance.getTableMetadata(keyspace(), warnedTopLevel.get()).params.allowMultiColumnBm25());

        AtomicReference<String> warnedExt = new AtomicReference<>();
        assertWarns(() -> warnedExt.set(createTableWithProperties("WITH extensions = {'allow_multi_column_bm25': 0x01}")),
                    "[allow_multi_column_bm25]");
        assertTrue(Schema.instance.getTableMetadata(keyspace(), warnedExt.get()).params.allowMultiColumnBm25());

        assertWarns(() -> execute(userClientState, format("ALTER TABLE %s.%s WITH allow_multi_column_bm25 = true", keyspace(), table)),
                    "[allow_multi_column_bm25]");
        assertTrue(Schema.instance.getTableMetadata(keyspace(), table).params.allowMultiColumnBm25());

        assertWarns(() -> execute(userClientState, format("ALTER TABLE %s.%s WITH extensions = {'allow_multi_column_bm25': 0x00}", keyspace(), table)),
                    "[allow_multi_column_bm25]");
        assertFalse(Schema.instance.getTableMetadata(keyspace(), table).params.allowMultiColumnBm25());

        // When allow_multi_column_bm25 is ignored on an already-enabled table, altering via extensions preserves it.
        guardrails().setTablePropertiesWarned();
        guardrails().setTablePropertiesIgnored("allow_multi_column_bm25");
        assertWarns(() -> execute(userClientState, format("ALTER TABLE %s.%s WITH extensions = {'allow_multi_column_bm25': 0x00, 'kept': 0xef}", keyspace(), warnedTopLevel.get())),
                    "[allow_multi_column_bm25]");
        TableMetadata preservedMeta = Schema.instance.getTableMetadata(keyspace(), warnedTopLevel.get());
        assertTrue(preservedMeta.params.allowMultiColumnBm25());
        assertEquals(ByteBufferUtil.hexToBytes("ef"), preservedMeta.params.extensions.get("kept"));
    }

    @Test
    public void testViewProperties() throws Throwable
    {
        // view properties is not allowed
        createTableWithProperties();
        assertValid(() -> createViewWithProperties(""));
        assertFails(() -> createViewWithProperties("with compression = { 'enabled': 'false' }"), "[compression]");
        assertValid(() -> createViewWithProperties("with gc_grace_seconds = 1000"));

        // alter mv properties except "gc_grace_seconds" is not allowed
        assertValid(() -> alterViewWithProperties("gc_grace_seconds = 1000"));
        assertFails(() -> alterViewWithProperties("compaction = { 'class': 'SizeTieredCompactionStrategy' } AND crc_check_chance = 1"),
                    "[compaction, crc_check_chance]");
    }

    @Test
    public void testInvalidTableProperties()
    {
        assertConfigFails(c -> c.setTablePropertiesDisallowed("ID1", "gc_grace_seconds"), "[id1]");
        assertConfigFails(c -> c.setTablePropertiesDisallowed("ID2", "Gc_Grace_Seconds"), "[id2]");
        assertConfigFails(c -> c.setTablePropertiesIgnored("ID3", "gc_grace_seconds"), "[id3]");
        assertConfigFails(c -> c.setTablePropertiesIgnored("ID4", "Gc_Grace_Seconds"), "[id4]");
    }

    @Test
    public void testExcludedUsers() throws Throwable
    {
        testExcludedUsers(
        () -> format(CREATE_TABLE, keyspace(), createTableName(), "WITH compaction = { 'class': 'SizeTieredCompactionStrategy' }"),
        () -> format(CREATE_TABLE, keyspace(), createTableName(), "WITH gc_grace_seconds = 1000"),
        () -> "ALTER TABLE %s WITH gc_grace_seconds = 1000 and default_time_to_live = 1000",
        () -> "ALTER TABLE %s WITH compaction = { 'class': 'SizeTieredCompactionStrategy' }",
        () -> format(CREATE_VIEW, keyspace(), createViewName(), keyspace(), currentTable(), "with compression = { 'enabled': 'false' }"),
        () -> format(ALTER_VIEW, keyspace(), currentView(), "compaction = { 'class': 'SizeTieredCompactionStrategy' }"),
        () -> format(ALTER_VIEW, keyspace(), currentView(), "gc_grace_seconds = 1000"),
        () -> format(ALTER_VIEW, keyspace(), currentView(), "gc_grace_seconds = 1000 and crc_check_chance = 1"),
        () -> format(ALTER_VIEW, keyspace(), currentView(), "compaction = { 'class': 'SizeTieredCompactionStrategy' }"));
    }

    private void createTableWithProperties()
    {
        createTableWithProperties("");
    }

    private String createTableWithProperties(String withClause)
    {
        String name = createTableName();
        execute(userClientState, format(CREATE_TABLE, keyspace(), name, withClause));
        return name;
    }

    private void createViewWithProperties(String withClause)
    {
        execute(userClientState, format(CREATE_VIEW, keyspace(), createViewName(), keyspace(), currentTable(), withClause));
    }

    private void alterViewWithProperties(String withClause)
    {
        execute(userClientState, format(ALTER_VIEW, keyspace(), currentView(), withClause));
    }
}
