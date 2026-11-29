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

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.GuardrailsOptions;
import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.schema.AlterSchemaStatement;
import org.apache.cassandra.cql3.statements.schema.AlterTableStatement;
import org.apache.cassandra.cql3.statements.schema.AlterViewStatement;
import org.apache.cassandra.cql3.statements.schema.CreateViewStatement;
import org.apache.cassandra.cql3.statements.schema.TableAttributes;
import org.apache.cassandra.schema.TableParams;
import org.apache.cassandra.schema.ViewMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static java.lang.String.format;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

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
        String message = GuardrailsOptions.invalidValueMessage(WARNED_PROPERTY_NAME, rejected, "table");
        assertInvalidProperty(Guardrails::setTablePropertiesWarned, properties, message, WARNED_PROPERTY_NAME, rejected);

        message = GuardrailsOptions.invalidValueMessage(IGNORED_PROPERTY_NAME, rejected, "table");
        assertInvalidProperty(Guardrails::setTablePropertiesIgnored, properties, message, IGNORED_PROPERTY_NAME, rejected);

        message = GuardrailsOptions.invalidValueMessage(DISALLOWED_PROPERTY_NAME, rejected, "table");
        assertInvalidProperty(Guardrails::setTablePropertiesDisallowed, properties, message, DISALLOWED_PROPERTY_NAME, rejected);
    }

    private void assertInvalidPropertyCSV(String properties, String rejected)
    {
        // Parse the rejected string to extract individual properties
        // Expected format is "[prop1, prop2]" so we need to extract the properties inside brackets
        String cleanRejected = rejected.substring(1, rejected.length() - 1); // Remove brackets
        Set<String> rejectedSet = Arrays.stream(cleanRejected.split(","))
                                        .map(String::trim)
                                        .collect(Collectors.toSet());

        String message = GuardrailsOptions.invalidValueMessage(WARNED_PROPERTY_NAME, rejectedSet, "table");
        assertInvalidProperty(Guardrails::setTablePropertiesWarnedCSV, properties, message, WARNED_PROPERTY_NAME, rejected);

        message = GuardrailsOptions.invalidValueMessage(IGNORED_PROPERTY_NAME, rejectedSet, "table");
        assertInvalidProperty(Guardrails::setTablePropertiesIgnoredCSV, properties, message, IGNORED_PROPERTY_NAME, rejected);

        message = GuardrailsOptions.invalidValueMessage(DISALLOWED_PROPERTY_NAME, rejectedSet, "table");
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

    /** The metadata log holds the options the guardrail leaves, so an ignored memtable option in map form isn't in it. */
    @Test
    public void testIgnoredMemtableMap() throws Throwable
    {
        guardrails().setTablePropertiesDisallowed(Collections.emptySet());
        guardrails().setTablePropertiesIgnored("memtable");
        String memtableMap = "memtable = {'class': 'SkipListMemtable'}";
        createTableWithProperties();

        AlterTableStatement alter = prepareForUser(format("ALTER TABLE %s.%s WITH %s AND gc_grace_seconds = 1000", keyspace(), currentTable(), memtableMap));
        alter.validate(userClientState);
        assertEquals(format("ALTER TABLE %s.%s WITH gc_grace_seconds = '1000'", keyspace(), currentTable()), alter.cql());

        createViewWithProperties("");
        AlterViewStatement alterView = prepareForUser(format(ALTER_VIEW, keyspace(), currentView(), memtableMap + " AND gc_grace_seconds = 1000"));
        alterView.validate(userClientState);
        alterView.apply(ClusterMetadata.current());
        assertEquals(format("ALTER MATERIALIZED VIEW %s.%s WITH gc_grace_seconds = '1000'", keyspace(), currentView()), alterView.cql());

        CreateViewStatement createView = prepareForUser(format(CREATE_VIEW, keyspace(), createViewName(), keyspace(), currentTable(), "WITH " + memtableMap));
        createView.validate(userClientState);
        createView.apply(ClusterMetadata.current());
        assertFalse(createView.cql(), createView.cql().contains("memtable = {"));
    }

    /** An ignored compression option is removed before the storage compatibility mode refuses a dictionary compressor. */
    @Test
    public void testIgnoredDictionaryCompression() throws Throwable
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_2);
        try
        {
            guardrails().setTablePropertiesDisallowed(Collections.emptySet());
            guardrails().setTablePropertiesIgnored("compression");
            String dictionary = "compression = {'class': 'ZstdDictionaryCompressor', 'training_min_frequency': '1d'}";

            AtomicReference<String> table = new AtomicReference<>();
            assertWarns(() -> table.set(createTableWithProperties("WITH " + dictionary)), "[compression]");
            assertFalse(getCurrentColumnFamilyStore().metadata().params.compression.isDictionaryCompressionEnabled());
            assertWarns(() -> execute(userClientState, format("ALTER TABLE %s.%s WITH %s", keyspace(), table.get(), dictionary)), "[compression]");

            assertWarns(() -> createViewWithProperties("WITH " + dictionary), "[compression]");
            assertWarns(() -> alterViewWithProperties(dictionary), "[compression]");
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    @Test
    public void testIgnoredOptionsNotReplayed() throws Throwable
    {
        String options = "comment = 'my table' AND gc_grace_seconds = 1000";
        String source = createTableWithProperties("");

        String alter = submitted(format("ALTER TABLE %s.%s WITH %s", keyspace(), source, options), true);
        assertEquals(format("ALTER TABLE %s.%s WITH gc_grace_seconds = '1000'", keyspace(), source), alter);
        assertReplayed(alter, source, "", 1000);

        String copy = createTableName();
        // CREATE TABLE ... LIKE is refused in the compatibility modes before 6.0
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        String like;
        try
        {
            like = submitted(format("CREATE TABLE %s.%s LIKE %s.%s WITH INDEXES AND %s", keyspace(), copy, keyspace(), source, options), true);
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
        assertEquals(format("CREATE TABLE %s.%s LIKE %s.%s WITH INDEXES AND gc_grace_seconds = '1000'", keyspace(), copy, keyspace(), source), like);
        assertReplayed(like, copy, "", 1000);

        String view = createViewName();
        String createView = submitted(format(CREATE_VIEW, keyspace(), view, keyspace(), source, "WITH " + options), true);
        assertReplayed(createView, view, "", 1000);

        schemaChange(format(CREATE_VIEW, keyspace(), view, keyspace(), source, ""));
        String alterView = submitted(format(ALTER_VIEW, keyspace(), view, options), true);
        assertEquals(format("ALTER MATERIALIZED VIEW %s.%s WITH gc_grace_seconds = '1000'", keyspace(), view), alterView);
        assertReplayed(alterView, view, "", 1000);
    }

    @Test
    public void testViewWithQuotedLiteral() throws Throwable
    {
        String table = createTableName();
        schemaChange(format("CREATE TABLE %s.%s (pk text, ck int, v int, PRIMARY KEY (pk, ck))", keyspace(), table));
        String view = createViewName();
        AlterSchemaStatement statement = prepareForUser(format("CREATE MATERIALIZED VIEW %s.%s AS SELECT * FROM %s.%s WHERE pk = 'O''Brien' AND ck IS NOT NULL PRIMARY KEY (ck, pk)",
                                                               keyspace(), view, keyspace(), table));
        statement.validate(userClientState);
        ViewMetadata submitted = statement.apply(ClusterMetadata.current()).getNullable(keyspace()).views.getNullable(view);

        AlterSchemaStatement replay = (AlterSchemaStatement) QueryProcessor.getStatement(statement.cql(), ClientState.forInternalCalls());
        ViewMetadata replayed = replay.apply(ClusterMetadata.current()).getNullable(keyspace()).views.getNullable(view);
        assertEquals(statement.cql(), submitted.whereClause, replayed.whereClause);
    }

    @Test
    public void testReplayIgnoresNoOptions() throws Throwable
    {
        String options = "comment = 'my table' AND gc_grace_seconds = 1000";
        String table = createTableWithProperties("");
        String view = createViewName();

        // submitted where no option is ignored, replayed where comment is
        guardrails().setTablePropertiesIgnored(Collections.emptySet());
        String createView = submitted(format(CREATE_VIEW, keyspace(), view, keyspace(), table, "WITH " + options), false);
        guardrails().setTablePropertiesIgnored("comment");
        assertReplayed(createView, view, "my table", 1000);

        schemaChange(format(CREATE_VIEW, keyspace(), view, keyspace(), table, ""));
        guardrails().setTablePropertiesIgnored(Collections.emptySet());
        String alterView = submitted(format(ALTER_VIEW, keyspace(), view, options), false);
        guardrails().setTablePropertiesIgnored("comment");
        assertReplayed(alterView, view, "my table", 1000);
    }

    @Test
    public void testOnlyIgnoredOptions() throws Throwable
    {
        String table = createTableWithProperties("");
        Epoch epoch = ClusterMetadata.current().epoch;
        assertWarns(() -> execute(userClientState, format("ALTER TABLE %s.%s WITH comment = 'my table'", keyspace(), table)), "[comment]");
        assertEquals(epoch, ClusterMetadata.current().epoch);
    }

    /**
     * Validates and applies the statement as the node it is submitted to does, and returns the text the metadata log
     * gets.
     */
    private String submitted(String query, boolean warns) throws Throwable
    {
        AlterSchemaStatement statement = prepareForUser(query);
        if (warns)
            assertWarns(() -> statement.validate(userClientState), "[comment]");
        else
            assertValid(() -> statement.validate(userClientState));
        statement.apply(ClusterMetadata.current());
        return statement.cql();
    }

    private void assertReplayed(String logged, String table, String comment, int gcGraceSeconds)
    {
        AlterSchemaStatement statement = (AlterSchemaStatement) QueryProcessor.getStatement(logged, ClientState.forInternalCalls());
        TableParams params = statement.apply(ClusterMetadata.current()).getNullable(keyspace()).getTableOrViewNullable(table).params;
        assertEquals(logged, comment, params.comment);
        assertEquals(logged, gcGraceSeconds, params.gcGraceSeconds);
    }

    @SuppressWarnings("unchecked")
    private static <T extends CQLStatement> T prepareForUser(String query)
    {
        return (T) QueryProcessor.getStatement(query, userClientState);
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
