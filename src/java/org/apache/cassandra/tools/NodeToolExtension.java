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
package org.apache.cassandra.tools;

import java.util.Collections;
import java.util.List;

/**
 * Client-side hook that lets a distribution bundling Cassandra (for instance HCD) add its own commands to
 * {@code nodetool} without modifying it.
 * <p>
 * Implementations are listed, comma-separated, in the
 * {@link org.apache.cassandra.config.CassandraRelevantProperties#CUSTOM_NODETOOL_EXTENSION_CLASSES} system property
 * of the <em>nodetool</em> JVM: through {@code JVM_OPTS}, or with a {@code -D} argument on the nodetool command line
 * ({@code bin/nodetool} forwards every argument starting with {@code -D} to the JVM, which also means that no command
 * can take an argument starting with {@code -D}). Each time nodetool runs they are instantiated, in the order they are
 * listed, through their public no-arg constructor, and their commands are added to the built-in ones: they are listed
 * by {@code nodetool help}, and they are parsed, run and reported exactly like the built-in commands.
 * <p>
 * A contributed command is a class annotated with picocli's {@link picocli.CommandLine.Command @Command}. Commands
 * that talk to the node extend {@link org.apache.cassandra.tools.nodetool.AbstractCommand}, which is handed a
 * connected {@link NodeProbe} using the JMX connection options of nodetool; MBeans that nodetool does not know about
 * are reached through {@link NodeProbe#getMbeanServerConn()}. Those MBeans are typically registered on the node by the
 * server-side counterpart of the extension, a {@link org.apache.cassandra.service.NodeToolServerExtension}. Commands
 * that do not need the node implement {@link Runnable} instead. A command group,
 * invoked as {@code nodetool <group> <command>}, is a command whose annotation lists its commands as
 * {@code subcommands}, like the built-in {@code repair_admin}. A bare {@code nodetool <group>} runs the group class if
 * it is {@link Runnable} (as {@code repair_admin} runs {@code list}), and is a bad use otherwise, like a built-in group.
 * <p>
 * Names must not clash: the name or an alias of a command contributed by an extension must not be the name or an
 * alias of a built-in command, nor of one contributed by another extension, and an extension cannot add commands to
 * a built-in group. A name is not empty, has no whitespace and does not start with {@code -}.
 * <p>
 * A broken extension never takes the built-in commands down: an extension that cannot be instantiated, that is
 * listed twice, or whose commands cannot be added (clashing or invalid names, a class not annotated with
 * {@link picocli.CommandLine.Command @Command}, a failure while listing its commands, command definitions picocli
 * rejects or a field whose type is missing from the classpath) is skipped with a warning on the error output, and
 * nodetool runs with the built-in commands and the other extensions. The exit code of nodetool is not affected by a
 * skipped extension, only the availability of its commands is.
 * <p>
 * This is an internal SPI: it exposes the picocli annotations and {@link org.apache.cassandra.tools.nodetool.AbstractCommand},
 * and follows them if nodetool ever moves to another command-line framework.
 */
public interface NodeToolExtension
{
    /**
     * @return the top-level commands and command groups this extension adds to nodetool, in the order
     * {@code nodetool help} should list them. Each class must be annotated with
     * {@link picocli.CommandLine.Command @Command}.
     */
    default List<Class<?>> commands()
    {
        return Collections.emptyList();
    }
}
