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

import java.io.IOException;
import java.io.InputStream;
import java.io.PrintStream;
import java.io.PrintWriter;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.NetworkInterface;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import javax.management.MBeanServerConnection;
import javax.management.ObjectName;
import javax.management.remote.JMXConnector;
import javax.management.remote.JMXConnectorFactory;
import javax.management.remote.JMXServiceURL;
import javax.rmi.ssl.SslRMIClientSocketFactory;

import com.datastax.driver.core.Cluster;
import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.QueryOptions;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.policies.RoundRobinPolicy;
import com.datastax.driver.core.policies.WhiteListPolicy;
import com.sun.security.auth.module.UnixSystem;
import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.DefaultParser;
import org.apache.commons.cli.HelpFormatter;
import org.apache.commons.cli.Options;
import org.apache.commons.cli.ParseException;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;
import org.yaml.snakeyaml.error.YAMLException;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

/**
 * {@code dsepreflight}: the read-only check of a running DSE 6.8, 6.9 or 5.1 node before the first node of its cluster
 * is upgraded in place (see the Upgrading from DSE page). Exits with {@value #OK} without blocking findings,
 * {@value #BLOCKED} with some, {@value #ERROR} when the check can't run or complete.
 */
public final class DsePreflight
{
    static final int OK = 0;
    static final int BLOCKED = 1;
    static final int ERROR = 2;

    /** What the check of a node found. */
    public static final class Report
    {
        public String clusterName;
        public String hostId;
        public String address;
        public String dataCenter;
        public String release;
        public String schemaVersion;
        public String partitioner;
        public List<String> blocking = new ArrayList<>();
        public List<String> warnings = new ArrayList<>();

        void blocking(String format, Object... args)
        {
            blocking.add(String.format(format, args));
        }

        void warning(String format, Object... args)
        {
            warnings.add(String.format(format, args));
        }

        void print(PrintStream out)
        {
            out.printf("DSE %s node %s (%s, DC %s, cluster %s)%n", release, hostId, address, dataCenter, clusterName);
            blocking.forEach(f -> out.println("BLOCKING: " + f));
            warnings.forEach(f -> out.println("WARNING: " + f));
            out.printf("%d blocking, %d warnings%n", blocking.size(), warnings.size());
        }
    }

    private DsePreflight()
    {
    }

    public static void main(String[] args)
    {
        System.exit(run(args, System.out, System.err));
    }

    static int run(String[] args, PrintStream out, PrintStream err)
    {
        Options options = new Options();
        options.addOption("h", "host", true, "CQL address of this node (localhost)");
        options.addOption("p", "port", true, "CQL port (9042)");
        options.addOption("u", "username", true, "CQL user, a superuser");
        options.addOption("pw", "password", true, "CQL password");
        options.addOption(null, "credentials", true, "cqlsh's credentials file: username and password under [PlainTextAuthProvider]");
        options.addOption(null, "ssl", false, "CQL over TLS, with the JSSE system properties");
        options.addOption(null, "jmx-port", true, "JMX port on localhost (7199)");
        options.addOption("ju", "jmx-username", true, "JMX user");
        options.addOption("jpw", "jmx-password", true, "JMX password");
        options.addOption("jpwf", "jmx-password-file", true, "JMX password file, as nodetool's --password-file");
        options.addOption(null, "jmx-ssl", false, "JMX over TLS, with the JSSE system properties");
        options.addOption(null, "cassandra-yaml", true, "DSE's cassandra.yaml");
        options.addOption(null, "dse-yaml", true, "DSE's dse.yaml");
        options.addOption(null, "help", false, "print this help");
        CommandLine cmd;
        try
        {
            cmd = new DefaultParser().parse(options, args);
        }
        catch (ParseException e)
        {
            err.println(e.getMessage());
            return ERROR;
        }
        if (cmd.hasOption("help"))
        {
            PrintWriter writer = new PrintWriter(out);
            new HelpFormatter().printHelp(writer, HelpFormatter.DEFAULT_WIDTH, "dsepreflight [options]", null, options,
                                          HelpFormatter.DEFAULT_LEFT_PAD, HelpFormatter.DEFAULT_DESC_PAD, null);
            writer.flush();
            return OK;
        }
        try
        {
            if (!cmd.hasOption("cassandra-yaml") || !cmd.hasOption("dse-yaml") || !cmd.getArgList().isEmpty())
            {
                err.println("--cassandra-yaml and --dse-yaml are required, and no other argument is taken");
                return ERROR;
            }
            return checkNode(cmd, out, err);
        }
        catch (Throwable e)
        {
            err.println("dsepreflight failed: " + e);
            return ERROR;
        }
    }

    private static int checkNode(CommandLine cmd, PrintStream out, PrintStream err) throws Exception
    {
        Map<String, String> credentials = new HashMap<>();
        if (cmd.hasOption("credentials"))
        {
            Path file = Path.of(cmd.getOptionValue("credentials"));
            String problem = credentialsFileProblem(file);
            if (problem != null)
            {
                err.println(problem);
                return ERROR;
            }
            credentials = readCredentials(file);
            if (cmd.getOptionValue("username", credentials.get("username")) == null || cmd.getOptionValue("password", credentials.get("password")) == null)
            {
                err.println("the credentials file " + file + " has no username or password under [PlainTextAuthProvider] or [plain_text_auth]");
                return ERROR;
            }
        }
        String host = cmd.getOptionValue("host", "localhost");
        InetAddress address = InetAddress.getByName(host);
        if (!address.isLoopbackAddress() && NetworkInterface.getByInetAddress(address) == null)
        {
            err.println(host + " isn't an address of this machine: run dsepreflight on the node it checks");
            return ERROR;
        }

        DsePreflightNode.Inputs inputs = new DsePreflightNode.Inputs();
        inputs.cassandraYaml = readYaml(Path.of(cmd.getOptionValue("cassandra-yaml")));
        inputs.dseYaml = readYaml(Path.of(cmd.getOptionValue("dse-yaml")));
        readJmx(cmd, inputs);
        Object hints = inputs.cassandraYaml.get("hints_directory");
        if (hints == null)
        {
            for (String argument : inputs.jvmArguments)
            {
                if (argument.startsWith("-Dcassandra.storagedir="))
                {
                    hints = argument.substring("-Dcassandra.storagedir=".length()) + "/hints";
                    break;
                }
            }
        }
        if (hints == null)
        {
            err.println("no hints_directory in " + cmd.getOptionValue("cassandra-yaml") + " and no -Dcassandra.storagedir in the node's JVM arguments");
            return ERROR;
        }
        inputs.hintsDirectory = Path.of(String.valueOf(hints));

        int port = Integer.parseInt(cmd.getOptionValue("port", "9042"));
        Cluster.Builder builder = Cluster.builder()
                                         .addContactPoints(address)
                                         .withPort(port)
                                         .withProtocolVersion(ProtocolVersion.V4)
                                         .withoutJMXReporting()
                                         .withLoadBalancingPolicy(new WhiteListPolicy(new RoundRobinPolicy(), Collections.singletonList(new InetSocketAddress(address, port))))
                                         .withQueryOptions(new QueryOptions().setConsistencyLevel(ConsistencyLevel.ONE).setMetadataEnabled(false));
        String username = cmd.getOptionValue("username", credentials.get("username"));
        if (username != null)
            builder.withCredentials(username, cmd.getOptionValue("password", credentials.get("password")));
        if (cmd.hasOption("ssl"))
            builder.withSSL();
        Report report = new Report();
        try (Cluster cluster = builder.build(); Session session = cluster.connect())
        {
            String hostId = String.valueOf(session.execute("SELECT host_id FROM system.local").one().getUUID("host_id"));
            if (!hostId.equals(inputs.hostId))
            {
                err.println("CQL reaches host id " + hostId + " and JMX host id " + inputs.hostId + ": give the CQL and JMX ports of one node");
                return ERROR;
            }
            check(session, inputs, report);
        }
        report.print(out);
        return report.blocking.isEmpty() ? OK : BLOCKED;
    }

    /**
     * Runs the checks of the node {@code session} is connected to, in the storage_compatibility_mode of its DSE
     * release; the checks that need the mode don't run without one.
     */
    static void check(Session session, DsePreflightNode.Inputs inputs, Report report) throws IOException
    {
        DsePreflightNode node = new DsePreflightNode(session, inputs, report);
        StorageCompatibilityMode mode = node.readLocal();
        if (report.release == null)
            return;
        node.checkPeers();
        if (mode == null)
            return;
        initialize(mode, report.partitioner);
        node.checkSchema();
        node.checkSettings();
        node.checkFiles();
    }

    /**
     * Sets up this JVM as the loader of the schema of a node in {@code mode} needs it, without reading this release's
     * configuration or creating directories.
     */
    private static void initialize(StorageCompatibilityMode mode, String partitioner)
    {
        if (!DatabaseDescriptor.isDaemonInitialized())
        {
            CassandraRelevantProperties.FORCE_LOAD_LOCAL_KEYSPACES.setBoolean(true);
            DatabaseDescriptor.clientInitialization(false, () -> {
                Config config = new Config();
                // as the daemon derives it; schema mutations are sized against it
                config.max_mutation_size = new DataStorageSpec.IntKibibytesBound(config.commitlog_segment_size.toKibibytes() / 2);
                return config;
            });
            DatabaseDescriptor.setPartitionerUnsafe(FBUtilities.newPartitioner(partitioner));
        }
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        // to load the schema whatever this release's configuration will say; the tables that need it are reported
        DatabaseDescriptor.setDseTableFeaturesEnabled(true);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> readYaml(Path file) throws IOException
    {
        try (InputStream in = Files.newInputStream(file))
        {
            Object yaml = new Yaml(new SafeConstructor(new LoaderOptions())).load(in);
            return yaml instanceof Map ? (Map<String, Object>) yaml : Collections.emptyMap();
        }
        catch (YAMLException e)
        {
            // the message can quote the file, secrets included
            throw new IOException(file + " isn't valid YAML");
        }
    }

    /**
     * Why cqlsh wouldn't use the credentials file {@code file}: it isn't owned by the current user, unless that is
     * root, or group or others can read it; null if it would.
     */
    @Nullable
    static String credentialsFileProblem(Path file) throws IOException
    {
        long uid = new UnixSystem().getUid();
        Set<PosixFilePermission> permissions = Files.getPosixFilePermissions(file);
        if (uid != 0 && ((Number) Files.getAttribute(file, "unix:uid")).longValue() != uid)
            return "the credentials file " + file + " isn't owned by the user running dsepreflight: chown it";
        if (permissions.contains(PosixFilePermission.GROUP_READ) || permissions.contains(PosixFilePermission.OTHERS_READ))
            return "the credentials file " + file + " is readable by group or others: chmod 600 it";
        return null;
    }

    /**
     * The {@code username} and {@code password} under {@code [PlainTextAuthProvider]}, or {@code [plain_text_auth]} as
     * cqlsh still reads it, in a cqlsh credentials file.
     */
    static Map<String, String> readCredentials(Path file) throws IOException
    {
        Map<String, String> credentials = new HashMap<>();
        String section = null;
        for (String line : Files.readAllLines(file))
        {
            line = line.trim();
            if (line.isEmpty() || line.startsWith("#") || line.startsWith(";"))
                continue;
            // as cqlsh's parser, a section header ends at its last ']'
            if (line.startsWith("[") && line.lastIndexOf(']') > 1)
            {
                section = line.substring(1, line.lastIndexOf(']'));
                continue;
            }
            int equals = line.indexOf('='), colon = line.indexOf(':');
            int separator = equals < 0 ? colon : colon < 0 ? equals : Math.min(equals, colon);
            String key = separator < 0 ? "" : line.substring(0, separator).trim().toLowerCase();
            if (("PlainTextAuthProvider".equals(section) || "plain_text_auth".equals(section)) && (key.equals("username") || key.equals("password")))
                credentials.put(key, line.substring(separator + 1).trim());
        }
        return credentials;
    }

    /** Reads the node's JVM arguments and data and commit log directories over JMX. */
    private static void readJmx(CommandLine cmd, DsePreflightNode.Inputs inputs) throws Exception
    {
        JMXServiceURL url = new JMXServiceURL(String.format("service:jmx:rmi:///jndi/rmi://localhost:%s/jmxrmi", cmd.getOptionValue("jmx-port", "7199")));
        Map<String, Object> environment = new HashMap<>();
        if (cmd.hasOption("jmx-username"))
        {
            String username = cmd.getOptionValue("jmx-username");
            String password = cmd.hasOption("jmx-password-file")
                              ? NodeTool.NodeToolCmd.readUserPasswordFromFile(username, cmd.getOptionValue("jmx-password-file"))
                              : cmd.getOptionValue("jmx-password");
            environment.put(JMXConnector.CREDENTIALS, new String[]{ username, password });
        }
        if (cmd.hasOption("jmx-ssl"))
            environment.put("com.sun.jndi.rmi.factory.socket", new SslRMIClientSocketFactory());
        try (JMXConnector connector = JMXConnectorFactory.connect(url, environment))
        {
            MBeanServerConnection connection = connector.getMBeanServerConnection();
            inputs.jvmArguments = Arrays.asList((String[]) connection.getAttribute(new ObjectName("java.lang:type=Runtime"), "InputArguments"));
            ObjectName storageService = new ObjectName("org.apache.cassandra.db:type=StorageService");
            for (String directory : (String[]) connection.getAttribute(storageService, "AllDataFileLocations"))
                inputs.dataDirectories.add(Path.of(directory));
            inputs.commitLogDirectory = Path.of((String) connection.getAttribute(storageService, "CommitLogLocation"));
            inputs.hostId = (String) connection.getAttribute(storageService, "LocalHostId");
        }
    }
}
