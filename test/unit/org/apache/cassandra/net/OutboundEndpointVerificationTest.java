/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.net;

import java.io.OutputStream;
import java.math.BigInteger;
import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateException;
import java.util.Date;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import javax.security.auth.x500.X500Principal;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import io.netty.channel.EventLoop;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.EncryptionOptions.ServerEncryptionOptions;
import org.apache.cassandra.config.EncryptionOptions.ServerEncryptionOptions.InternodeEncryption;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.OutboundConnectionInitiator.Result;
import org.apache.cassandra.net.OutboundConnectionInitiator.Result.MessagingSuccess;
import org.apache.cassandra.net.OutboundConnectionInitiator.SslFallbackConnectionType;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.bouncycastle.asn1.x509.Extension;
import org.bouncycastle.asn1.x509.GeneralName;
import org.bouncycastle.asn1.x509.GeneralNames;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;

import static org.apache.cassandra.net.ConnectionType.SMALL_MESSAGES;
import static org.apache.cassandra.net.OutboundConnectionInitiator.initiateMessaging;
import static org.apache.cassandra.utils.Throwables.getCauseOfType;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class OutboundEndpointVerificationTest
{
    private static final String PASSWORD = "cassandra";
    private static SocketFactory factory;

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    @BeforeClass
    public static void startup()
    {
        DatabaseDescriptor.daemonInitialization();
        factory = new SocketFactory();
    }

    @AfterClass
    public static void cleanup()
    {
        factory.shutdownNow();
    }

    @Test
    public void testOtherAddressInCertificateIsAcceptedWithoutVerification() throws Exception
    {
        assertTrue(connect("127.0.0.2", false).isSuccess());
    }

    @Test
    public void testOtherAddressInCertificateIsRejectedWithVerification() throws Exception
    {
        try
        {
            connect("127.0.0.2", true);
            fail("The certificate is for another address");
        }
        catch (ExecutionException e)
        {
            assertTrue(getCauseOfType(e, CertificateException.class).isPresent());
        }
    }

    @Test
    public void testAddressInCertificateIsAcceptedWithVerification() throws Exception
    {
        assertTrue(connect("127.0.0.1", true).isSuccess());
    }

    /**
     * Connects to 127.0.0.1, whose trusted certificate names the given address.
     */
    private Result<MessagingSuccess> connect(String certificateAddress, boolean verifyEndpoint) throws Exception
    {
        ServerEncryptionOptions encryption = encryptionOptions(certificateAddress).withRequireEndpointVerification(verifyEndpoint);
        InetAddressAndPort endpoint = InetAddressAndPort.getByAddressOverrideDefaults(InetAddress.getByName("127.0.0.1"), 7012);
        InboundSockets inbound = new InboundSockets(new InboundConnectionSettings().withEncryption(encryption)
                                                                                   .withBindAddress(endpoint));
        try
        {
            inbound.open().sync();
            EventLoop eventLoop = factory.defaultGroup().next();
            return initiateMessaging(eventLoop,
                                     SMALL_MESSAGES,
                                     SslFallbackConnectionType.SERVER_CONFIG,
                                     new OutboundConnectionSettings(endpoint).withEncryption(encryption)
                                                                             .withDefaults(ConnectionCategory.MESSAGING),
                                     AsyncPromise.withExecutor(eventLoop)).get(30, TimeUnit.SECONDS);
        }
        finally
        {
            inbound.close().await(10, TimeUnit.SECONDS);
        }
    }

    private ServerEncryptionOptions encryptionOptions(String certificateAddress) throws Exception
    {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        KeyPair keys = generator.generateKeyPair();
        X500Principal name = new X500Principal("CN=node");
        long now = System.currentTimeMillis();
        JcaX509v3CertificateBuilder builder = new JcaX509v3CertificateBuilder(name,
                                                                              BigInteger.ONE,
                                                                              new Date(now - TimeUnit.DAYS.toMillis(1)),
                                                                              new Date(now + TimeUnit.DAYS.toMillis(1)),
                                                                              name,
                                                                              keys.getPublic());
        builder.addExtension(Extension.subjectAlternativeName, false, new GeneralNames(new GeneralName(GeneralName.iPAddress, certificateAddress)));
        Certificate certificate = new JcaX509CertificateConverter().getCertificate(builder.build(new JcaContentSignerBuilder("SHA256withRSA").build(keys.getPrivate())));

        KeyStore store = KeyStore.getInstance("JKS");
        store.load(null, null);
        store.setKeyEntry("node", keys.getPrivate(), PASSWORD.toCharArray(), new Certificate[]{ certificate });
        store.setCertificateEntry("trusted", certificate);
        Path path = folder.newFile().toPath();
        try (OutputStream out = Files.newOutputStream(path))
        {
            store.store(out, PASSWORD.toCharArray());
        }

        return new ServerEncryptionOptions().withInternodeEncryption(InternodeEncryption.all)
                                            .withOptional(false)
                                            .withKeyStore(path.toString())
                                            .withKeyStorePassword(PASSWORD)
                                            .withTrustStore(path.toString())
                                            .withTrustStorePassword(PASSWORD);
    }
}
