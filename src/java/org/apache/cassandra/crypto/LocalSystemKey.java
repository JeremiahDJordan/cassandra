/*
 * Copyright DataStax, Inc.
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
package org.apache.cassandra.crypto;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.EnumSet;
import java.util.Set;
import javax.crypto.Cipher;
import javax.crypto.KeyGenerator;
import javax.crypto.NoSuchPaddingException;
import javax.crypto.SecretKey;

import org.apache.commons.codec.binary.Base64;

import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.utils.SyncUtil;
import org.apache.cassandra.utils.Throwables;

import static java.nio.file.StandardOpenOption.APPEND;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.attribute.PosixFilePermission.OWNER_READ;
import static java.nio.file.attribute.PosixFilePermission.OWNER_WRITE;

public class LocalSystemKey
{
    static final FileAttribute<Set<PosixFilePermission>> KEY_DEFAULT_PERMISSIONS = PosixFilePermissions.asFileAttribute(EnumSet.of(OWNER_READ, OWNER_WRITE));
    private static final SecureRandom RANDOM = new SecureRandom();

    public static Path createKey(String path, String cipherName, int keyStrength) throws IOException, NoSuchAlgorithmException, NoSuchPaddingException {
        return createKey(null, path, cipherName, keyStrength);
    }

    public static Path createKey(Path directory, String keyPath, String cipherName, int keyStrength) throws IOException, NoSuchAlgorithmException, NoSuchPaddingException
    {
        Path targetDirectory = directory != null ? directory : Paths.get(TDEConfigurationProvider.getConfiguration().systemKeyDirectory);
        Path fullKeyPath = targetDirectory.resolve(keyPath);

        KeyGenerator keyGen = KeyGenerator.getInstance(getKeyType(cipherName));
        keyGen.init(keyStrength, RANDOM);
        SecretKey key = keyGen.generateKey();

        return storeKey(fullKeyPath, cipherName, keyStrength, key);
    }

    static Path storeKey(Path keyPath, String cipherName, int keyStrength, SecretKey key) throws NoSuchAlgorithmException, NoSuchPaddingException, IOException
    {
        // validate the ciphername
        Cipher.getInstance(cipherName);
        Files.createDirectories(keyPath.getParent());
        Path createdKeyPath = Files.createFile(keyPath, KEY_DEFAULT_PERMISSIONS);

        try
        {
            appendKey(createdKeyPath, cipherName, keyStrength, key);
        }
        catch (IOException e)
        {
            // so that it can be created again
            Throwables.perform(e, () -> Files.deleteIfExists(createdKeyPath));
            throw e;
        }
        return createdKeyPath;
    }

    /**
     * Adds a line with the key to a file and forces it to the disk. If that fails, the file is cut back if possible.
     */
    static void appendKey(Path keyPath, String cipherName, int keyStrength, SecretKey key) throws IOException
    {
        String line = cipherName + ':' + keyStrength + ':' + Base64.encodeBase64String(key.getEncoded()) + System.lineSeparator();
        if (!endsWithNewline(keyPath))
            line = System.lineSeparator() + line;

        ByteBuffer bytes = ByteBuffer.wrap(line.getBytes(StandardCharsets.UTF_8));
        try (FileChannel channel = FileChannel.open(keyPath, APPEND))
        {
            long end = channel.size();
            try
            {
                while (bytes.hasRemaining())
                    channel.write(bytes);
                SyncUtil.force(channel, true);
                syncDirectory(keyPath.getParent());
            }
            catch (IOException e)
            {
                // a part of a line would make the file unreadable, but a key that another process has added has to stay
                Throwables.perform(e, () -> {
                    if (channel.size() == end + bytes.position())
                        channel.truncate(end);
                });
                throw e;
            }
        }
    }

    private static boolean endsWithNewline(Path keyPath) throws IOException
    {
        try (FileChannel channel = FileChannel.open(keyPath, READ))
        {
            ByteBuffer last = ByteBuffer.allocate(1);
            return channel.size() == 0 || channel.read(last, channel.size() - 1) < 1 || last.get(0) == '\n';
        }
    }

    private static void syncDirectory(Path directory) throws IOException
    {
        try
        {
            SyncUtil.trySyncDir(new File(directory));
        }
        catch (FSWriteError e)
        {
            throw new IOException("Failed to sync the directory of the key file", e);
        }
    }

    protected static String getKeyType(String cipherName)
    {
        return cipherName.replaceAll("/.*", "");
    }
}
