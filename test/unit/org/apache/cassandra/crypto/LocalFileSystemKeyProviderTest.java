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
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.NoSuchAlgorithmException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import javax.crypto.SecretKey;

import org.junit.Assume;
import org.junit.Test;

import org.apache.cassandra.io.util.FileUtils;
import org.assertj.core.api.Assertions;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class LocalFileSystemKeyProviderTest
{
    @Test
    public void testKeyGeneration() throws Exception
    {
        Map<String, String> options = new HashMap<>();
        Path secretKeyPath = createTempFile();
        options.put("secret_key_file", secretKeyPath.toAbsolutePath().toString());
        IKeyProvider keyProvider = new LocalFileSystemKeyProviderFactory().getKeyProvider(options);

        SecretKey key1a = keyProvider.getSecretKey("AES", 128);
        SecretKey key1b = keyProvider.getSecretKey("AES", 256);
        assertNotNull(key1a);
        assertNotNull(key1b);
        assertNotEquals(key1a, key1b);

        IKeyProvider keyProvider2 = new LocalFileSystemKeyProviderFactory().getKeyProvider(options);
        SecretKey key2 = keyProvider2.getSecretKey("AES", 128);

        assertNotNull(key2);
        assertEquals(key1a, key2);
        assertTrue(Files.deleteIfExists(secretKeyPath));
    }

    @Test
    public void checkFactoryCaching() throws IOException
    {
        LocalFileSystemKeyProviderFactory factory1 = new LocalFileSystemKeyProviderFactory();
        LocalFileSystemKeyProviderFactory factory2 = new LocalFileSystemKeyProviderFactory();
        Map<String, String> options = new HashMap<>();
        Path secretKeyPath = createTempFile();
        options.put("secret_key_file", secretKeyPath.toAbsolutePath().toString());
        IKeyProvider provider1 = factory1.getKeyProvider(options);
        IKeyProvider provider2 = factory2.getKeyProvider(options);
        assertSame(provider1, provider2);
        assertTrue(Files.deleteIfExists(secretKeyPath));
    }

    @Test
    public void shouldCreateFileAndItsParentDirectoryForSecretKeyIfItDoesNotExists() throws IOException
    {
        Path tempDir = createTempDir();
        Path nonExistingKey = tempDir.resolve("non_existing_dir/non_existing_file");
        assertFalse(Files.exists(nonExistingKey));
        assertFalse(Files.exists(nonExistingKey.getParent()));

        LocalFileSystemKeyProvider localFileSystemKeyProvider = new LocalFileSystemKeyProvider(nonExistingKey);

        assertEquals(nonExistingKey.toAbsolutePath().toString(), localFileSystemKeyProvider.getFileName());
        assertTrue(Files.exists(nonExistingKey));
    }

    @Test
    public void shouldCreateFileForSecretKeyIfItDoesNotExists() throws IOException
    {
        Path tempDir = createTempDir();
        Path nonExistingKey = tempDir.resolve("non_existing_file");
        assertFalse(Files.exists(nonExistingKey));
        assertTrue(Files.exists(nonExistingKey.getParent()));

        LocalFileSystemKeyProvider localFileSystemKeyProvider = new LocalFileSystemKeyProvider(nonExistingKey);

        assertEquals(nonExistingKey.toAbsolutePath().toString(), localFileSystemKeyProvider.getFileName());
        assertTrue(Files.exists(nonExistingKey));
    }

    private Path createTempFile()
    {
        return FileUtils.createTempFile("secret_key_file_", ".txt").toPath();
    }

    private Path createTempDir() throws IOException
    {
        return Files.createTempDirectory("tmp_dir").toAbsolutePath();
    }

    @Test
    public void testKeyGenerationExceptionForInvalidCipherName() throws IOException
    {
        Map<String, String> options = new HashMap<>();
        Path secretKeyPath = createTempFile();
        options.put("secret_key_file", secretKeyPath.toAbsolutePath().toString());
        IKeyProvider keyProvider = new LocalFileSystemKeyProviderFactory().getKeyProvider(options);

        try
        {
            keyProvider.getSecretKey("InvalidCipher", 128);
            fail("Expected KeyGenerationException for invalid cipher name");
        }
        catch (KeyGenerationException e)
        {
            // The message should contain information about the error
            assertNotNull("Exception message should not be null", e.getMessage());
            assertNotNull("Exception cause should not be null", e.getCause());
            // Verify it's a key generation error from checkKey method
            assertTrue("Exception message should indicate key generation error: " + e.getMessage(),
                      e.getMessage().contains("Error generating secret key") || 
                      e.getMessage().contains("Failed to generate secret key"));
        }
        catch (KeyAccessException e)
        {
            fail("Unexpected KeyAccessException: " + e.getMessage());
        }
        finally
        {
            Files.deleteIfExists(secretKeyPath);
        }
    }

    @Test
    public void testKeyGenerationExceptionForInvalidAlgorithm() throws IOException
    {
        Map<String, String> options = new HashMap<>();
        Path secretKeyPath = createTempFile();
        options.put("secret_key_file", secretKeyPath.toAbsolutePath().toString());
        IKeyProvider keyProvider = new LocalFileSystemKeyProviderFactory().getKeyProvider(options);

        try
        {
            keyProvider.getSecretKey("UnknownAlgorithm/CBC/PKCS5Padding", 256);
            fail("Expected KeyGenerationException for unknown algorithm");
        }
        catch (KeyGenerationException e)
        {
            assertTrue(e.getMessage().contains("Failed to generate secret key"));
            assertNotNull(e.getCause());
        }
        catch (KeyAccessException e)
        {
            fail("Unexpected KeyAccessException: " + e.getMessage());
        }
        finally
        {
            Files.deleteIfExists(secretKeyPath);
        }
    }

    @Test
    public void testKeyGenerationExceptionCausesAreMaintained() throws IOException
    {
        Map<String, String> options = new HashMap<>();
        Path secretKeyPath = createTempFile();
        options.put("secret_key_file", secretKeyPath.toAbsolutePath().toString());
        IKeyProvider keyProvider = new LocalFileSystemKeyProviderFactory().getKeyProvider(options);

        // Test that exception causes are properly maintained
        try
        {
            keyProvider.getSecretKey("UnknownAlgorithm", 128);
            fail("Expected KeyGenerationException");
        }
        catch (KeyGenerationException e)
        {
            assertNotNull("Exception message should not be null", e.getMessage());
            assertNotNull("Exception cause should not be null", e.getCause());
            assertTrue("Cause should be NoSuchAlgorithmException", 
                      e.getCause() instanceof NoSuchAlgorithmException);
        }
        catch (KeyAccessException e)
        {
            fail("Unexpected KeyAccessException: " + e.getMessage());
        }
        finally
        {
            Files.deleteIfExists(secretKeyPath);
        }
    }

    @Test
    public void testKeyGenerationExceptionForInvalidCipherMode() throws IOException
    {
        Map<String, String> options = new HashMap<>();
        Path secretKeyPath = createTempFile();
        options.put("secret_key_file", secretKeyPath.toAbsolutePath().toString());
        IKeyProvider keyProvider = new LocalFileSystemKeyProviderFactory().getKeyProvider(options);

        try
        {
            // Use an invalid mode for AES
            keyProvider.getSecretKey("AES/InvalidMode/PKCS5Padding", 128);
            fail("Expected KeyGenerationException for invalid cipher mode");
        }
        catch (KeyGenerationException e)
        {
            assertNotNull("Exception message should not be null", e.getMessage());
            assertNotNull("Exception cause should not be null", e.getCause());
            assertTrue("Exception should be about key generation: " + e.getMessage(),
                      e.getMessage().contains("Error generating secret key"));
        }
        catch (KeyAccessException e)
        {
            fail("Unexpected KeyAccessException: " + e.getMessage());
        }
        finally
        {
            Files.deleteIfExists(secretKeyPath);
        }
    }

    @Test
    public void shouldDisallowNonAbsoluteKeyPath()
    {
        Assertions.assertThatThrownBy(() -> new LocalFileSystemKeyProvider(Path.of("foobar")))
                  .isInstanceOf(IllegalArgumentException.class)
                  .hasMessage("The key path must be absolute");
    }

    @Test
    public void testKeyFileIsMissing() throws Exception
    {
        testKeyThatCannotBeWritten(Files::delete);
    }

    @Test
    public void testDiskIsFull() throws Exception
    {
        Path full = Path.of("/dev/full");
        Assume.assumeTrue(Files.exists(full));
        testKeyThatCannotBeWritten(link -> {
            Files.delete(link);
            Files.createSymbolicLink(link, full);
        });
    }

    @Test
    public void testLastLineWithoutNewline() throws Exception
    {
        Path keyFile = createTempFile();
        SecretKey first = new LocalFileSystemKeyProvider(keyFile).getSecretKey("AES", 128);
        Files.writeString(keyFile, Files.readString(keyFile).trim());

        SecretKey second = new LocalFileSystemKeyProvider(keyFile).getSecretKey("AES", 256);
        LocalFileSystemKeyProvider afterRestart = new LocalFileSystemKeyProvider(keyFile);
        assertEquals(first, afterRestart.getSecretKey("AES", 128));
        assertEquals(second, afterRestart.getSecretKey("AES", 256));
    }

    @Test
    public void testBlankLine() throws Exception
    {
        Path keyFile = createTempFile();
        LocalFileSystemKeyProvider provider = new LocalFileSystemKeyProvider(keyFile);
        SecretKey first = provider.getSecretKey("AES", 128);
        Files.writeString(keyFile, Files.readString(keyFile) + System.lineSeparator());
        SecretKey second = provider.getSecretKey("AES", 256);

        LocalFileSystemKeyProvider afterRestart = new LocalFileSystemKeyProvider(keyFile);
        assertEquals(first, afterRestart.getSecretKey("AES", 128));
        assertEquals(second, afterRestart.getSecretKey("AES", 256));
    }

    @Test
    public void testTwoProvidersOfOneFile() throws Exception
    {
        Path keyFile = createTempFile();
        Path link = Files.createSymbolicLink(createTempDir().resolve("keys"), keyFile);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try
        {
            List<Callable<Map<Integer, SecretKey>>> tasks = List.of(makeKeys(keyFile, 32), makeKeys(link, 40));
            List<Future<Map<Integer, SecretKey>>> results = executor.invokeAll(tasks);

            LocalFileSystemKeyProvider afterRestart = new LocalFileSystemKeyProvider(keyFile);
            for (Future<Map<Integer, SecretKey>> result : results)
                for (Map.Entry<Integer, SecretKey> key : result.get().entrySet())
                    assertEquals(key.getValue(), afterRestart.getSecretKey("Blowfish", key.getKey()));
        }
        finally
        {
            executor.shutdown();
        }
    }

    private static Callable<Map<Integer, SecretKey>> makeKeys(Path keyFile, int firstStrength) throws IOException
    {
        LocalFileSystemKeyProvider provider = new LocalFileSystemKeyProvider(keyFile);
        return () -> {
            Map<Integer, SecretKey> keys = new HashMap<>();
            for (int strength = firstStrength; strength <= 448; strength += 16)
                keys.put(strength, provider.getSecretKey("Blowfish", strength));
            return keys;
        };
    }

    /**
     * Such a key isn't used, also when it is asked for again.
     */
    private void testKeyThatCannotBeWritten(ThrowingConsumer<Path> damage) throws Exception
    {
        Path directory = createTempDir();
        Path target = Files.createFile(directory.resolve("target"));
        Path keyFile = Files.createSymbolicLink(directory.resolve("keys"), target);
        LocalFileSystemKeyProvider provider = new LocalFileSystemKeyProvider(keyFile);
        SecretKey first = provider.getSecretKey("AES", 128);

        damage.accept(keyFile);
        for (int i = 0; i < 2; i++)
            Assertions.assertThatThrownBy(() -> provider.getSecretKey("AES", 256)).isInstanceOf(KeyGenerationException.class);

        Files.deleteIfExists(keyFile);
        Files.createSymbolicLink(keyFile, target);
        SecretKey second = provider.getSecretKey("AES", 256);
        LocalFileSystemKeyProvider afterRestart = new LocalFileSystemKeyProvider(keyFile);
        assertEquals(first, afterRestart.getSecretKey("AES", 128));
        assertEquals(second, afterRestart.getSecretKey("AES", 256));
    }

    private interface ThrowingConsumer<T>
    {
        void accept(T value) throws Exception;
    }
}
