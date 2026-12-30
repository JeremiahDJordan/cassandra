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

package org.apache.cassandra.db.rows;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.Arrays;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.fail;

public class PackedCellsTest
{
    private static final EncodingStats STATS = new EncodingStats(1000, 1_700_000_000L, 0);
    private static final LivenessInfo ROW_TIMES = LivenessInfo.create(5000, 0);
    private static final int LIVE = CellData.NO_TTL;

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testDamagedPayloadsAreRefused() throws IOException
    {
        PackedCellsBuilder withRowTimes = new PackedCellsBuilder();
        add(withRowTimes, "a", "1", 5000);
        add(withRowTimes, "bcd", "23", 5000);
        checkDamagedPayloads(withRowTimes, 2);

        PackedCellsBuilder withCommonTimes = new PackedCellsBuilder();
        add(withCommonTimes, "a", "1", 6000);
        add(withCommonTimes, "b", "2", 6000);
        checkDamagedPayloads(withCommonTimes, 2);

        PackedCellsBuilder withDeletions = new PackedCellsBuilder();
        withDeletions.setDeletion(DeletionTime.build(1_000_000, 1_700_000_500L));
        add(withDeletions, "a", "", 2_000_000);
        withDeletions.add(ByteBufferUtil.bytes("bc"), new BufferCellData(ByteBufferUtil.EMPTY_BYTE_BUFFER, 3_000_000, 1_700_000_300L, LIVE, false));
        withDeletions.add(ByteBufferUtil.bytes("d"), new BufferCellData(ByteBufferUtil.bytes("4"), 4_000_000, 1_700_100_000L, 100_000, false));
        checkDamagedPayloads(withDeletions, 3);

        PackedCellsBuilder onlyDeletion = new PackedCellsBuilder();
        onlyDeletion.setDeletion(DeletionTime.build(1_000_000, 1_700_000_500L));
        checkDamagedPayloads(onlyDeletion, 0);
        // The cells of a payload that has none are not always read.
        byte[] payload = payload(onlyDeletion);
        assertThrows(IOException.class, () -> new PackedCells(ByteBuffer.wrap(Arrays.copyOf(payload, payload.length + 1)), STATS, ROW_TIMES, null));
    }

    @Test
    public void testCellsWithTheHeaderOfOtherContentAreRefused() throws IOException
    {
        PackedCellsBuilder cells = new PackedCellsBuilder();
        add(cells, "a", "1", 6000);
        byte[] payload = payload(cells);
        assertEquals(1, countCells(payload));
        // after the header of the payload and the number of cells
        int cellHeader = 2;
        for (int header = 0; header <= 0xFF; header++)
        {
            if ((header & 0xE0) == TrieCellCodec.TYPE_CELL)
                continue;
            payload[cellHeader] = (byte) header;
            assertRefused("header " + header, payload);
        }
    }

    @Test
    public void testCommonHeaderAfterTheFirstCellIsRefused() throws IOException
    {
        PackedCellsBuilder cells = new PackedCellsBuilder();
        add(cells, "a", "1", 6000);
        add(cells, "b", "2", 7000);
        byte[] payload = payload(cells);
        assertEquals(2, countCells(payload));
        // after the header and the number of cells, each has a header, a timestamp of two bytes, a path and a value
        int secondHeader = 2 + 5;
        assertEquals(TrieCellCodec.TYPE_CELL | TrieCellCodec.HAS_TIMES, payload[secondHeader]);
        payload[secondHeader] |= PackedCells.IS_COMMON_HEADER;
        assertRefused("common times of the second cell", payload);
    }

    @Test
    public void testExpiringCellWithoutTTLIsRefused() throws IOException
    {
        PackedCellsBuilder cells = new PackedCellsBuilder();
        cells.add(ByteBufferUtil.bytes("a"), new BufferCellData(ByteBufferUtil.bytes("1"), 6000, 1_700_000_300L, 5, false));
        byte[] payload = payload(cells);
        assertEquals(1, countCells(payload));
        // before the path and the value, as a signed vint
        int ttl = payload.length - 3;
        assertEquals(2 * 5, payload[ttl]);
        payload[ttl] = 0;
        assertRefused("a TTL of 0", payload);
    }

    private static void add(PackedCellsBuilder cells, String path, String value, long timestamp)
    {
        cells.add(ByteBufferUtil.bytes(path), new BufferCellData(ByteBufferUtil.bytes(value), timestamp, CellData.NO_DELETION_TIME, LIVE, false));
    }

    private static byte[] payload(PackedCellsBuilder cells) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            cells.writeTo(out, ROW_TIMES, STATS);
            return out.toByteArray();
        }
    }

    private static void checkDamagedPayloads(PackedCellsBuilder cells, int count) throws IOException
    {
        byte[] payload = payload(cells);
        assertEquals(count, countCells(payload));
        for (int length = 0; length < payload.length; length++)
            assertRefused(length + " of " + payload.length + " bytes", Arrays.copyOf(payload, length));
        assertRefused("one more byte", Arrays.copyOf(payload, payload.length + 1));
    }

    private static int countCells(byte[] payload) throws IOException
    {
        int count = 0;
        for (PackedCells.Reader cell = new PackedCells(ByteBuffer.wrap(payload), STATS, ROW_TIMES, null).reader(); cell.next(); )
            count++;
        return count;
    }

    private static void assertRefused(String message, byte[] payload)
    {
        try
        {
            countCells(payload);
        }
        catch (IOException | UncheckedIOException e)
        {
            return;
        }
        fail(message + " are read");
    }
}
