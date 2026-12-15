/*
 * Copyright Debezium Authors.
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
package com.github.shyiko.mysql.binlog.event.deserialization;

import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.TransactionPayloadEventData;
import com.github.shyiko.mysql.binlog.event.XidEventData;
import com.github.shyiko.mysql.binlog.io.ByteArrayInputStream;
import org.testng.annotations.Test;

import java.io.EOFException;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.zip.CRC32;
import java.util.zip.GZIPInputStream;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.expectThrows;

/**
 * Reads binary logs written by MySQL servers, as they are or with one bit changed.
 */
public class EventDeserializerChecksumVerificationTest {

    private static final int MAGIC_LENGTH = 4;
    private static final int HEADER_LENGTH = 19;
    private static final int CHECKSUM_LENGTH = 4;
    private static final int XID = 16;

    @Test
    public void testBinaryLogWithChecksumsIsReadWhenVerifying() throws Exception {
        byte[] binlog = binlog("mysql-bin.checksum-crc32");

        List<EventType> verified = types(readAll(verifying(), binlog));

        assertEquals(verified.size(), 303);
        assertEquals(verified, types(readAll(new EventDeserializer(), binlog)));
    }

    @Test
    public void testBinaryLogsWithoutChecksumsAreReadWhenVerifying() throws Exception {
        // written with binlog_checksum = NONE, and by MySQL 5.5, before checksums
        for (byte[] binlog : List.of(binlog("mysql-bin.checksum-none"), sakilaBinlog())) {
            assertEquals(types(readAll(verifying(), binlog)), types(readAll(new EventDeserializer(), binlog)));
        }
    }

    @Test
    public void testCompressedTransactionIsVerifiedAsAWhole() throws Exception {
        byte[] binlog = binlog("mysql-bin.compressed");

        // the events inside the payload have no checksum of their own
        Event payload = find(readAll(verifying(), binlog), EventType.TRANSACTION_PAYLOAD);
        assertFalse(((TransactionPayloadEventData) payload.getData()).getUncompressedEvents().isEmpty());

        int offset = offsetOf(binlog, EventType.TRANSACTION_PAYLOAD);
        assertMismatchAt(flipBit(binlog, offset + HEADER_LENGTH + 20), EventType.TRANSACTION_PAYLOAD);
    }

    @Test
    public void testEventWithAChangedBodyFails() throws Exception {
        byte[] binlog = binlog("mysql-bin.checksum-crc32");
        int offset = offsetOf(binlog, EventType.EXT_WRITE_ROWS);
        int length = eventLength(binlog, offset);

        assertMismatchAt(flipBit(binlog, offset + length - CHECKSUM_LENGTH - 1), EventType.EXT_WRITE_ROWS);
    }

    @Test
    public void testEventWithAChangedHeaderFails() throws Exception {
        byte[] binlog = binlog("mysql-bin.checksum-crc32");
        int offset = offsetOf(binlog, EventType.EXT_WRITE_ROWS);

        // the timestamp
        assertMismatchAt(flipBit(binlog, offset), EventType.EXT_WRITE_ROWS);
    }

    @Test
    public void testEventWithAChangedChecksumFails() throws Exception {
        byte[] binlog = binlog("mysql-bin.checksum-crc32");
        int offset = offsetOf(binlog, EventType.EXT_WRITE_ROWS);

        assertMismatchAt(flipBit(binlog, offset + eventLength(binlog, offset) - 1), EventType.EXT_WRITE_ROWS);
    }

    @Test
    public void testEventAfterAMismatchIsRead() throws Exception {
        byte[] binlog = binlog("mysql-bin.checksum-crc32");
        int offset = offsetOf(binlog, EventType.EXT_WRITE_ROWS);
        int next = offset + eventLength(binlog, offset);
        ByteArrayInputStream in = stream(flipBit(binlog, offset));
        EventDeserializer deserializer = verifying();

        readUntilMismatch(deserializer, in);

        assertEquals(deserializer.nextEvent(in).getHeader().getEventType(), typeAt(binlog, next));
    }

    @Test
    public void testFormatDescriptionOfABinaryLogInUseIsVerifiedWithoutTheInUseFlag() throws Exception {
        byte[] binlog = binlog("mysql-bin.checksum-crc32");
        // the server sets LOG_EVENT_BINLOG_IN_USE_F while it writes to the binary log
        binlog[MAGIC_LENGTH + 17] |= 0x1;

        assertEquals(readAll(verifying(), binlog).size(), 303);
    }

    @Test
    public void testFormatDescriptionWithAChangedServerVersionFails() throws Exception {
        byte[] binlog = binlog("mysql-bin.checksum-crc32");

        assertMismatchAt(flipBit(binlog, MAGIC_LENGTH + HEADER_LENGTH + 2), EventType.FORMAT_DESCRIPTION);
    }

    @Test
    public void testFormatDescriptionWithAChangedChecksumAlgorithmFails() throws Exception {
        byte[] binlog = binlog("mysql-bin.checksum-crc32");
        int algorithmOffset = MAGIC_LENGTH + eventLength(binlog, MAGIC_LENGTH) - CHECKSUM_LENGTH - 1;
        assertEquals(binlog[algorithmOffset], 1);

        // CRC32 (1) becomes 3, which is not an algorithm
        assertMismatchAt(flipBit(binlog, algorithmOffset, 0x2), EventType.FORMAT_DESCRIPTION);
    }

    @Test
    @SuppressWarnings("deprecation")
    public void testEventBeforeTheFirstFormatDescriptionIsVerifiedWithTheChecksumTypeSet() throws Exception {
        byte[] xid = withChecksum(xidEvent());
        EventDeserializer deserializer = verifying();
        deserializer.setChecksumType(ChecksumType.CRC32);

        assertEquals(((XidEventData) deserializer.nextEvent(new ByteArrayInputStream(xid)).getData()).getXid(), 1);

        EventChecksumMismatchException e = expectThrows(EventChecksumMismatchException.class,
            () -> deserializer.nextEvent(new ByteArrayInputStream(flipBit(xid, HEADER_LENGTH))));
        assertEquals(e.getEventHeader().getEventType(), EventType.XID);
    }

    @Test
    public void testTruncatedEventFailsWhenVerifying() throws Exception {
        byte[] binlog = binlog("mysql-bin.checksum-crc32");
        int offset = offsetOf(binlog, EventType.EXT_WRITE_ROWS);
        ByteArrayInputStream in = stream(Arrays.copyOf(binlog, offset + eventLength(binlog, offset) - 1));
        EventDeserializer deserializer = verifying();

        expectThrows(EOFException.class, () -> {
            while (deserializer.nextEvent(in) != null) {
                // read up to the truncated event
            }
        });
    }

    @Test
    public void testChecksumsAreNotVerifiedByDefault() throws Exception {
        byte[] binlog = binlog("mysql-bin.checksum-crc32");
        int offset = offsetOf(binlog, EventType.EXT_WRITE_ROWS);

        assertEquals(readAll(new EventDeserializer(), flipBit(binlog, offset)).size(), 303);
    }

    private static void assertMismatchAt(byte[] binlog, EventType type) throws IOException {
        EventChecksumMismatchException e = readUntilMismatch(verifying(), stream(binlog));
        assertEquals(e.getEventHeader().getEventType(), type);
        assertNotEquals(e.getStoredChecksum(), e.getComputedChecksum());
    }

    private static EventChecksumMismatchException readUntilMismatch(EventDeserializer deserializer,
            ByteArrayInputStream in) {
        return expectThrows(EventChecksumMismatchException.class, () -> {
            while (deserializer.nextEvent(in) != null) {
                // read up to the changed event
            }
        });
    }

    private static EventDeserializer verifying() {
        EventDeserializer deserializer = new EventDeserializer();
        deserializer.setChecksumVerificationEnabled(true);
        return deserializer;
    }

    private static byte[] binlog(String name) throws IOException {
        return Files.readAllBytes(Paths.get("src/test/resources", name));
    }

    private static byte[] sakilaBinlog() throws IOException {
        try (InputStream in = new GZIPInputStream(new FileInputStream("src/test/resources/mysql-bin.sakila.gz"))) {
            return in.readAllBytes();
        }
    }

    private static ByteArrayInputStream stream(byte[] binlog) {
        return new ByteArrayInputStream(Arrays.copyOfRange(binlog, MAGIC_LENGTH, binlog.length));
    }

    private static List<Event> readAll(EventDeserializer deserializer, byte[] binlog) throws IOException {
        ByteArrayInputStream in = stream(binlog);
        List<Event> events = new ArrayList<>();
        for (Event event; (event = deserializer.nextEvent(in)) != null; ) {
            events.add(event);
        }
        return events;
    }

    private static List<EventType> types(List<Event> events) {
        List<EventType> types = new ArrayList<>();
        for (Event event : events) {
            types.add(event.getHeader().getEventType());
        }
        return types;
    }

    private static Event find(List<Event> events, EventType type) {
        return events.stream().filter(event -> event.getHeader().getEventType() == type).findFirst().orElseThrow();
    }

    /**
     * The offset of the first event of the type in a binary log, found from the lengths in the event headers.
     */
    private static int offsetOf(byte[] binlog, EventType type) {
        for (int offset = MAGIC_LENGTH; offset < binlog.length; offset += eventLength(binlog, offset)) {
            if (typeAt(binlog, offset) == type) {
                return offset;
            }
        }
        throw new AssertionError("No " + type + " event");
    }

    private static EventType typeAt(byte[] binlog, int offset) {
        return EventType.byEventNumber(binlog[offset + 4] & 0xFF);
    }

    private static int eventLength(byte[] binlog, int offset) {
        return ByteBuffer.wrap(binlog, offset + 9, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
    }

    private static byte[] flipBit(byte[] bytes, int offset) {
        return flipBit(bytes, offset, 0x20);
    }

    private static byte[] flipBit(byte[] bytes, int offset, int bit) {
        byte[] changed = bytes.clone();
        changed[offset] ^= (byte) bit;
        return changed;
    }

    /**
     * An XID event without a checksum: a v4 header and the transaction id 1.
     */
    private static byte[] xidEvent() {
        ByteBuffer event = ByteBuffer.allocate(HEADER_LENGTH + 8).order(ByteOrder.LITTLE_ENDIAN);
        event.putInt(0).put((byte) XID).putInt(1)
            .putInt(HEADER_LENGTH + 8 + CHECKSUM_LENGTH).putInt(0).putShort((short) 0).putLong(1);
        return event.array();
    }

    private static byte[] withChecksum(byte[] event) {
        CRC32 crc32 = new CRC32();
        crc32.update(event);
        return ByteBuffer.allocate(event.length + CHECKSUM_LENGTH).order(ByteOrder.LITTLE_ENDIAN)
            .put(event).putInt((int) crc32.getValue()).array();
    }
}
