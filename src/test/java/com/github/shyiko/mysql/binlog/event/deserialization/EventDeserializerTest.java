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
import com.github.shyiko.mysql.binlog.event.XidEventData;
import com.github.shyiko.mysql.binlog.io.ByteArrayInputStream;
import org.testng.annotations.Test;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

public class EventDeserializerTest {

    private static final int HEADER_LENGTH = 19;
    private static final int CHECKSUM_LENGTH = 4;
    private static final int UNKNOWN = 0;
    private static final int XID = 16;
    private static final int GTID = 33;

    @Test
    public void testEventWithTruncatedBodyFails() {
        ByteArrayInputStream in = new ByteArrayInputStream(header(UNKNOWN, HEADER_LENGTH + 4));

        assertTruncated(new EventDeserializer(), in);
    }

    @Test
    public void testEventWithoutChecksumFails() {
        ByteArrayInputStream in = new ByteArrayInputStream(header(UNKNOWN, HEADER_LENGTH + CHECKSUM_LENGTH));

        assertTruncated(withCrc32Checksums(), in);
    }

    @Test
    public void testEventWithTruncatedChecksumFails() {
        ByteArrayInputStream in = new ByteArrayInputStream(concat(
            header(XID, HEADER_LENGTH + 8 + CHECKSUM_LENGTH), new byte[]{1, 0, 0, 0, 0, 0, 0, 0}, new byte[2]));

        assertTruncated(withCrc32Checksums(), in);
    }

    @Test
    public void testCompleteEventIsFollowedByTheNextByte() throws Exception {
        ByteArrayInputStream in = new ByteArrayInputStream(concat(
            header(XID, HEADER_LENGTH + 8 + CHECKSUM_LENGTH), new byte[]{1, 0, 0, 0, 0, 0, 0, 0},
            new byte[CHECKSUM_LENGTH], new byte[]{7}));

        Event event = withCrc32Checksums().nextEvent(in);

        assertEquals(event.getHeader().getEventType(), EventType.XID);
        assertEquals(((XidEventData) event.getData()).getXid(), 1);
        assertEquals(in.read(), 7);
    }

    @Test
    public void testEventAfterAByteThatWasPeekedButNotReadStartsAtItsHeader() throws Exception {
        // flags (1), SID (16) and GNO (8), then a byte that is not the typecode of logical timestamps,
        // which the GTID deserializer peeks at but does not read
        byte[] gtid = concat(header(GTID, HEADER_LENGTH + 26), new byte[26]);
        byte[] xid = concat(header(XID, HEADER_LENGTH + 8), new byte[]{1, 0, 0, 0, 0, 0, 0, 0});
        ByteArrayInputStream in = new ByteArrayInputStream(concat(gtid, xid));
        EventDeserializer deserializer = new EventDeserializer();

        assertEquals(deserializer.nextEvent(in).getHeader().getEventType(), EventType.GTID);
        Event next = deserializer.nextEvent(in);

        assertEquals(next.getHeader().getEventType(), EventType.XID);
        assertEquals(((XidEventData) next.getData()).getXid(), 1);
    }

    private static void assertTruncated(EventDeserializer deserializer, ByteArrayInputStream in) {
        EventDataDeserializationException e = expectThrows(EventDataDeserializationException.class,
            () -> deserializer.nextEvent(in));
        assertTrue(e.getCause() instanceof EOFException, String.valueOf(e.getCause()));
    }

    @SuppressWarnings("deprecation")
    private static EventDeserializer withCrc32Checksums() {
        EventDeserializer deserializer = new EventDeserializer();
        deserializer.setChecksumType(ChecksumType.CRC32);
        return deserializer;
    }

    /**
     * A v4 event header: timestamp (4), type (1), server id (4), event length (4), next position (4) and flags (2).
     */
    private static byte[] header(int type, int eventLength) {
        byte[] header = new byte[HEADER_LENGTH];
        header[4] = (byte) type;
        for (int i = 0; i < 4; i++) {
            header[9 + i] = (byte) (eventLength >>> (8 * i));
        }
        return header;
    }

    private static byte[] concat(byte[]... parts) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (byte[] part : parts) {
            out.writeBytes(part);
        }
        return out.toByteArray();
    }
}
