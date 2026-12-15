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

import com.github.shyiko.mysql.binlog.event.EventHeader;

import java.io.IOException;

/**
 * Thrown by an {@link EventDeserializer} that verifies checksums for an event whose bytes do not match the CRC32
 * checksum that the server wrote with it. The bytes changed after the server wrote them, so the event is not returned.
 *
 * @see EventDeserializer#setChecksumVerificationEnabled(boolean)
 */
public class EventChecksumMismatchException extends IOException {

    private final EventHeader eventHeader;
    private final long storedChecksum;
    private final long computedChecksum;

    public EventChecksumMismatchException(EventHeader eventHeader, long storedChecksum, long computedChecksum) {
        super(String.format("CRC32 checksum 0x%08x of the event does not match 0x%08x computed from its bytes: %s",
            storedChecksum, computedChecksum, eventHeader));
        this.eventHeader = eventHeader;
        this.storedChecksum = storedChecksum;
        this.computedChecksum = computedChecksum;
    }

    /**
     * @return the header of the event, as read from its bytes
     */
    public EventHeader getEventHeader() {
        return eventHeader;
    }

    /**
     * @return the checksum that the event carries
     */
    public long getStoredChecksum() {
        return storedChecksum;
    }

    /**
     * @return the checksum computed from the bytes of the event
     */
    public long getComputedChecksum() {
        return computedChecksum;
    }
}
