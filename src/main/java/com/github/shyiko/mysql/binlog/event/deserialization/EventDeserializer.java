/*
 * Copyright 2013 Stanley Shyiko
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
import com.github.shyiko.mysql.binlog.event.EventData;
import com.github.shyiko.mysql.binlog.event.EventHeader;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.FormatDescriptionEventData;
import com.github.shyiko.mysql.binlog.event.LRUCache;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.TransactionPayloadEventData;
import com.github.shyiko.mysql.binlog.io.ByteArrayInputStream;

import java.io.EOFException;
import java.io.FilterInputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.zip.CRC32;

/**
 * @author <a href="mailto:stanley.shyiko@gmail.com">Stanley Shyiko</a>
 */
public class EventDeserializer {

    // offsets in the event header, which starts the same way in all versions, and the length of a version 4 header
    private static final int EVENT_TYPE_OFFSET = 4;
    private static final int EVENT_LENGTH_OFFSET = 9;
    private static final int FLAGS_OFFSET = 17;
    private static final int V4_HEADER_LENGTH = 19;
    // set in the FORMAT_DESCRIPTION event of a binary log while the server writes to it
    private static final int LOG_EVENT_BINLOG_IN_USE_F = 0x1;
    private static final int INITIAL_EVENT_BUFFER_LENGTH = 64 * 1024;
    // MySQL caps event size at max_allowed_packet, whose maximum is 1 GB; reject anything larger to avoid OOM on a
    // corrupted length field before we have verified the event bytes
    private static final int MAX_EVENT_LENGTH = 1 << 30;

    private final EventHeaderDeserializer eventHeaderDeserializer;
    private final EventDataDeserializer defaultEventDataDeserializer;
    private final Map<EventType, EventDataDeserializer> eventDataDeserializers;

    private EnumSet<CompatibilityMode> compatibilitySet = EnumSet.noneOf(CompatibilityMode.class);
    private int checksumLength;
    private boolean checksumVerificationEnabled;
    // reused for every event while checksums are verified
    private final byte[] eventStart = new byte[EVENT_LENGTH_OFFSET + 4];
    private final CRC32 crc32 = new CRC32();

    private final Map<Long, TableMapEventData> tableMapEventByTableId;

    private EventDataDeserializer tableMapEventDataDeserializer;
    private EventDataDeserializer formatDescEventDataDeserializer;

    public EventDeserializer() {
        this(new EventHeaderV4Deserializer(), new NullEventDataDeserializer());
    }

    public EventDeserializer(EventHeaderDeserializer eventHeaderDeserializer) {
        this(eventHeaderDeserializer, new NullEventDataDeserializer());
    }

    public EventDeserializer(EventDataDeserializer defaultEventDataDeserializer) {
        this(new EventHeaderV4Deserializer(), defaultEventDataDeserializer);
    }

    public EventDeserializer(
            EventHeaderDeserializer eventHeaderDeserializer,
            EventDataDeserializer defaultEventDataDeserializer
    ) {
        this.eventHeaderDeserializer = eventHeaderDeserializer;
        this.defaultEventDataDeserializer = defaultEventDataDeserializer;
        this.eventDataDeserializers = new IdentityHashMap<EventType, EventDataDeserializer>();
        this.tableMapEventByTableId = new LRUCache<>(100, 0.75f, 10000);
        registerDefaultEventDataDeserializers();
        afterEventDataDeserializerSet(null);
    }

    public EventDeserializer(
            EventHeaderDeserializer eventHeaderDeserializer,
            EventDataDeserializer defaultEventDataDeserializer,
            Map<EventType, EventDataDeserializer> eventDataDeserializers,
            Map<Long, TableMapEventData> tableMapEventByTableId
    ) {
        this.eventHeaderDeserializer = eventHeaderDeserializer;
        this.defaultEventDataDeserializer = defaultEventDataDeserializer;
        this.eventDataDeserializers = eventDataDeserializers;
        this.tableMapEventByTableId = tableMapEventByTableId;
        afterEventDataDeserializerSet(null);
    }

    private void registerDefaultEventDataDeserializers() {
        eventDataDeserializers.put(EventType.FORMAT_DESCRIPTION,
                new FormatDescriptionEventDataDeserializer());
        eventDataDeserializers.put(EventType.ROTATE,
                new RotateEventDataDeserializer());
        eventDataDeserializers.put(EventType.INTVAR,
            new IntVarEventDataDeserializer());
        eventDataDeserializers.put(EventType.QUERY,
                new QueryEventDataDeserializer());
        eventDataDeserializers.put(EventType.TABLE_MAP,
                new TableMapEventDataDeserializer());
        eventDataDeserializers.put(EventType.XID,
                new XidEventDataDeserializer());
        eventDataDeserializers.put(EventType.WRITE_ROWS,
                new WriteRowsEventDataDeserializer(tableMapEventByTableId));
        eventDataDeserializers.put(EventType.UPDATE_ROWS,
                new UpdateRowsEventDataDeserializer(tableMapEventByTableId));
        eventDataDeserializers.put(EventType.DELETE_ROWS,
                new DeleteRowsEventDataDeserializer(tableMapEventByTableId));
        eventDataDeserializers.put(EventType.EXT_WRITE_ROWS,
                new WriteRowsEventDataDeserializer(tableMapEventByTableId).
                        setMayContainExtraInformation(true));
        eventDataDeserializers.put(EventType.EXT_UPDATE_ROWS,
                new UpdateRowsEventDataDeserializer(tableMapEventByTableId).
                        setMayContainExtraInformation(true));
        eventDataDeserializers.put(EventType.EXT_DELETE_ROWS,
                new DeleteRowsEventDataDeserializer(tableMapEventByTableId).
                        setMayContainExtraInformation(true));
        eventDataDeserializers.put(EventType.ROWS_QUERY,
                new RowsQueryEventDataDeserializer());
        eventDataDeserializers.put(EventType.GTID,
                new GtidEventDataDeserializer());
        eventDataDeserializers.put(EventType.GTID_TAGGED,
                new GtidTaggedEventDataDeserializer());
       eventDataDeserializers.put(EventType.PREVIOUS_GTIDS,
               new PreviousGtidSetDeserializer());
        eventDataDeserializers.put(EventType.XA_PREPARE,
                new XAPrepareEventDataDeserializer());
        eventDataDeserializers.put(EventType.ANNOTATE_ROWS,
            new AnnotateRowsEventDataDeserializer());
        eventDataDeserializers.put(EventType.MARIADB_GTID,
            new MariadbGtidEventDataDeserializer());
        eventDataDeserializers.put(EventType.BINLOG_CHECKPOINT,
            new BinlogCheckpointEventDataDeserializer());
        eventDataDeserializers.put(EventType.MARIADB_GTID_LIST,
            new MariadbGtidListEventDataDeserializer());
        eventDataDeserializers.put(EventType.TRANSACTION_PAYLOAD,
                new TransactionPayloadEventDataDeserializer());
        eventDataDeserializers.put(EventType.HEARTBEAT_V2,
                new HeartbeatV2EventDataDeserializer());
    }

    public void setEventDataDeserializer(EventType eventType, EventDataDeserializer eventDataDeserializer) {
        ensureCompatibility(eventDataDeserializer);
        eventDataDeserializers.put(eventType, eventDataDeserializer);
        afterEventDataDeserializerSet(eventType);
    }

    private void afterEventDataDeserializerSet(EventType eventType) {
        if (eventType == null || eventType == EventType.TABLE_MAP) {
            EventDataDeserializer eventDataDeserializer = getEventDataDeserializer(EventType.TABLE_MAP);
            if (eventDataDeserializer.getClass() != TableMapEventDataDeserializer.class &&
                eventDataDeserializer.getClass() != EventDataWrapper.Deserializer.class) {
                tableMapEventDataDeserializer = new EventDataWrapper.Deserializer(
                    new TableMapEventDataDeserializer(), eventDataDeserializer);
            } else {
                tableMapEventDataDeserializer = null;
            }
        }
        if (eventType == null || eventType == EventType.FORMAT_DESCRIPTION) {
            EventDataDeserializer eventDataDeserializer = getEventDataDeserializer(EventType.FORMAT_DESCRIPTION);
            if (eventDataDeserializer.getClass() != FormatDescriptionEventDataDeserializer.class &&
                eventDataDeserializer.getClass() != EventDataWrapper.Deserializer.class) {
                formatDescEventDataDeserializer = new EventDataWrapper.Deserializer(
                    new FormatDescriptionEventDataDeserializer(), eventDataDeserializer);
            } else {
                formatDescEventDataDeserializer = null;
            }
        }
    }

    /**
     * @deprecated resolved based on FORMAT_DESCRIPTION
	 * @param checksumType don't use this function.
     */
    @Deprecated
    public void setChecksumType(ChecksumType checksumType) {
        this.checksumLength = checksumType.getLength();
    }

    /**
     * Makes {@link #nextEvent(ByteArrayInputStream)} verify the CRC32 checksum of each event that has one before it
     * deserializes the event, as a MySQL replica does with the events that it receives, and throw
     * {@link EventChecksumMismatchException} instead of returning an event whose bytes do not match its checksum.
     * {@link com.github.shyiko.mysql.binlog.BinaryLogClient} handles that exception like a lost connection, so that it
     * does not skip the event. Which events have a checksum is declared by the FORMAT_DESCRIPTION event at the start
     * of each binary log.
     * <p>
     * Off by default. When on, each event is read into memory before it is deserialized.
     *
     * @param checksumVerificationEnabled whether to verify the checksums of events
     */
    public void setChecksumVerificationEnabled(boolean checksumVerificationEnabled) {
        this.checksumVerificationEnabled = checksumVerificationEnabled;
    }

    /**
     * @return whether the checksums of events are verified
     * @see #setChecksumVerificationEnabled(boolean)
     */
    public boolean isChecksumVerificationEnabled() {
        return checksumVerificationEnabled;
    }

    /**
     * @see CompatibilityMode
	 * @param first at least one CompatabilityMode
	 * @param rest many modes
     */
    public void setCompatibilityMode(CompatibilityMode first, CompatibilityMode... rest) {
        this.compatibilitySet = EnumSet.of(first, rest);
        for (EventDataDeserializer eventDataDeserializer : eventDataDeserializers.values()) {
            ensureCompatibility(eventDataDeserializer);
        }
    }

    public void setCompatibilityMode(EnumSet<EventDeserializer.CompatibilityMode> compatibilityModes) {
        this.compatibilitySet = compatibilityModes;
        for (EventDataDeserializer eventDataDeserializer : eventDataDeserializers.values()) {
            ensureCompatibility(eventDataDeserializer);
        }
    }

    private void ensureCompatibility(EventDataDeserializer eventDataDeserializer) {
        if (eventDataDeserializer instanceof AbstractRowsEventDataDeserializer) {
            AbstractRowsEventDataDeserializer deserializer =
                (AbstractRowsEventDataDeserializer) eventDataDeserializer;
            boolean deserializeDateAndTimeAsLong =
                compatibilitySet.contains(CompatibilityMode.DATE_AND_TIME_AS_LONG) ||
                compatibilitySet.contains(CompatibilityMode.DATE_AND_TIME_AS_LONG_MICRO);
            deserializer.setDeserializeDateAndTimeAsLong(deserializeDateAndTimeAsLong);
            deserializer.setMicrosecondsPrecision(
                compatibilitySet.contains(CompatibilityMode.DATE_AND_TIME_AS_LONG_MICRO)
            );
            if (compatibilitySet.contains(CompatibilityMode.INVALID_DATE_AND_TIME_AS_ZERO)) {
                deserializer.setInvalidDateAndTimeRepresentation(0L);
            }
            if (compatibilitySet.contains(CompatibilityMode.INVALID_DATE_AND_TIME_AS_NEGATIVE_ONE)) {
                if (!deserializeDateAndTimeAsLong) {
                    throw new IllegalArgumentException("INVALID_DATE_AND_TIME_AS_NEGATIVE_ONE requires " +
                        "DATE_AND_TIME_AS_LONG or DATE_AND_TIME_AS_LONG_MICRO");
                }
                deserializer.setInvalidDateAndTimeRepresentation(-1L);
            }
            if (compatibilitySet.contains(CompatibilityMode.INVALID_DATE_AND_TIME_AS_MIN_VALUE)) {
                if (!deserializeDateAndTimeAsLong) {
                    throw new IllegalArgumentException("INVALID_DATE_AND_TIME_AS_MIN_VALUE requires " +
                        "DATE_AND_TIME_AS_LONG or DATE_AND_TIME_AS_LONG_MICRO");
                }
                deserializer.setInvalidDateAndTimeRepresentation(Long.MIN_VALUE);
            }
            deserializer.setDeserializeCharAndBinaryAsByteArray(
                compatibilitySet.contains(CompatibilityMode.CHAR_AND_BINARY_AS_BYTE_ARRAY)
            );
            deserializer.setDeserializeIntegerAsByteArray(
                compatibilitySet.contains(CompatibilityMode.INTEGER_AS_BYTE_ARRAY)
            );
        }
        if (eventDataDeserializer instanceof TransactionPayloadEventDataDeserializer) {
            TransactionPayloadEventDataDeserializer deserializer =
                (TransactionPayloadEventDataDeserializer) eventDataDeserializer;
            deserializer.setCompatibilityModes(compatibilitySet);
        }
    }

    /**
     * @return deserialized event or null in case of end-of-stream
	 * @param inputStream input stream to fetch event from
	 * @throws IOException if connection gets closed
     */
    public Event nextEvent(ByteArrayInputStream inputStream) throws IOException {
        if (inputStream.peek() == -1) {
            return null;
        }
        if (checksumVerificationEnabled) {
            inputStream = readVerifiedEvent(inputStream);
        }
        EventHeader eventHeader = eventHeaderDeserializer.deserialize(inputStream);
        EventData eventData;
        switch (eventHeader.getEventType()) {
            case FORMAT_DESCRIPTION:
                eventData = deserializeFormatDescriptionEventData(inputStream, eventHeader);
                break;
            case TABLE_MAP:
                eventData = deserializeTableMapEventData(inputStream, eventHeader);
                break;
            case TRANSACTION_PAYLOAD:
                eventData = deserializeTransactionPayloadEventData(inputStream, eventHeader);
                break;
            default:
                EventDataDeserializer eventDataDeserializer = getEventDataDeserializer(eventHeader.getEventType());
                eventData = deserializeEventData(inputStream, eventHeader, eventDataDeserializer);
        }
        return new Event(eventHeader, eventData);
    }

    private EventData deserializeFormatDescriptionEventData(ByteArrayInputStream inputStream, EventHeader eventHeader)
            throws EventDataDeserializationException {
        EventDataDeserializer eventDataDeserializer =
            formatDescEventDataDeserializer != null ?
                formatDescEventDataDeserializer :
                getEventDataDeserializer(EventType.FORMAT_DESCRIPTION);
        int eventBodyLength = (int) eventHeader.getDataLength();
        EventData eventData;
        try {
            inputStream.enterBlock(eventBodyLength);
            try {
                eventData = eventDataDeserializer.deserialize(inputStream);
                // https://dev.mysql.com/worklog/task/?id=2540#tabs-2540-4
                // +-----------+------------+-----------+------------------------+----------+
                // | Header    | Payload (dataLength)   | Checksum Type (1 byte) | Checksum |
                // +-----------+------------+-----------+------------------------+----------+
                //             |                    (eventBodyLength)                       |
                //             +------------------------------------------------------------+
                FormatDescriptionEventData formatDescriptionEvent;
                if (eventData instanceof EventDataWrapper) {
                    EventDataWrapper eventDataWrapper = (EventDataWrapper) eventData;
                    formatDescriptionEvent = (FormatDescriptionEventData) eventDataWrapper.getInternal();
                    if (formatDescEventDataDeserializer != null) {
                        eventData = eventDataWrapper.getExternal();
                    }
                } else {
                    formatDescriptionEvent = (FormatDescriptionEventData) eventData;
                }
                checksumLength = formatDescriptionEvent.getChecksumType().getLength();
            } catch (IOException | RuntimeException e) {
                skipRestOfEventAfterFailure(inputStream, 0, e);
                throw e;
            }
            inputStream.skipToTheEndOfTheBlock();
        } catch (IOException e) {
            throw new EventDataDeserializationException(eventHeader, e);
        }
        return eventData;
    }

    public EventData deserializeTransactionPayloadEventData(ByteArrayInputStream inputStream, EventHeader eventHeader)
        throws IOException {
        EventDataDeserializer eventDataDeserializer = eventDataDeserializers.get(EventType.TRANSACTION_PAYLOAD);
        EventData eventData = deserializeEventData(inputStream, eventHeader, eventDataDeserializer);
        TransactionPayloadEventData transactionPayloadEventData = (TransactionPayloadEventData) eventData;

        /**
         * Handling for TABLE_MAP events withing the transaction payload event. This is to ensure that for the table map
         * events within the transaction payload, the target table id and the event gets added to the
         * tableMapEventByTableId map. This is map is later used while deserializing rows.
         */
        for (Event event : transactionPayloadEventData.getUncompressedEvents()) {
            if (event.getHeader().getEventType() == EventType.TABLE_MAP && event.getData() != null) {
                TableMapEventData tableMapEvent = (TableMapEventData) event.getData();
                tableMapEventByTableId.put(tableMapEvent.getTableId(), tableMapEvent);
            }
        }
        return eventData;
    }

    public EventData deserializeTableMapEventData(ByteArrayInputStream inputStream, EventHeader eventHeader)
            throws IOException {
        EventDataDeserializer eventDataDeserializer =
            tableMapEventDataDeserializer != null ?
                tableMapEventDataDeserializer :
                getEventDataDeserializer(EventType.TABLE_MAP);
        EventData eventData = deserializeEventData(inputStream, eventHeader, eventDataDeserializer);
        TableMapEventData tableMapEvent;
        if (eventData instanceof EventDataWrapper) {
            EventDataWrapper eventDataWrapper = (EventDataWrapper) eventData;
            tableMapEvent = (TableMapEventData) eventDataWrapper.getInternal();
            if (tableMapEventDataDeserializer != null) {
                eventData = eventDataWrapper.getExternal();
            }
        } else {
            tableMapEvent = (TableMapEventData) eventData;
        }
        tableMapEventByTableId.put(tableMapEvent.getTableId(), tableMapEvent);
        return eventData;
    }

    private EventData deserializeEventData(ByteArrayInputStream inputStream, EventHeader eventHeader,
            EventDataDeserializer eventDataDeserializer) throws EventDataDeserializationException {
        EventType eventType = eventHeader.getEventType();
        if (inputStream instanceof MySqlReplicationInputStream &&
                (eventType == EventType.ROTATE || eventType == EventType.HEARTBEAT_V2)) {
            return deserializePositionAnchor(inputStream, eventHeader, eventDataDeserializer);
        }
        int eventBodyLength = (int) eventHeader.getDataLength() - checksumLength;
        EventData eventData;
        try {
            inputStream.enterBlock(eventBodyLength);
            try {
                eventData = eventDataDeserializer.deserialize(inputStream);
            } catch (IOException | RuntimeException e) {
                skipRestOfEventAfterFailure(inputStream, checksumLength, e);
                throw e;
            }
            // an event that ends before its header says it does is truncated, not complete
            inputStream.skipToTheEndOfTheBlock();
            inputStream.skipNBytes(checksumLength);
        } catch (IOException e) {
            throw new EventDataDeserializationException(eventHeader, e);
        }
        return eventData;
    }

    /**
     * Moves to the next event after the data of this one failed to deserialize, so that the caller can go on, and
     * keeps a failure to do so with the original one.
     */
    private static void skipRestOfEventAfterFailure(ByteArrayInputStream inputStream, int checksumLength,
            Exception failure) {
        try {
            inputStream.skipToTheEndOfTheBlock();
            inputStream.skipNBytes(checksumLength);
        } catch (IOException e) {
            failure.addSuppressed(e);
        }
    }

    /**
     * Reads the next event into memory and returns its bytes as a stream, after checking that they match the CRC32
     * checksum of the event, which covers its bytes from the start of the header to the checksum. A FORMAT_DESCRIPTION
     * event declares whether it and the events after it have a checksum. Before the first one, the checksum type set
     * through {@link #setChecksumType(ChecksumType)} applies.
     */
    private ByteArrayInputStream readVerifiedEvent(ByteArrayInputStream inputStream) throws IOException {
        final var event = readEvent(inputStream);
        final var formatDescription =
            EventType.byEventNumber(event[EVENT_TYPE_OFFSET] & 0xFF) == EventType.FORMAT_DESCRIPTION;
        final var hasChecksum = formatDescription ? formatDescriptionHasChecksum(event) :
            checksumLength == ChecksumType.CRC32.getLength();
        if (hasChecksum) {
            verifyCrc32(event, formatDescription);
        }
        // keeps the position anchor handling of a live MySQL replication stream
        return inputStream instanceof MySqlReplicationInputStream ?
            new MySqlReplicationInputStream(event) : new ByteArrayInputStream(event);
    }

    /**
     * Reads the bytes of the next event. Its length comes from its header, which is not verified yet (a corrupted
     * length would be caught by the subsequent checksum check), so the buffer grows as the bytes arrive instead of
     * being allocated for that length at once.
     */
    private byte[] readEvent(ByteArrayInputStream inputStream) throws IOException {
        inputStream.fill(eventStart, 0, eventStart.length);
        final var eventLength = readUnsignedInt(eventStart, EVENT_LENGTH_OFFSET);
        if (eventLength < eventStart.length || eventLength > MAX_EVENT_LENGTH) {
            throw new IOException("Invalid event length " + eventLength);
        }
        var event = Arrays.copyOf(eventStart, (int) Math.min(eventLength, INITIAL_EVENT_BUFFER_LENGTH));
        var length = eventStart.length;
        while (length < eventLength) {
            if (length == event.length) {
                event = Arrays.copyOf(event, (int) Math.min(eventLength, 2L * event.length));
            }
            inputStream.fill(event, length, event.length - length);
            length = event.length;
        }
        return event;
    }

    /**
     * Tells whether a FORMAT_DESCRIPTION event declares a checksum. As {@link FormatDescriptionEventDataDeserializer}
     * does, the algorithm is read from the byte after the part of the body whose length the event gives for its own
     * type, and there is none if the body ends there, as in binary logs written before MySQL 5.6.1. As a MySQL replica
     * does, any algorithm other than NONE (0) and UNDEF (255) is verified as CRC32, so that a changed algorithm byte
     * fails the verification instead of disabling it.
     */
    private static boolean formatDescriptionHasChecksum(byte[] event) throws IOException {
        // binlog version (2), server version (50), creation time (4) and header length (1), then a length per type
        final var ownDataLengthOffset = V4_HEADER_LENGTH + 57 + EventType.FORMAT_DESCRIPTION.getEventNumber() - 1;
        if (event.length <= ownDataLengthOffset) {
            throw new IOException("FORMAT_DESCRIPTION event of " + event.length + " bytes is too short");
        }
        final var algorithmOffset = V4_HEADER_LENGTH + (event[ownDataLengthOffset] & 0xFF);
        if (algorithmOffset >= event.length) {
            return false;
        }
        final var algorithm = event[algorithmOffset] & 0xFF;
        return algorithm != 0 && algorithm != 255;
    }

    private void verifyCrc32(byte[] event, boolean formatDescription) throws IOException {
        final var checksumOffset = event.length - ChecksumType.CRC32.getLength();
        if (checksumOffset < V4_HEADER_LENGTH) {
            throw new IOException("Event of " + event.length + " bytes is too short for a header and a checksum");
        }
        crc32.reset();
        if (formatDescription && (event[FLAGS_OFFSET] & LOG_EVENT_BINLOG_IN_USE_F) != 0) {
            // the server clears the flag when it closes the binary log without updating the checksum, which it
            // computes without the flag
            crc32.update(event, 0, FLAGS_OFFSET);
            crc32.update(event[FLAGS_OFFSET] & ~LOG_EVENT_BINLOG_IN_USE_F);
            crc32.update(event, FLAGS_OFFSET + 1, checksumOffset - FLAGS_OFFSET - 1);
        } else {
            crc32.update(event, 0, checksumOffset);
        }
        final var storedChecksum = readUnsignedInt(event, checksumOffset);
        if (crc32.getValue() != storedChecksum) {
            final var eventHeader = eventHeaderDeserializer.deserialize(new ByteArrayInputStream(event));
            throw new EventChecksumMismatchException(eventHeader, storedChecksum, crc32.getValue());
        }
    }

    private static long readUnsignedInt(byte[] bytes, int offset) {
        return (bytes[offset] & 0xFFL) | (bytes[offset + 1] & 0xFFL) << 8 | (bytes[offset + 2] & 0xFFL) << 16 |
            (bytes[offset + 3] & 0xFFL) << 24;
    }

    private EventData deserializePositionAnchor(ByteArrayInputStream inputStream, EventHeader eventHeader,
            EventDataDeserializer eventDataDeserializer) throws EventDataDeserializationException {
        EventType eventType = eventHeader.getEventType();
        long bodyLength = eventHeader.getDataLength() - checksumLength;
        if (bodyLength < 0 || bodyLength > Integer.MAX_VALUE) {
            throw new EventDataDeserializationException(eventHeader,
                new IOException("Invalid " + eventType + " position anchor body length: " + bodyLength), true);
        }
        byte[] body;
        try {
            // Allocate incrementally from received bytes, not an untrusted declared length.
            body = inputStream.readNBytes((int) bodyLength);
            if (body.length != bodyLength) {
                throw new EOFException("Incomplete " + eventType + " position anchor body");
            }
            if (inputStream.readNBytes(checksumLength).length != checksumLength) {
                throw new EOFException("Incomplete " + eventType + " position anchor checksum");
            }
        } catch (IOException e) {
            throw EventDataDeserializationException.positionAnchorReadFailure(eventHeader, e);
        }
        // The body and checksum are fully received. Even decoder EOF/socket exceptions are now local.
        try {
            return eventDataDeserializer.getClass() == EventDataWrapper.Deserializer.class ?
                ((EventDataWrapper.Deserializer) eventDataDeserializer).deserialize(body) :
                eventDataDeserializer.deserialize(new ByteArrayInputStream(body));
        } catch (IOException e) {
            throw new EventDataDeserializationException(eventHeader, e, true);
        } catch (RuntimeException e) {
            // Retain the checked error path used by consumers such as Debezium.
            throw new EventDataDeserializationException(eventHeader,
                new IOException("Failed to deserialize " + eventType + " position anchor", e), true);
        }
    }

    /**
     * Live MySQL replication input. On this stream the reader distinguishes I/O failures from
     * decoder failures on the position events needed for reconnect. Files and MariaDB use the
     * ordinary input stream and retain their existing exception behavior.
     */
    public static final class MySqlReplicationInputStream extends ByteArrayInputStream {

        private final int startPosition;

        public MySqlReplicationInputStream(ByteArrayInputStream channelInput) {
            super(new FilterInputStream(channelInput) {
                @Override
                public int read() throws IOException {
                    // ByteArrayInputStream.read() throws at EOF. Its peek() follows InputStream's EOF contract.
                    return channelInput.peek() < 0 ? -1 : channelInput.read();
                }
            });
            startPosition = channelInput.getPosition();
        }

        public MySqlReplicationInputStream(byte[] packet) {
            super(packet);
            startPosition = 0;
        }

        @Override
        public int getPosition() {
            return startPosition + super.getPosition();
        }
    }

    public EventDataDeserializer getEventDataDeserializer(EventType eventType) {
        EventDataDeserializer eventDataDeserializer = eventDataDeserializers.get(eventType);
        return eventDataDeserializer != null ? eventDataDeserializer : defaultEventDataDeserializer;
    }

    /**
     * @see CompatibilityMode#DATE_AND_TIME_AS_LONG
     * @see CompatibilityMode#DATE_AND_TIME_AS_LONG_MICRO
     * @see CompatibilityMode#INVALID_DATE_AND_TIME_AS_ZERO
     * @see CompatibilityMode#INVALID_DATE_AND_TIME_AS_MIN_VALUE
     * @see CompatibilityMode#CHAR_AND_BINARY_AS_BYTE_ARRAY
     */
    public enum CompatibilityMode {
        /**
         * Return DATETIME/DATETIME_V2/TIMESTAMP/TIMESTAMP_V2/DATE/TIME/TIME_V2 values as long|s
         * (number of milliseconds since the epoch (00:00:00 Coordinated Universal Time (UTC), Thursday, 1 January 1970,
         * not counting leap seconds)) (instead of java.util.Date/java.sql.Timestamp/java.sql.Date/new java.sql.Time).
         *
         * <p>This option is going to be enabled by default starting from mysql-binlog-connector-java@1.0.0.
         */
        DATE_AND_TIME_AS_LONG,
        /**
         * Same as {@link CompatibilityMode#DATE_AND_TIME_AS_LONG} but values are returned in microseconds.
         */
        DATE_AND_TIME_AS_LONG_MICRO,
        /**
         * Return 0 instead of null if year/month/day is 0.
         * Affects DATETIME/DATETIME_V2/DATE/TIME/TIME_V2.
         */
        INVALID_DATE_AND_TIME_AS_ZERO,
        /**
         * Return -1 instead of null if year/month/day is 0.
         * Affects DATETIME/DATETIME_V2/DATE/TIME/TIME_V2.
         *
         * @deprecated
         */
        INVALID_DATE_AND_TIME_AS_NEGATIVE_ONE,
        /**
         * Return Long.MIN_VALUE instead of null if year/month/day is 0.
         * Affects DATETIME/DATETIME_V2/DATE/TIME/TIME_V2.
         */
        INVALID_DATE_AND_TIME_AS_MIN_VALUE,
        /**
         * Return CHAR/VARCHAR/BINARY/VARBINARY values as byte[]|s (instead of String|s).
         *
         * <p>This option is going to be enabled by default starting from mysql-binlog-connector-java@1.0.0.
         */
        CHAR_AND_BINARY_AS_BYTE_ARRAY,
        /**
         * Return TINY/SHORT/INT24/LONG/LONGLONG values as byte[]|s (instead of int|s).
         */
        INTEGER_AS_BYTE_ARRAY
    }

    /**
     * Enwraps internal {@link EventData} if custom {@link EventDataDeserializer} is provided (for internally used
     * events only).
     */
    public static class EventDataWrapper implements EventData {

        private EventData internal;
        private EventData external;

        public EventDataWrapper(EventData internal, EventData external) {
            this.internal = internal;
            this.external = external;
        }

        public EventData getInternal() {
            return internal;
        }

        public EventData getExternal() {
            return external;
        }

        @Override
        public String toString() {
            final StringBuilder sb = new StringBuilder("InternalEventData");
            sb.append("{internal=").append(internal);
            sb.append(", external=").append(external);
            sb.append('}');
            return sb.toString();
        }

        public static EventData internal(EventData eventData) {
            return eventData instanceof EventDeserializer.EventDataWrapper ?
                ((EventDeserializer.EventDataWrapper) eventData).getInternal() :
                eventData;
        }

        /**
         * {@link com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer.EventDataWrapper} deserializer.
         */
        public static class Deserializer implements EventDataDeserializer {

            private EventDataDeserializer internal;
            private EventDataDeserializer external;

            public Deserializer(EventDataDeserializer internal, EventDataDeserializer external) {
                this.internal = internal;
                this.external = external;
            }

            @Override
            public EventData deserialize(ByteArrayInputStream inputStream) throws IOException {
                return deserialize(inputStream.read(inputStream.available()));
            }

            private EventData deserialize(byte[] bytes) throws IOException {
                EventData internalEventData = internal.deserialize(new ByteArrayInputStream(bytes));
                EventData externalEventData = external.deserialize(new ByteArrayInputStream(bytes));
                return new EventDataWrapper(internalEventData, externalEventData);
            }
        }

    }

}
