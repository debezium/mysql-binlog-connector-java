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

import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import com.github.shyiko.mysql.binlog.io.ByteArrayInputStream;
import org.testng.annotations.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.zip.Deflater;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;

public class MariadbCompressedColumnDeserializerTest {

    // Values that MariaDB 11.4 wrote to the binary log for REPEAT('a', 1000) in a TEXT COMPRESSED column,
    // REPEAT('b', 1000) in a VARCHAR(1000) COMPRESSED column and REPEAT('c', 1000) in a BLOB COMPRESSED column,
    // with the default column_compression_zlib_wrap=OFF
    private static final byte[] TEXT_VALUE = bytes(
        0x8a, 0x03, 0xe8, 0x4b, 0x4c, 0x1c, 0x05, 0xa3, 0x60, 0x14, 0x0c, 0x77, 0x00, 0x00);
    private static final byte[] VARCHAR_VALUE = bytes(
        0x8a, 0x03, 0xe8, 0x4b, 0x4a, 0x1a, 0x05, 0xa3, 0x60, 0x14, 0x0c, 0x77, 0x00, 0x00);
    private static final byte[] BLOB_VALUE = bytes(
        0x8a, 0x03, 0xe8, 0x4b, 0x4e, 0x1e, 0x05, 0xa3, 0x60, 0x14, 0x0c, 0x77, 0x00, 0x00);

    @Test
    public void testDecompressValuesWrittenByMariadb() throws Exception {
        assertEquals(MariadbColumnCompression.decompress(TEXT_VALUE), repeat('a', 1000));
        assertEquals(MariadbColumnCompression.decompress(VARCHAR_VALUE), repeat('b', 1000));
        assertEquals(MariadbColumnCompression.decompress(BLOB_VALUE), repeat('c', 1000));
    }

    @Test
    public void testDecompressZlibStreamsWithAndWithoutWrapper() throws Exception {
        // the original length takes one, two or three bytes
        for (int length : new int[] {2, 200, 1000, 70000}) {
            byte[] original = new byte[length];
            for (int i = 0; i < length; i++) {
                original[i] = (byte) ('a' + i % 7);
            }
            assertEquals(MariadbColumnCompression.decompress(compress(original, true)), original);
            assertEquals(MariadbColumnCompression.decompress(compress(original, false)), original);
        }
    }

    @Test
    public void testReadValuesStoredWithoutCompression() throws Exception {
        // MariaDB writes an empty value as is, and a value shorter than column_compression_threshold with header 0
        assertEquals(MariadbColumnCompression.decompress(new byte[0]), new byte[0]);
        assertEquals(MariadbColumnCompression.decompress(bytes(0x00)), new byte[0]);
        assertEquals(MariadbColumnCompression.decompress(bytes(0x00, 'a', 'b')), bytes('a', 'b'));
    }

    @Test
    public void testRejectInvalidValues() throws Exception {
        byte[] original = repeat('a', 1000);
        byte[] compressed = compress(original, true);
        // unknown compression method
        assertThrows(IOException.class, () -> MariadbColumnCompression.decompress(bytes(0x18, 0x01, 'a')));
        // zlib without the length of the original value
        assertThrows(IOException.class, () -> MariadbColumnCompression.decompress(bytes(0x88, 'a')));
        assertThrows(IOException.class, () -> MariadbColumnCompression.decompress(bytes(0x8a, 0x03)));
        // truncated deflate stream
        assertThrows(IOException.class,
            () -> MariadbColumnCompression.decompress(Arrays.copyOf(compressed, compressed.length - 2)));
        // original length that does not match the deflate stream
        byte[] shorter = compressed.clone();
        shorter[2] = (byte) 0xe7;
        assertThrows(IOException.class, () -> MariadbColumnCompression.decompress(shorter));
        byte[] longer = compressed.clone();
        longer[2] = (byte) 0xe9;
        assertThrows(IOException.class, () -> MariadbColumnCompression.decompress(longer));
        // not a deflate stream
        assertThrows(IOException.class,
            () -> MariadbColumnCompression.decompress(bytes(0x8a, 0x03, 0xe8, 0xff, 0xff, 0xff, 0xff)));
    }

    @Test
    public void testReadCompressedColumnsOfRowsEvents() throws Exception {
        Map<Long, TableMapEventData> tableMaps = new HashMap<>();
        // INT, TEXT COMPRESSED (2 length bytes), VARCHAR(1000) COMPRESSED in utf8mb4, BLOB COMPRESSED
        byte[] types = bytes(ColumnType.LONG.getCode(), ColumnType.BLOB_COMPRESSED.getCode(),
            ColumnType.VARCHAR_COMPRESSED.getCode(), ColumnType.BLOB_COMPRESSED.getCode());
        byte[] metadata = bytes(0x02, 0xa1, 0x0f, 0x02);
        // optional metadata: SIGNEDNESS of the INT column
        byte[] optionalMetadata = bytes(0x01, 0x01, 0x00);
        TableMapEventData tableMap = new TableMapEventDataDeserializer()
            .deserialize(new ByteArrayInputStream(tableMap(18, types, metadata, optionalMetadata)));
        assertEquals(tableMap.getColumnMetadata(), new int[] {0, 2, 4001, 2});
        tableMaps.put(18L, tableMap);

        byte[] rows = writeRows(18, 4,
            row(bytes(0x01, 0x00, 0x00, 0x00), lengthPrefixed(TEXT_VALUE, 2), lengthPrefixed(VARCHAR_VALUE, 2),
                lengthPrefixed(BLOB_VALUE, 2)),
            row(bytes(0x02, 0x00, 0x00, 0x00), lengthPrefixed(bytes(0x00, 'x'), 2), lengthPrefixed(bytes(0x00, 'y'), 2),
                lengthPrefixed(new byte[0], 2)));

        List<Serializable[]> asStrings = new WriteRowsEventDataDeserializer(tableMaps)
            .deserialize(new ByteArrayInputStream(rows)).getRows();
        assertEquals(asStrings.get(0), new Serializable[] {1, repeat('a', 1000), repeatString('b', 1000), repeat('c', 1000)});
        assertEquals(asStrings.get(1), new Serializable[] {2, bytes('x'), "y", new byte[0]});

        WriteRowsEventDataDeserializer asBytesDeserializer = new WriteRowsEventDataDeserializer(tableMaps);
        asBytesDeserializer.setDeserializeCharAndBinaryAsByteArray(true);
        List<Serializable[]> asBytes = asBytesDeserializer.deserialize(new ByteArrayInputStream(rows)).getRows();
        assertEquals(asBytes.get(0), new Serializable[] {1, repeat('a', 1000), repeat('b', 1000), repeat('c', 1000)});
        assertEquals(asBytes.get(1), new Serializable[] {2, bytes('x'), bytes('y'), new byte[0]});
    }

    @Test
    public void testReadCompressedColumnsThroughOverriddenMethods() throws Exception {
        Map<Long, TableMapEventData> tableMaps = new HashMap<>();
        byte[] types = bytes(ColumnType.VARCHAR_COMPRESSED.getCode(), ColumnType.BLOB_COMPRESSED.getCode());
        tableMaps.put(18L, new TableMapEventDataDeserializer()
            .deserialize(new ByteArrayInputStream(tableMap(18, types, bytes(0xa1, 0x0f, 0x02), new byte[0]))));
        WriteRowsEventDataDeserializer deserializer = new WriteRowsEventDataDeserializer(tableMaps) {

            @Override
            protected Serializable deserializeVarString(int meta, ByteArrayInputStream inputStream) throws IOException {
                return "varchar(" + meta + "): " + inputStream.readString(inputStream.readInteger(2));
            }

            @Override
            protected Serializable deserializeBlob(int meta, ByteArrayInputStream inputStream) throws IOException {
                return "blob(" + meta + "): " + inputStream.readString(inputStream.readInteger(meta));
            }
        };

        WriteRowsEventData eventData = deserializer.deserialize(new ByteArrayInputStream(
            writeRows(18, 2, row(lengthPrefixed(VARCHAR_VALUE, 2), lengthPrefixed(BLOB_VALUE, 2)))));

        assertEquals(eventData.getRows().get(0),
            new Serializable[] {"varchar(4001): " + repeatString('b', 1000), "blob(2): " + repeatString('c', 1000)});
    }

    private static byte[] compress(byte[] original, boolean noWrapper) {
        Deflater deflater = new Deflater(Deflater.DEFAULT_COMPRESSION, noWrapper);
        deflater.setInput(original);
        deflater.finish();
        byte[] buffer = new byte[original.length + 64];
        int compressedLength = deflater.deflate(buffer);
        deflater.end();
        int lengthBytes = original.length < 0x100 ? 1 : original.length < 0x10000 ? 2 : 3;
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(0x80 | (noWrapper ? 0x08 : 0) | lengthBytes);
        for (int i = lengthBytes - 1; i >= 0; i--) {
            out.write(original.length >>> (8 * i));
        }
        out.write(buffer, 0, compressedLength);
        return out.toByteArray();
    }

    private static byte[] tableMap(long tableId, byte[] types, byte[] metadata, byte[] optionalMetadata) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writeLittleEndian(out, tableId, 6);
        out.write(0);
        out.write(0);
        writeName(out, "db");
        writeName(out, "t");
        out.write(types.length);
        out.write(types, 0, types.length);
        out.write(metadata.length);
        out.write(metadata, 0, metadata.length);
        // all columns are nullable
        for (int i = 0; i < (types.length + 7) / 8; i++) {
            out.write(0xff);
        }
        out.write(optionalMetadata, 0, optionalMetadata.length);
        return out.toByteArray();
    }

    private static byte[] writeRows(long tableId, int numberOfColumns, byte[]... rows) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writeLittleEndian(out, tableId, 6);
        out.write(0);
        out.write(0);
        out.write(numberOfColumns);
        // all columns are included
        for (int i = 0; i < (numberOfColumns + 7) / 8; i++) {
            out.write(0xff);
        }
        for (byte[] row : rows) {
            out.write(row, 0, row.length);
        }
        return out.toByteArray();
    }

    private static byte[] row(byte[]... columns) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        // no column is null
        for (int i = 0; i < (columns.length + 7) / 8; i++) {
            out.write(0);
        }
        for (byte[] column : columns) {
            out.write(column, 0, column.length);
        }
        return out.toByteArray();
    }

    private static byte[] lengthPrefixed(byte[] value, int lengthBytes) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writeLittleEndian(out, value.length, lengthBytes);
        out.write(value, 0, value.length);
        return out.toByteArray();
    }

    private static void writeName(ByteArrayOutputStream out, String name) {
        byte[] bytes = name.getBytes(StandardCharsets.UTF_8);
        out.write(bytes.length);
        out.write(bytes, 0, bytes.length);
        out.write(0);
    }

    private static void writeLittleEndian(ByteArrayOutputStream out, long value, int length) {
        for (int i = 0; i < length; i++) {
            out.write((int) (value >>> (8 * i)));
        }
    }

    private static byte[] repeat(char c, int count) {
        byte[] result = new byte[count];
        Arrays.fill(result, (byte) c);
        return result;
    }

    private static String repeatString(char c, int count) {
        return new String(repeat(c, count), StandardCharsets.UTF_8);
    }

    private static byte[] bytes(int... values) {
        byte[] result = new byte[values.length];
        for (int i = 0; i < values.length; i++) {
            result[i] = (byte) values[i];
        }
        return result;
    }
}
