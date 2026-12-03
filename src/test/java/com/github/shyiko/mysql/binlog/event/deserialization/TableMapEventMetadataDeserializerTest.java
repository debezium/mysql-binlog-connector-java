package com.github.shyiko.mysql.binlog.event.deserialization;

import com.github.shyiko.mysql.binlog.event.TableMapEventMetadata;
import com.github.shyiko.mysql.binlog.io.ByteArrayInputStream;

import org.testng.annotations.Test;

import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.BitSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.testng.Assert.assertEquals;

/**
 * @author <a href="https://github.com/harveyyue">Harvey Yue</a>
 */
public class TableMapEventMetadataDeserializerTest {

    private static final byte[] LATIN1_CAFE = {0x63, 0x61, 0x66, (byte) 0xe9};
    private static final byte[] EUCKR_GA = {(byte) 0xb0, (byte) 0xa1};

    @Test
    public void testEnumAndSetValuesKeepTheirBytes() throws IOException {
        // An ENUM('café', 'tea') column in latin1, an ENUM('가') column in euckr and a SET('café', 'x')
        // column in latin1, as the server writes them with binlog_row_metadata=FULL.
        byte[] metadata = {
            // ENUM_STR_VALUE
            6, 14,
            2, 4, 0x63, 0x61, 0x66, (byte) 0xe9, 3, 0x74, 0x65, 0x61,
            1, 2, (byte) 0xb0, (byte) 0xa1,
            // SET_STR_VALUE
            5, 8,
            2, 4, 0x63, 0x61, 0x66, (byte) 0xe9, 1, 0x78,
            // ENUM_AND_SET_COLUMN_CHARSET: latin1_swedish_ci, euckr_korean_ci, latin1_swedish_ci
            11, 3,
            8, 19, 8,
        };
        byte[] columnTypes = {(byte) 254, (byte) 254, (byte) 254};

        TableMapEventMetadata result =
            new TableMapEventMetadataDeserializer().deserialize(new ByteArrayInputStream(metadata), 3, columnTypes);

        List<byte[][]> enumValueBytes = result.getEnumStrValueBytes();
        assertEquals(enumValueBytes.size(), 2);
        assertEquals(enumValueBytes.get(0).length, 2);
        assertEquals(enumValueBytes.get(0)[0], LATIN1_CAFE);
        assertEquals(enumValueBytes.get(0)[1], "tea".getBytes(StandardCharsets.US_ASCII));
        assertEquals(enumValueBytes.get(1).length, 1);
        assertEquals(enumValueBytes.get(1)[0], EUCKR_GA);

        List<byte[][]> setValueBytes = result.getSetStrValueBytes();
        assertEquals(setValueBytes.size(), 1);
        assertEquals(setValueBytes.get(0).length, 2);
        assertEquals(setValueBytes.get(0)[0], LATIN1_CAFE);
        assertEquals(setValueBytes.get(0)[1], "x".getBytes(StandardCharsets.US_ASCII));

        assertEquals(result.getEnumAndSetColumnCharsets(), Arrays.asList(8, 19, 8));
        assertEquals(new String(enumValueBytes.get(0)[0], StandardCharsets.ISO_8859_1), "café");
        assertEquals(new String(enumValueBytes.get(1)[0], Charset.forName("EUC-KR")), "가");
        assertEquals(new String(setValueBytes.get(0)[0], StandardCharsets.ISO_8859_1), "café");

        // The string values keep decoding the bytes as UTF-8.
        assertEquals(result.getEnumStrValues().get(0),
            new String[]{new String(LATIN1_CAFE, StandardCharsets.UTF_8), "tea"});
        assertEquals(result.getEnumStrValues().get(1), new String[]{new String(EUCKR_GA, StandardCharsets.UTF_8)});
        assertEquals(result.getSetStrValues().get(0), new String[]{new String(LATIN1_CAFE, StandardCharsets.UTF_8), "x"});
    }
}
