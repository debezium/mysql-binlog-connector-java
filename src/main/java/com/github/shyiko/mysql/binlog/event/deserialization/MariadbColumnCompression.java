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

import java.io.IOException;
import java.util.Arrays;
import java.util.zip.DataFormatException;
import java.util.zip.Inflater;

/**
 * Restores the value of a MariaDB column with the {@code COMPRESSED} attribute, as MariaDB writes it to the binary log.
 * <p>
 * An empty value is written as is. Any other value starts with a header byte, whose high four bits give the compression
 * method. With method 0 the rest of the value is not compressed, as MariaDB does for values shorter than
 * {@code column_compression_threshold} or that do not get shorter. With method 8, zlib, the low three bits give the
 * number of bytes of the original length, which follows the header in big-endian order, and bit 3 is set when the
 * deflate stream that follows has no zlib wrapper, as by default ({@code column_compression_zlib_wrap=OFF}).
 *
 * @see <a href="https://github.com/MariaDB/server/blob/11.4/sql/field_comp.cc">MariaDB sql/field_comp.cc</a>
 * @see <a href="https://github.com/MariaDB/server/blob/11.4/sql/field.cc">MariaDB Field_longstr::compress</a>
 */
final class MariadbColumnCompression {

    private static final int METHOD_NONE = 0;
    private static final int METHOD_ZLIB = 8;
    private static final int NO_ZLIB_WRAPPER = 0x08;
    private static final int LENGTH_BYTES_MASK = 0x07;

    private MariadbColumnCompression() {
    }

    /**
     * @param stored the value as MariaDB stores it, without the length of the column value
     * @return the original value
     * @throws IOException if the value uses an unknown compression method or is not a valid compressed value
     */
    static byte[] decompress(byte[] stored) throws IOException {
        if (stored.length == 0) {
            return stored;
        }
        int header = stored[0] & 0xFF;
        int method = header >>> 4;
        if (method == METHOD_NONE) {
            return Arrays.copyOfRange(stored, 1, stored.length);
        }
        if (method != METHOD_ZLIB) {
            throw new IOException("Unsupported MariaDB column compression method " + method);
        }
        int lengthBytes = header & LENGTH_BYTES_MASK;
        if (lengthBytes < 1 || lengthBytes > 4 || stored.length < 1 + lengthBytes) {
            throw new IOException("Invalid MariaDB compressed column value: header 0x" + Integer.toHexString(header) +
                " in a value of " + stored.length + " bytes");
        }
        long originalLength = 0;
        for (int i = 1; i <= lengthBytes; i++) {
            originalLength = (originalLength << 8) | (stored[i] & 0xFF);
        }
        if (originalLength > Integer.MAX_VALUE) {
            throw new IOException("MariaDB compressed column value of " + originalLength + " bytes is too large");
        }
        return inflate(stored, 1 + lengthBytes, (header & NO_ZLIB_WRAPPER) != 0, (int) originalLength);
    }

    private static byte[] inflate(byte[] stored, int offset, boolean noWrapper, int originalLength) throws IOException {
        byte[] original = new byte[originalLength];
        byte[] beyondOriginal = new byte[1];
        Inflater inflater = new Inflater(noWrapper);
        try {
            if (noWrapper) {
                // Inflater asks for an extra byte after a deflate stream without zlib wrapper
                inflater.setInput(Arrays.copyOfRange(stored, offset, stored.length + 1));
            } else {
                inflater.setInput(stored, offset, stored.length - offset);
            }
            int length = 0;
            while (!inflater.finished()) {
                int inflated = length < originalLength
                    ? inflater.inflate(original, length, originalLength - length)
                    : inflater.inflate(beyondOriginal);
                if (length == originalLength && inflated > 0) {
                    throw new IOException("MariaDB compressed column value is longer than its original length of " +
                        originalLength + " bytes");
                }
                if (inflated == 0 && !inflater.finished()) {
                    throw new IOException("MariaDB compressed column value ends after " + length + " of its " +
                        originalLength + " bytes");
                }
                length += inflated;
            }
            if (length != originalLength) {
                throw new IOException("MariaDB compressed column value has " + length + " bytes instead of " +
                    originalLength);
            }
            return original;
        } catch (DataFormatException e) {
            throw new IOException("Invalid MariaDB compressed column value", e);
        } finally {
            inflater.end();
        }
    }
}
