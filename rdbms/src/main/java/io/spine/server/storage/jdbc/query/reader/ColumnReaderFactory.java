/*
 * Copyright 2026 CodeMatters, Lda.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file
 * except in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under
 * the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
 * either express or implied. See the License for the specific language governing permissions
 * and limitations under the License.
 */

package io.spine.server.storage.jdbc.query.reader;

import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;
import io.spine.annotation.Internal;

/**
 * The factory that creates {@link ColumnReader} instances.
 */
@Internal
public final class ColumnReaderFactory {

    /** Prevents instantiation of this utility class. */
    private ColumnReaderFactory() {
    }

    /**
     * Creates a reader for the column storing index values.
     *
     * <p>The index values are stored in the DB differently from the other column values, for
     * example a Protobuf {@link Message} is serialized to JSON instead of {@code bytes}.
     *
     * @param columnName
     *         the name of the column to create the reader for
     * @param idType
     *         the class of the IDs stored by the column
     * @param <I>
     *         the compile-time type of the IDs stored in the column
     * @return the {@code ColumnReader} instance for the given column
     */
    public static <I> ColumnReader<I> idReader(String columnName, Class<I> idType) {
        return IndexColumnReaders.create(columnName, idType);
    }

    /**
     * Creates a reader for the column storing serialized Protobuf {@linkplain Message messages}.
     *
     * @param columnName
     *         the name of the column to create the reader for
     * @param messageDescriptor
     *         the descriptor of the column message type
     * @param <M>
     *         the compile-time type of the messages stored in the column
     * @return the {@code ColumnReader} for the given column
     */
    public static <M extends Message> ColumnReader<M>
    messageReader(String columnName, Descriptor messageDescriptor) {
        return MessageBytesColumnReader.create(columnName, messageDescriptor);
    }
}
