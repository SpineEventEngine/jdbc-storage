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

import java.sql.ResultSet;
import java.sql.SQLException;

import static com.google.common.base.Preconditions.checkNotNull;
import static io.spine.server.storage.jdbc.record.Serializer.deserialize;

/**
 * The reader for the columns that store Protobuf messages in a serialized form.
 *
 * <p>The result of the read operation is a deserialized {@link Message}.
 *
 * @param <M>
 *         the type of the messages stored in the column
 */
final class MessageBytesColumnReader<M extends Message> extends ColumnReader<M> {

    private final Descriptor messageDescriptor;

    private MessageBytesColumnReader(String columnName, Descriptor messageDescriptor) {
        super(columnName);
        this.messageDescriptor = messageDescriptor;
    }

    /**
     * Creates a new instance of the {@code MessageBytesColumnReader}.
     *
     * @param columnName
     *         the name of the column to read
     * @param messageDescriptor
     *         the {@code Descriptor} of the column message type
     */
    static <M extends Message> ColumnReader<M>
    create(String columnName, Descriptor messageDescriptor) {
        return new MessageBytesColumnReader<>(columnName, messageDescriptor);
    }

    @Override
    public M readValue(ResultSet resultSet) throws SQLException {
        checkNotNull(resultSet);
        var bytes = resultSet.getBytes(columnName());

        @SuppressWarnings("unchecked") // It's up to user to provide correct binary data for unpack.
        var result = (M) deserialize(bytes, messageDescriptor);
        return result;
    }
}
