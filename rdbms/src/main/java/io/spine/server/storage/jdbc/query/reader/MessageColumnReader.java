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

import com.google.protobuf.Message;

import java.sql.ResultSet;
import java.sql.SQLException;

import static com.google.common.base.Preconditions.checkNotNull;
import static io.spine.type.Json.fromJson;

/**
 * The reader for the columns that store {@link Message} values in JSON format.
 *
 * <p>The result of the read operation is always a Protobuf {@link Message}.
 *
 * @param <M>
 *         the type of the column
 * @see io.spine.type.Json Json
 */
final class MessageColumnReader<M extends Message> extends ColumnReader<M> {

    private final Class<M> messageClass;

    /**
     * Creates a new {@code MessageColumnReader} instance.
     *
     * @param columnName
     *         the name of the column to read
     * @param messageClass
     *         the type of messages stored in the column
     */
    MessageColumnReader(String columnName, Class<M> messageClass) {
        super(columnName);
        this.messageClass = checkNotNull(messageClass);
    }

    @Override
    public M readValue(ResultSet resultSet) throws SQLException {
        checkNotNull(resultSet);
        var messageJson = resultSet.getString(columnName());
        var result = fromJson(messageClass, messageJson);
        return result;
    }
}
