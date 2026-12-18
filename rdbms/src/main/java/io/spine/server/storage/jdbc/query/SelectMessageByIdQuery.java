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

package io.spine.server.storage.jdbc.query;

import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;
import com.querydsl.sql.AbstractSQLQuery;
import io.spine.server.storage.jdbc.DatabaseException;
import io.spine.server.storage.jdbc.record.Serializer;
import org.jspecify.annotations.Nullable;

import java.sql.ResultSet;
import java.sql.SQLException;

import static com.google.common.base.Preconditions.checkNotNull;
import static io.spine.server.storage.jdbc.record.column.BytesColumn.bytesColumnName;
import static java.util.Objects.requireNonNull;

/**
 * A query that obtains a {@link Message} by an ID.
 *
 * @param <I>
 *         a type of storage record IDs
 * @param <R>
 *         a type of records to read
 */
public abstract class SelectMessageByIdQuery<I, R extends Message>
        extends ReadByIdQuery<I, R>
        implements SelectQuery<R> {

    private final Descriptor messageDescriptor;

    protected SelectMessageByIdQuery(
            Builder<I, R, ? extends Builder<I, R, ?, ?>,
                    ? extends SelectMessageByIdQuery<I, R>> builder) {
        super(builder);
        this.messageDescriptor = requireNonNull(builder.tableSpec()).recordDescriptor();
    }

    /**
     * Executes a query, obtains a serialized message and deserializes it.
     *
     * @return a message or {@code null} if there is no needed data
     * @throws DatabaseException
     *         if an error occurs during an interaction with the DB
     * @see Serializer#deserialize
     */
    @Override
    public final @Nullable R execute() throws DatabaseException {
        try (var resultSet = query().getResults()) {
            if (!resultSet.next()) {
                return null;
            }
            var message = readMessage(resultSet);
            return message;
        } catch (SQLException e) {
            throw new DatabaseException(e);
        }
    }

    /**
     * Obtains a query to get {@link AbstractSQLQuery#getResults() results}.
     *
     * @return a query, which is ready for execution
     */
    protected abstract AbstractSQLQuery<?, ?> query();

    /**
     * Retrieves a message from a DB result set.
     *
     * <p>The default implementation reads a message as byte array and deserializes it.
     *
     * @param resultSet
     *         a data set with the cursor pointed to the first row
     * @return a message instance or {@code null} if the row does not contain the needed data
     * @throws SQLException
     *         if an error occurs during an interaction with the DB
     */
    protected @Nullable R readMessage(ResultSet resultSet) throws SQLException {
        checkNotNull(messageDescriptor);
        var bytes = resultSet.getBytes(bytesColumnName());
        if (bytes == null) {
            return null;
        }

        @SuppressWarnings("unchecked") // It's up to user to provide correct binary data for unpack.
        var message = (R) Serializer.deserialize(bytes, messageDescriptor);
        return message;
    }

    @SuppressWarnings("ClassNameSameAsAncestorName" /* For simplicity. */)
    protected abstract static class Builder<I, R extends Message,
                                            B extends Builder<I, R, B, Q>,
                                            Q extends SelectMessageByIdQuery<I, R>>
            extends ReadByIdQuery.Builder<I, R, B, Q> {
    }
}
