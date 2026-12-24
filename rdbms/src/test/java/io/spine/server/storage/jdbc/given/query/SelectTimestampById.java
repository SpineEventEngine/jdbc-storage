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

package io.spine.server.storage.jdbc.given.query;

import com.google.protobuf.Timestamp;
import com.querydsl.sql.AbstractSQLQuery;
import io.spine.server.storage.jdbc.query.SelectMessageByIdQuery;
import io.spine.server.storage.jdbc.record.RecordTable;

import java.sql.ResultSet;

import static io.spine.server.storage.jdbc.record.column.BytesColumn.bytesColumnName;

/**
 * Selects a {@link Timestamp} by ID from the {@link RecordTable RecordTable}.
 *
 * @param <I>
 *         the type of IDs
 */
public final class SelectTimestampById<I> extends SelectMessageByIdQuery<I, Timestamp> {

    private SelectTimestampById(Builder<I> builder) {
        super(builder);
    }

    public ResultSet getResults() {
        var results = query().getResults();
        return results;
    }

    @Override
    public AbstractSQLQuery<Object, ?> query() {
        return factory().select(pathOf(bytesColumnName()))
                        .from(table())
                        .where(idEquals());
    }

    public static <I> Builder<I> newBuilder() {
        return new Builder<>();
    }

    public static class Builder<I>
            extends SelectMessageByIdQuery.Builder<I, Timestamp, Builder<I>,
                                                   SelectTimestampById<I>> {

        @Override
        protected Builder<I> getThis() {
            return this;
        }

        @Override
        protected SelectTimestampById<I> doBuild() {
            return new SelectTimestampById<>(this);
        }
    }
}
