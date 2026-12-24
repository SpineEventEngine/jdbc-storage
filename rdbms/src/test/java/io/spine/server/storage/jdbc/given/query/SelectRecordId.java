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

import com.google.protobuf.Message;
import com.querydsl.sql.AbstractSQLQuery;
import io.spine.server.storage.jdbc.query.ReadByIdQuery;
import io.spine.server.storage.jdbc.record.RecordTable;

import java.sql.ResultSet;

/**
 * A test query for selecting a {@code Message} ID from the {@link RecordTable}.
 *
 * <p>Although selecting a record ID by ID is hardly a viable case in real life,
 * it's sometimes necessary in tests.
 *
 * <p>The query result is returned as a {@link ResultSet}.
 *
 * @param <I>
 *         the ID type
 * @param <R>
 *         the record type
 */
public final class SelectRecordId<I, R extends Message> extends ReadByIdQuery<I, R> {

    private SelectRecordId(Builder<I, R> builder) {
        super(builder);
    }

    public ResultSet getResults() {
        var results = query().getResults();
        return results;
    }

    private AbstractSQLQuery<Object, ?> query() {
        return factory().select(pathOf(idColumn().column()))
                        .from(table())
                        .where(idEquals());
    }

    public static <I, M extends Message> Builder<I, M> newBuilder() {
        return new Builder<>();
    }

    public static class Builder<I, R extends Message>
            extends ReadByIdQuery.Builder<I, R, Builder<I, R>, SelectRecordId<I, R>> {

        @Override
        protected Builder<I, R> getThis() {
            return this;
        }

        @Override
        protected SelectRecordId<I, R> doBuild() {
            return new SelectRecordId<>(this);
        }
    }
}
