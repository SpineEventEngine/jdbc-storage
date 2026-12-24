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

import com.google.protobuf.Message;
import com.querydsl.sql.dml.SQLInsertClause;
import io.spine.server.storage.jdbc.record.RecordTable;

/**
 * Inserts multiple records to the {@link RecordTable} in a batch.
 *
 * @param <I>
 *         the record ID type
 * @param <R>
 *         the record type
 */
public class InsertMultipleQuery<I, R extends Message>
        extends WriteMultipleQuery<I, R, SQLInsertClause> {

    private InsertMultipleQuery(Builder<I, R> builder) {
        super(builder);
    }

    @Override
    protected SQLInsertClause clause() {
        return factory().insert(table());
    }

    @Override
    protected void setIdClause(SQLInsertClause query, I id) {
        query.set(pathOf(idColumn()),
                  idColumn().normalize(id));
    }

    @Override
    protected void addBatch(SQLInsertClause query) {
        query.addBatch();
    }

    public static <I, M extends Message> Builder<I, M> newBuilder() {
        return new Builder<>();
    }

    @SuppressWarnings("ClassNameSameAsAncestorName" /* For simplicity. */)
    public static class Builder<I, M extends Message>
            extends WriteMultipleQuery.Builder<I, M, Builder<I, M>, InsertMultipleQuery<I, M>> {

        @Override
        protected Builder<I, M> getThis() {
            return this;
        }

        @Override
        protected InsertMultipleQuery<I, M> doBuild() {
            return new InsertMultipleQuery<>(this);
        }
    }
}
