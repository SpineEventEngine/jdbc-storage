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
import com.querydsl.core.dml.StoreClause;
import com.querydsl.core.types.Expression;
import com.querydsl.sql.SQLExpressions;

import static com.google.common.collect.Streams.stream;

/**
 * Inserts or updates a single record in the MySQL database, by the record ID.
 *
 * <p>This query uses a MySQL-specific {@code INSERT ... ON DUPLICATE KEY UPDATE} syntax.
 * In case the record by the provided ID already exists in the table, this query executes the
 * row update. Otherwise, it inserts a new table row reflecting the provided record.
 *
 * @param <I>
 *         the record ID type
 * @param <R>
 *         the record type
 */
public class MySqlUpsertOneQuery<I, R extends Message> extends WriteOneQuery<I, R> {

    private MySqlUpsertOneQuery(Builder<I, R> builder) {
        super(builder);
    }

    @Override
    protected StoreClause<?> clause() {
        var record = record();
        var expressions = stream(record.columns())
                .map((colName) ->
                             SQLExpressions.set(pathOf(colName), record.columnValue(colName)))
                .toArray(Expression[]::new);
        var result = mySqlFactory().insertOnDuplicateKeyUpdate(table(), expressions)
                                   .set(idPath(), normalizedId());
        return result;
    }

    public static <I, R extends Message> Builder<I, R> newBuilder() {
        return new Builder<>();
    }

    @SuppressWarnings("ClassNameSameAsAncestorName" /* For simplicity. */)
    public static class Builder<I, R extends Message>
            extends WriteOneQuery.Builder<I, R, Builder<I, R>, MySqlUpsertOneQuery<I, R>> {

        @Override
        protected Builder<I, R> getThis() {
            return this;
        }

        @Override
        protected MySqlUpsertOneQuery<I, R> doBuild() {
            return new MySqlUpsertOneQuery<>(this);
        }
    }
}
