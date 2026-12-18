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
import io.spine.query.ColumnName;
import io.spine.server.storage.jdbc.record.JdbcRecord;
import io.spine.server.storage.jdbc.record.RecordTable;

import org.jspecify.annotations.Nullable;

import static com.google.common.base.Preconditions.checkNotNull;

/**
 * A common interface for {@linkplain io.spine.server.storage.jdbc.query.AbstractQuery queries}
 * that write one or more records to the {@link RecordTable}.
 *
 * @param <I>
 *         type of record identifiers
 * @param <R>
 *         type of records to write
 */
@SuppressWarnings("WeakerAccess" /* Available to SPI users. */)
public abstract class WriteQuery<I, R extends Message> extends ModifyQuery<I, R> {

    protected WriteQuery(
            Builder<I, R, ? extends Builder<I, R, ?, ?>, ? extends StorageQuery<I, R>> builder) {
        super(builder);
    }

    /**
     * Adds a value binding to the {@code query} for each {@code record} field described
     * as a column in the specified {@code JdbcRecord}.
     */
    protected void setColumnValues(StoreClause<?> query, JdbcRecord<I, R> record) {
        checkNotNull(query);
        checkNotNull(record);
        var names = record.columns();
        for (var name : names) {
            var value = record.columnValue(name);
            setColumnValue(query, name, value);
        }
    }

    /**
     * Adds a single value binding to the query, using the passed value for the column
     * by the passed name.
     */
    protected void setColumnValue(StoreClause<?> query, ColumnName column, @Nullable Object value) {
        checkNotNull(query);
        checkNotNull(column);
        query.set(pathOf(column), value);
    }
}
