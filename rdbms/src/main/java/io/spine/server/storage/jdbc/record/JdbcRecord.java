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

package io.spine.server.storage.jdbc.record;

import com.google.common.collect.ImmutableSet;
import com.google.errorprone.annotations.CanIgnoreReturnValue;
import com.google.protobuf.Message;
import io.spine.annotation.Internal;
import io.spine.query.ColumnName;
import io.spine.server.storage.RecordWithColumns;
import org.jspecify.annotations.Nullable;

/**
 * A record to insert into an RDBMS-backed table.
 *
 * <p>Adapts the values held in a {@link RecordWithColumns} according
 * to a certain {@linkplain JdbcTableSpec table specification}.
 *
 * @param <I>
 *         type of record identifiers
 * @param <R>
 *         type of the record to insert
 */
public final class JdbcRecord<I, R extends Message> {

    private final RecordWithColumns<I, R> original;
    private final JdbcTableSpec<I, R> spec;
    private final ImmutableSet<ColumnName> columnNames;

    public JdbcRecord(JdbcTableSpec<I, R> spec, RecordWithColumns<I, R> recordWithCols) {
        this.spec = spec;
        this.original = recordWithCols;
        this.columnNames = spec.columnNames();
    }

    public I id() {
        return original.id();
    }

    public Iterable<ColumnName> columns() {
        return columnNames;
    }

    @Nullable
    public Object columnValue(ColumnName name) {
        @Nullable Object result = spec.valueIn(original, name);
        return result;
    }

    /**
     * Returns the original record-with-columns,
     * on top of which this {@code JdbcRecord} is created.
     */
    public RecordWithColumns<I, R> original() {
        return original;
    }

    /**
     * Returns a new instance of {@code JdbcRecord} around the specified {@code newRecord},
     * while leaving the other properties unchanged.
     *
     * @param newRecord
     *         the new record with columns
     * @return a new {@code JdbcRecord} instance with the specified newRecord
     */
    @Internal
    @CanIgnoreReturnValue
    public JdbcRecord<I, R> copyWithRecord(R newRecord) {
        var withCols = RecordWithColumns.create(newRecord, spec.recordSpec());
        return new JdbcRecord<>(spec, withCols);
    }
}
