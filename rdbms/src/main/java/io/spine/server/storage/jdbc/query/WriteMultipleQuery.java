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

import com.google.common.collect.ImmutableList;
import com.google.errorprone.annotations.CanIgnoreReturnValue;
import com.google.protobuf.Message;
import com.querydsl.core.dml.StoreClause;
import io.spine.server.storage.jdbc.record.JdbcRecord;
import io.spine.server.storage.jdbc.record.RecordTable;

import static java.util.Objects.requireNonNull;

/**
 * An abstract base for queries that write multiple messages
 * to a {@link RecordTable} in a batch.
 *
 * @param <I>
 *         the record ID type
 * @param <R>
 *         the record type
 * @param <C>
 *         the type of SQL clause
 */
abstract class WriteMultipleQuery<I, R extends Message, C extends StoreClause<C>>
        extends WriteQuery<I, R> {

    private final ImmutableList<JdbcRecord<I, R>> records;

    WriteMultipleQuery(Builder<I, R, ? extends Builder<I, R, ?, ?>,
            ? extends WriteMultipleQuery<I, R, ?>> builder) {
        super(builder);
        this.records = builder.records;
    }

    @Override
    @CanIgnoreReturnValue
    public long execute() {
        if (records.isEmpty()) {
            return 0;
        }
        var query = clause();
        records.forEach(record -> addToBatch(query, record));
        return query.execute();
    }

    /**
     * Obtains an SQL clause to use, basically {@code INSERT} or {@code UPDATE}.
     */
    protected abstract C clause();

    private void addToBatch(C query, JdbcRecord<I, R> recordWithCols) {
        var id = recordWithCols.id();
        setIdClause(query, id);
        setColumnValues(query, recordWithCols);
        addBatch(query);
    }

    /**
     * Sets the ID clause for the given {@code record}.
     */
    protected abstract void setIdClause(C query, I id);

    /**
     * Adds current state of the {@code query} to the processing batch.
     */
    protected abstract void addBatch(C query);

    @SuppressWarnings("ClassNameSameAsAncestorName" /* For simplicity. */)
    public abstract static class Builder<I,
                                         R extends Message,
                                         B extends Builder<I, R, B, Q>,
                                         Q extends WriteMultipleQuery<I, R, ?>>
            extends AbstractQuery.Builder<I, R, B, Q> {

        private ImmutableList<JdbcRecord<I, R>> records;

        public B setRecords(ImmutableList<JdbcRecord<I, R>> records) {
            this.records = requireNonNull(records);
            return getThis();
        }
    }
}
