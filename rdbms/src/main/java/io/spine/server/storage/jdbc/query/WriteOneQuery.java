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

import com.google.errorprone.annotations.CanIgnoreReturnValue;
import com.google.protobuf.Message;
import com.querydsl.core.dml.StoreClause;
import com.querydsl.core.types.Predicate;
import com.querydsl.core.types.dsl.PathBuilder;
import com.querydsl.sql.dml.SQLInsertClause;
import com.querydsl.sql.dml.SQLUpdateClause;
import io.spine.query.ColumnName;
import io.spine.server.storage.jdbc.TableColumn;
import io.spine.server.storage.jdbc.record.JdbcRecord;
import io.spine.server.storage.jdbc.record.RecordTable;

import static com.google.common.base.Preconditions.checkNotNull;

/**
 * An abstract base for queries that modify a single record to a {@link RecordTable}.
 *
 * @param <I>
 *         the record ID type
 * @param <R>
 *         the record type
 */
public abstract class WriteOneQuery<I, R extends Message> extends WriteQuery<I, R> {

    private final JdbcRecord<I, R> record;

    WriteOneQuery(Builder<I, R, ? extends Builder<I, R, ?, ?>, ? extends WriteOneQuery<I, R>> b) {
        super(b);
        this.record = checkNotNull(b.record);
    }

    @CanIgnoreReturnValue
    @Override
    public long execute() {
        var query = clause();
        setColumnValues(query, record);
        return query.execute();
    }

    /**
     * Obtains an SQL clause to use, basically {@code INSERT} or {@code UPDATE}.
     */
    protected abstract StoreClause<?> clause();

    /**
     * Returns the record to write.
     */
    protected final JdbcRecord<I, R> record() {
        return record;
    }

    protected SQLInsertClause insertWithId() {
        var query = factory().insert(table())
                             .set(idPath(), normalizedId());
        return query;
    }

    protected Object normalizedId() {
        return idColumn().normalize(recordId());
    }

    protected Predicate idEquals() {
        return idPath().eq(normalizedId());
    }

    protected SQLUpdateClause updateById() {
        var query = factory().update(table()).where(idEquals());
        return query;
    }

    private I recordId() {
        return record().id();
    }

    @Override
    public PathBuilder<Object> pathOf(TableColumn column) {
        return super.pathOf(column);
    }

    @Override
    public PathBuilder<Object> pathOf(ColumnName name) {
        return super.pathOf(name);
    }

    @SuppressWarnings("ClassNameSameAsAncestorName" /* For simplicity. */)
    public abstract static class Builder<I,
                                  R extends Message,
                                  B extends Builder<I, R, B, Q>,
                                  Q extends WriteOneQuery<I, R>>
            extends AbstractQuery.Builder<I, R, B, Q> {

        private JdbcRecord<I, R> record;

        public B setRecord(JdbcRecord<I, R> record) {
            this.record = record;
            return getThis();
        }
    }
}
