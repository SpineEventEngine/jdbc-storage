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
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;
import com.querydsl.sql.AbstractSQLQuery;
import io.spine.server.storage.jdbc.record.RecordTable;

import java.util.Iterator;

import static io.spine.server.storage.jdbc.query.reader.ColumnReaderFactory.messageReader;
import static io.spine.server.storage.jdbc.record.column.BytesColumn.bytesColumnName;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.toList;

/**
 * Selects multiple records from the {@link RecordTable} by their IDs.
 *
 * @param <I>
 *         the ID type
 * @param <R>
 *         the record type
 */
public final class SelectMultipleByIds<I, R extends Message>
        extends AbstractQuery<I, R>
        implements SelectQuery<Iterator<R>> {

    private final ImmutableList<I> ids;
    private final Descriptor messageDescriptor;

    private SelectMultipleByIds(Builder<I, R> builder) {
        super(builder);
        this.ids = builder.ids;
        this.messageDescriptor = requireNonNull(builder.tableSpec()).recordDescriptor();
    }

    @Override
    public Iterator<R> execute() {
        var results = query().getResults();
        DbIterator<R> iterator =
                DbIterator.over(results,
                                messageReader(bytesColumnName(), messageDescriptor));
        var list = ImmutableList.copyOf(iterator);
        return list.iterator();
    }

    AbstractSQLQuery<Object, ?> query() {
        var idColumn = tableSpec().idColumn();
        var normalizedIds = ids
                .stream()
                .map(idColumn::normalize)
                .collect(toList());
        return factory().select(pathOf(bytesColumnName()))
                        .from(table())
                        .where(pathOf(idColumn).in(normalizedIds));
    }

    public static <I, M extends Message> Builder<I, M> newBuilder() {
        return new Builder<>();
    }

    @SuppressWarnings("ClassNameSameAsAncestorName" /* For simplicity. */)
    public static class Builder<I, R extends Message>
            extends AbstractQuery.Builder<I, R, Builder<I, R>, SelectMultipleByIds<I, R>> {

        private ImmutableList<I> ids;

        public Builder<I, R> setIds(Iterable<I> ids) {
            this.ids = ImmutableList.copyOf(ids);
            return getThis();
        }

        @Override
        protected Builder<I, R> getThis() {
            return this;
        }

        @Override
        protected SelectMultipleByIds<I, R> doBuild() {
            return new SelectMultipleByIds<>(this);
        }
    }
}
