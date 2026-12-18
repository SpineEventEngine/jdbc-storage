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
import com.google.protobuf.Message;

import java.util.Iterator;

import static io.spine.server.storage.jdbc.query.reader.ColumnReaderFactory.idReader;

/**
 * A query for all the IDs in a certain table.
 *
 * @param <I>
 *         the type of IDs
 * @param <R>
 *         the type of the stored records
 */
public class TableIndexQuery<I, R extends Message>
        extends AbstractQuery<I, R> implements SelectQuery<Iterator<I>> {

    private TableIndexQuery(Builder<I, R> builder) {
        super(builder);
    }

    @Override
    public Iterator<I> execute() {
        var idColumn = tableSpec().idColumn();
        var resultSet = factory().select(pathOf(idColumn))
                                 .distinct()
                                 .from(table())
                                 .getResults();
        var columnType = idColumn.javaType();
        var idColumnReader = idReader(idColumn.columnName(), columnType);
        var iterator = DbIterator.over(resultSet, idColumnReader);
        var records = ImmutableList.copyOf(iterator);
        return records.iterator();
    }

    public static <I, R extends Message> Builder<I, R> newBuilder() {
        return new Builder<>();
    }

    @SuppressWarnings("ClassNameSameAsAncestorName" /* For simplicity. */)
    public static class Builder<I, R extends Message>
            extends AbstractQuery.Builder<I, R, Builder<I, R>, TableIndexQuery<I, R>> {

        @Override
        protected TableIndexQuery<I, R> doBuild() {
            return new TableIndexQuery<>(this);
        }

        @Override
        protected Builder<I, R> getThis() {
            return this;
        }
    }
}
