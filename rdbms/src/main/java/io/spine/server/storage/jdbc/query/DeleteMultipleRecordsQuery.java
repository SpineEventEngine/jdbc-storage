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
import io.spine.server.storage.jdbc.record.RecordTable;

import static java.util.stream.Collectors.toList;

/**
 * Deletes multiple records by IDs from the {@link RecordTable}.
 *
 * @param <I>
 *         the ID type
 * @param <R>
 *         the type of the records to delete
 */
public class DeleteMultipleRecordsQuery<I, R extends Message> extends ModifyQuery<I, R> {

    private final ImmutableList<I> ids;

    private DeleteMultipleRecordsQuery(Builder<I, R> builder) {
        super(builder);
        this.ids = builder.ids;
    }

    @CanIgnoreReturnValue
    @Override
    public long execute() {
        var idColumn = tableSpec().idColumn();
        var normalizedIds = ids.stream()
                .map(idColumn::normalize)
                .collect(toList());
        var query = factory().delete(table())
                             .where(pathOf(idColumn).in(normalizedIds));
        return query.execute();
    }

    public static <I, R extends Message> Builder<I, R> newBuilder() {
        return new Builder<>();
    }

    @SuppressWarnings("ClassNameSameAsAncestorName" /* For simplicity. */)
    public static class Builder<I, R extends Message>
            extends AbstractQuery.Builder<I, R, Builder<I, R>, DeleteMultipleRecordsQuery<I, R>> {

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
        protected DeleteMultipleRecordsQuery<I, R> doBuild() {
            return new DeleteMultipleRecordsQuery<>(this);
        }
    }
}
