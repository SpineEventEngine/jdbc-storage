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

/**
 * A query for deleting one or many items by an ID.
 *
 * @param <I>
 *         type of identifier of the record to delete
 * @param <R>
 *         type of the record to delete
 */
public final class DeleteRecordQuery<I, R extends Message> extends ModifyQuery<I, R> {

    private final I id;

    private DeleteRecordQuery(Builder<I, R> builder) {
        super(builder);
        this.id = builder.id;
    }

    @Override
    public long execute() {
        var normalizedId = idColumn().normalize(id);
        var query = factory().delete(table())
                             .where(idPath().eq(normalizedId));
        return query.execute();
    }

    /**
     * Creates a new instance of the {@code Builder} for this type.
     *
     * @param <I>
     *         type of identifier of the record to delete
     * @param <R>
     *         type of the record to delete
     */
    public static <I, R extends Message> Builder<I, R> newBuilder() {
        return new Builder<>();
    }

    /**
     * A builder of {@code DeleteRecordQuery}.
     *
     * @param <I>
     *         the type of identifiers of the records to delete
     * @param <R>
     *         type of the record to delete
     */
    @SuppressWarnings("ClassNameSameAsAncestorName" /* For simplicity. */)
    public static class Builder<I, R extends Message>
            extends AbstractQuery.Builder<I, R, Builder<I, R>, DeleteRecordQuery<I, R>> {

        private I id;

        @Override
        protected DeleteRecordQuery<I, R> doBuild() {
            return new DeleteRecordQuery<>(this);
        }

        @Override
        protected Builder<I, R> getThis() {
            return this;
        }

        public Builder<I, R> setId(I id) {
            this.id = id;
            return getThis();
        }
    }
}
