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
import com.querydsl.core.types.Predicate;

import static com.google.common.base.Preconditions.checkNotNull;

/**
 * An abstract base for queries, which access a single record by its ID.
 *
 * @param <I>
 *         the type of the record identifier
 * @param <R>
 *         the type of the queried record
 */
public abstract class ReadByIdQuery<I, R extends Message> extends AbstractQuery<I, R> {

    private final I id;

    protected ReadByIdQuery(
            Builder<I, R, ? extends Builder<I, R, ?, ?>, ? extends ReadByIdQuery<I, R>> builder) {
        super(builder);
        this.id = checkNotNull(builder.id);
    }

    /**
     * Returns a {@code Predicate} to check if the value of the ID column matches the stored
     * set of IDs.
     */
    protected Predicate idEquals() {
        return idPath().eq(normalizedId());
    }

    private Object normalizedId() {
        return idColumn().normalize(id);
    }

    @SuppressWarnings("ClassNameSameAsAncestorName" /* For simplicity. */)
    protected abstract static class Builder<I,
                                            R extends Message,
                                            B extends Builder<I, R, B, Q>,
                                            Q extends ReadByIdQuery<I, R>>
            extends AbstractQuery.Builder<I, R, B, Q> {

        private I id;

        public B setId(I id) {
            this.id = id;
            return getThis();
        }
    }
}
