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

import static com.querydsl.sql.SQLExpressions.count;

/**
 * A query that checks if the table contains a record with the given ID.
 *
 * @param <I>
 *         type of identifiers of the queried records
 * @param <R>
 *         type of queried records
 */
public final class ContainsQuery<I, R extends Message>
        extends ReadByIdQuery<I, R>
        implements SelectQuery<Boolean> {

    private ContainsQuery(Builder<I, R> builder) {
        super(builder);
    }

    /**
     * Returns {@code true} if there is at least one record with the given ID,
     * {@code false} otherwise.
     */
    @Override
    public Boolean execute() {
        var query = factory().select(count())
                             .from(table())
                             .where(idEquals());
        long recordsCount = query.fetchOne();
        return recordsCount > 0;
    }

    /**
     * Creates a new builder for this query.
     *
     * @param <I>
     *         type of identifiers of the queried records
     * @param <R>
     *         type of queried records
     */
    public static <I, R extends Message> Builder<I, R> newBuilder() {
        return new Builder<>();
    }

    @SuppressWarnings("ClassNameSameAsAncestorName" /* For simplicity. */)
    public static class Builder<I, R extends Message>
            extends ReadByIdQuery.Builder<I, R, Builder<I, R>, ContainsQuery<I, R>> {

        @Override
        protected ContainsQuery<I, R> doBuild() {
            return new ContainsQuery<>(this);
        }

        @Override
        protected Builder<I, R> getThis() {
            return this;
        }
    }
}
