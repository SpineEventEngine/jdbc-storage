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
import io.spine.server.storage.jdbc.record.RecordTable;

/**
 * Updates a single record in a {@link RecordTable}.
 *
 * @param <I>
 *         the record ID type
 * @param <R>
 *         the record type
 */
public final class UpdateOneQuery<I, R extends Message> extends WriteOneQuery<I, R> {

    private UpdateOneQuery(Builder<I, R> builder) {
        super(builder);
    }

    @Override
    protected StoreClause<?> clause() {
        return updateById();
    }

    public static <I, M extends Message> Builder<I, M> newBuilder() {
        return new Builder<>();
    }

    @SuppressWarnings("ClassNameSameAsAncestorName" /* For simplicity. */)
    public static class Builder<I, R extends Message>
            extends WriteOneQuery.Builder<I, R, Builder<I, R>, UpdateOneQuery<I, R>> {

        @Override
        protected Builder<I, R> getThis() {
            return this;
        }

        @Override
        protected UpdateOneQuery<I, R> doBuild() {
            return new UpdateOneQuery<>(this);
        }
    }
}
