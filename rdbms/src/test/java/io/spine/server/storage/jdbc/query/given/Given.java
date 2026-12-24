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

package io.spine.server.storage.jdbc.query.given;

import com.google.protobuf.Message;
import com.google.protobuf.StringValue;
import com.querydsl.sql.AbstractSQLQuery;
import io.spine.server.storage.RecordSpec;
import io.spine.server.storage.jdbc.query.AbstractQuery;
import io.spine.server.storage.jdbc.query.SelectMessageByIdQuery;
import io.spine.server.storage.jdbc.record.JdbcTableSpec;
import io.spine.server.storage.jdbc.record.TableNames;
import io.spine.server.storage.jdbc.type.JdbcColumnMapping;

public final class Given {

    /** Prevents instantiation of this utility class. */
    private Given() {
    }

    /**
     * Returns the new builder for the test {@link SelectMessageByIdQuery} implementation.
     */
    public static <I, R extends Message>
    ASelectMessageByIdQuery.Builder<I, R> selectMsgBuilder() {
        return new ASelectMessageByIdQuery.Builder<>();
    }

    /**
     * Returns a test-only table specification for a table storing {@link StringValue}s under
     * {@code String} IDs.
     */
    public static JdbcTableSpec<String, StringValue> tableSpec() {
        var recordSpec = new RecordSpec<>(String.class,
                                          StringValue.class,
                                          StringValue::getValue);
        return new JdbcTableSpec<>(TableNames.of(recordSpec.sourceType()),
                                   recordSpec, new JdbcColumnMapping());
    }

    /**
     * Returns the new builder for the test {@link AbstractQuery} implementation.
     */
    public static AStorageQuery.Builder storageQueryBuilder() {
        return new AStorageQuery.Builder();
    }

    public static final class ASelectMessageByIdQuery<I, R extends Message>
            extends SelectMessageByIdQuery<I, R> {

        private final AbstractSQLQuery<?, ?> query;

        private ASelectMessageByIdQuery(Builder<I, R> builder) {
            super(builder);
            this.query = builder.query;
        }

        @Override
        protected AbstractSQLQuery<?, ?> query() {
            return query;
        }

        public static class Builder<I, R extends Message>
                extends SelectMessageByIdQuery.Builder<I, R, Builder<I, R>,
                ASelectMessageByIdQuery<I, R>> {

            private AbstractSQLQuery<?, ?> query;

            public Builder<I, R> setQuery(AbstractSQLQuery<?, ?> query) {
                this.query = query;
                return this;
            }

            @Override
            protected ASelectMessageByIdQuery<I, R> doBuild() {
                return new ASelectMessageByIdQuery<>(this);
            }

            @Override
            protected Builder<I, R> getThis() {
                return this;
            }
        }
    }

    public static final class AStorageQuery extends AbstractQuery<String, StringValue> {

        private AStorageQuery(Builder builder) {
            super(builder);
        }

        public static class Builder
                extends AbstractQuery.Builder<String, StringValue, Builder, AStorageQuery> {

            @Override
            protected AStorageQuery doBuild() {
                return new AStorageQuery(this);
            }

            @Override
            protected Builder getThis() {
                return this;
            }
        }
    }
}
