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

/**
 * A query that makes changes in a data source.
 *
 * @param <I>
 *         the type of the record identifiers
 * @param <R>
 *         the type of the queried records
 */
public abstract class ModifyQuery<I, R extends Message> extends AbstractQuery<I, R> {

    @SuppressWarnings("WeakerAccess" /* Available to SPI users. */)
    protected ModifyQuery(
            Builder<I, R, ? extends Builder<I, R, ?, ?>, ? extends StorageQuery<I, R>> builder) {
        super(builder);
    }

    /**
     * Executes a query that modifies the underlying table, and returns
     * the number of affected rows.
     *
     * @return the number of affected rows
     */
    @CanIgnoreReturnValue
    public abstract long execute();
}
