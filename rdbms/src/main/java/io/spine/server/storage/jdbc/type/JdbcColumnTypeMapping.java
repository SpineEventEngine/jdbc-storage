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

package io.spine.server.storage.jdbc.type;

import io.spine.server.storage.ColumnTypeMapping;
import io.spine.server.storage.jdbc.Type;

/**
 * Type mapping of a single column,
 * which is also aware of the RDBMS type of the column.
 *
 * @param <T>
 *         the type of the original column values
 * @param <R>
 *         the type of the values to store in RDBMS
 */
public final class JdbcColumnTypeMapping<T, R> implements ColumnTypeMapping<T, R> {

    private final ColumnTypeMapping<T, R> mapping;
    private final Type type;

    @SuppressWarnings("WeakerAccess" /* Part of the public API. */)
    public JdbcColumnTypeMapping(ColumnTypeMapping<T, R> mapping, Type type) {
        this.mapping = mapping;
        this.type = type;
    }

    @Override
    public R apply(T t) {
        try {
            return mapping.apply(t);
        } catch (RuntimeException e) {
            throw new IllegalStateException("Error converting the column value.", e);
        }
    }

    /**
     * Returns the generic RDBMS-level column type to use
     * when storing this column's values.
     */
    @SuppressWarnings("WeakerAccess" /* Part of the public API. */)
    public Type storeAs() {
        return type;
    }
}
