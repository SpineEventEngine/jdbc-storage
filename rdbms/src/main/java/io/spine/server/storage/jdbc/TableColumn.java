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

package io.spine.server.storage.jdbc;

import io.spine.annotation.Internal;
import io.spine.query.ColumnName;
import io.spine.server.storage.RecordWithColumns;
import io.spine.server.storage.jdbc.type.JdbcColumnMapping;
import org.jspecify.annotations.Nullable;

import static io.spine.util.Exceptions.newIllegalArgumentException;

/**
 * A representation of a table column in RDBMS.
 */
@Internal
public class TableColumn {

    private final String name;
    private final JdbcColumnMapping mapping;
    private final Class<?> type;

    public TableColumn(String name, Class<?> type, JdbcColumnMapping mapping) {
        this.name = name;
        this.type = type;
        this.mapping = mapping;
    }

    /**
     * The column name.
     */
    public String name() {
        return name;
    }

    /**
     * Returns the {@linkplain Type SQL type} of the column,
     * or {@code null} if the type is unknown at compile-time.
     */
    public @Nullable Type type() {
        return mapping.typeOf(type);
    }

    public @Nullable Object valueIn(RecordWithColumns<?, ?> record) {
        var columnName = ColumnName.of(name());
        if(!record.hasColumn(columnName)) {
            throw newIllegalArgumentException(
                    "Cannot find the column `%s` in record-with-columns of type `%s`.",
                    name(), record.record().getClass()
                    );
        }
        var result = record.columnValue(columnName, mapping);
        return result;
    }
}
