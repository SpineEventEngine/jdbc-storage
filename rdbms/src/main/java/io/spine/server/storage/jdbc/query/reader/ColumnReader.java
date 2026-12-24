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

package io.spine.server.storage.jdbc.query.reader;

import io.spine.annotation.Internal;

import java.sql.ResultSet;
import java.sql.SQLException;

/**
 * A reader of the designated column value in the current row of the {@link ResultSet}.
 *
 * @param <R>
 *         the type of read operation result
 */
@Internal
public abstract class ColumnReader<R> {

    private final String columnName;

    /**
     * Creates a new {@code ColumnReader} for the specified column.
     *
     * @param columnName
     *         the name of the column to read
     */
    protected ColumnReader(String columnName) {
        this.columnName = columnName;
    }

    protected final String columnName() {
        return columnName;
    }

    /**
     * Reads the value of the designated column in the current row of the {@link ResultSet}.
     *
     * @param resultSet
     *         the result set to read the column value from
     * @return the read operation result
     * @throws SQLException
     *         if an error occurs during the read operation, e.g. the column doesn't exist or the
     *         {@code ResultSet} is closed
     */
    public abstract R readValue(ResultSet resultSet) throws SQLException;
}
