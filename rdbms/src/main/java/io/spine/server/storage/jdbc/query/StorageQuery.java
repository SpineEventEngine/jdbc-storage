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
import io.spine.annotation.SPI;
import io.spine.server.storage.jdbc.record.JdbcTableSpec;
import io.spine.server.storage.jdbc.record.column.IdColumn;

/**
 * An interface for an SQL query.
 *
 * @param <I>
 *         the type of the record identifiers
 * @param <R>
 *         the type of the queried records
 */
@SPI
public interface StorageQuery<I, R extends Message> {

    /**
     * Returns the specification of the table, to which this query is directed.
     */
    JdbcTableSpec<I, R> tableSpec();

    /**
     * Obtains the ID column of the table this query is applied to.
     */
    default IdColumn<I> idColumn() {
        return tableSpec().idColumn();
    }
}
