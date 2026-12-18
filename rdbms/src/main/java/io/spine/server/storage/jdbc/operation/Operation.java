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

package io.spine.server.storage.jdbc.operation;

import com.google.protobuf.Message;
import io.spine.server.storage.jdbc.DataSourceWrapper;
import io.spine.server.storage.jdbc.query.ContainsQuery;
import io.spine.server.storage.jdbc.record.RecordTable;

/**
 * An I/O operation performed over the DB table.
 *
 * @param <I>
 *         the type of the identifiers of the stored records
 * @param <R>
 *         the type of the stored records
 */
public abstract class Operation<I, R extends Message> {

    private final RecordTable<I, R> table;
    private final DataSourceWrapper dataSource;

    protected Operation(RecordTable<I, R> table,
                        DataSourceWrapper dataSource) {
        this.table = table;
        this.dataSource = dataSource;
    }

    /**
     * Returns the definition of the table over which this operation is executed.
     */
    protected final RecordTable<I, R> table() {
        return table;
    }

    /**
     * Returns the name of the table over which this operation is performed.
     */
    protected final String tableName() {
        return table().name();
    }

    /**
     * Returns the definition of the data source to use.
     */
    public final DataSourceWrapper dataSource() {
        return dataSource;
    }
}
