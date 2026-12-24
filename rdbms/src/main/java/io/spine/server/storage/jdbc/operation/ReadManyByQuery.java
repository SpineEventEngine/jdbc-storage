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
import io.spine.query.RecordQuery;
import io.spine.server.storage.jdbc.DataSourceWrapper;
import io.spine.server.storage.jdbc.query.SelectMessagesByQuery;
import io.spine.server.storage.jdbc.record.RecordTable;

import java.util.Iterator;

/**
 * Reads the data from a database table according to the specified {@link RecordQuery}.
 *
 * @param <I>
 *         the type of the identifiers of the stored records
 * @param <R>
 *         the type of the stored records
 */
public class ReadManyByQuery<I, R extends Message> extends Operation<I, R> {

    /**
     * Creates a new operation.
     *
     * @param table
     *         table to write the records to
     * @param dataSource
     *         the data source to use for connectivity
     */
    @SuppressWarnings("WeakerAccess" /* Available to SPI users. */)
    public ReadManyByQuery(RecordTable<I, R> table, DataSourceWrapper dataSource) {
        super(table, dataSource);
    }

    /**
     * Reads the records by the given query.
     */
    public Iterator<R> execute(RecordQuery<I, R> query) {
        SelectMessagesByQuery.Builder<I, R> builder = SelectMessagesByQuery.newBuilder();
        var sqlQuery = builder.setDataSource(dataSource())
                              .setTableSpec(table().spec())
                              .setQuery(query)
                              .build();
        var queryResult = sqlQuery.execute();
        return queryResult;
    }
}
