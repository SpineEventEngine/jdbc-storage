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
import io.spine.server.storage.jdbc.query.DeleteRecordQuery;
import io.spine.server.storage.jdbc.record.RecordTable;

/**
 * Deletes a single record from the database by its identifier.
 *
 * @param <I>
 *         the type of the identifiers of the stored records
 * @param <R>
 *         the type of the stored records
 */
public class DeleteOne<I, R extends Message> extends Operation<I, R> {

    /**
     * Creates a new operation.
     *
     * @param table
     *         table to delete the record from
     * @param dataSource
     *         the data source to use for connectivity
     */
    protected DeleteOne(RecordTable<I, R> table, DataSourceWrapper dataSource) {
        super(table, dataSource);
    }

    /**
     * Deletes a record in the table corresponding to the given ID.
     *
     * @param id
     *         an ID to search by
     * @return {@code true} if the record was deleted successfully,
     *         {@code false} if the record was not found
     */
    public boolean execute(I id) {
        var query = deleteQuery(id);
        var rowsAffected = query.execute();
        return rowsAffected != 0;
    }

    private DeleteRecordQuery<I, R> deleteQuery(I id) {
        var query = DeleteRecordQuery.<I, R>newBuilder()
                .setTableSpec(table().spec())
                .setDataSource(dataSource())
                .setId(id)
                .build();
        return query;
    }
}
