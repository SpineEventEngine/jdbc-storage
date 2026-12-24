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
import io.spine.server.storage.jdbc.query.DeleteMultipleRecordsQuery;
import io.spine.server.storage.jdbc.record.RecordTable;

/**
 * Deletes several records by their identifiers.
 *
 * @param <I>
 *         the type of the record identifiers
 * @param <R>
 *         the type of the stored records
 */
public class DeleteManyByIds<I, R extends Message> extends Operation<I, R> {


    @SuppressWarnings("WeakerAccess" /* Available to SPI users. */)
    public DeleteManyByIds(RecordTable<I, R> table, DataSourceWrapper dataSource) {
        super(table, dataSource);
    }

    /**
     * Executes this operation.
     */
    public void execute(Iterable<I> ids) {
        var query = deleteBulk(ids);
        query.execute();
    }

    private DeleteMultipleRecordsQuery<I, R> deleteBulk(Iterable<I> ids) {
        var query = DeleteMultipleRecordsQuery.<I, R>newBuilder()
                .setTableSpec(table().spec())
                .setDataSource(dataSource())
                .setIds(ids)
                .build();
        return query;
    }
}
