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

import com.google.common.collect.ImmutableList;
import com.google.protobuf.Message;
import io.spine.server.storage.jdbc.DataSourceWrapper;
import io.spine.server.storage.jdbc.query.InsertMultipleQuery;
import io.spine.server.storage.jdbc.query.UpdateMultipleQuery;
import io.spine.server.storage.jdbc.record.JdbcRecord;
import io.spine.server.storage.jdbc.record.RecordTable;

import java.util.Collection;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Streams.stream;
import static java.util.stream.Collectors.toList;

/**
 * Writes several records to the database in a bulk.
 *
 * <p>This is a generic version of the operation, which performs
 * an additional {@code SELECT} lookup before either
 * executing an {@code UPDATE} query,
 * or an {@code INSERT} query.
 *
 * @param <I>
 *         the type of the identifiers of the stored records
 * @param <R>
 *         the type of the stored records
 */
public class WriteBulk<I, R extends Message> extends Operation<I, R> {

    private final OperationFactory operations;

    /**
     * Creates a new operation.
     *
     * @param table
     *         table to write the records to
     * @param dataSource
     *         the data source to use for connectivity
     * @param operations
     *         the factory to instantiate auxiliary operations
     */
    @SuppressWarnings("WeakerAccess" /* Available to SPI users. */)
    public WriteBulk(RecordTable<I, R> table,
                     DataSourceWrapper dataSource,
                     OperationFactory operations) {
        super(table, dataSource);
        this.operations = operations;
    }

    /**
     * Executes this operation.
     */
    public void execute(Iterable<JdbcRecord<I, R>> records) {
        var existingIds = existingIds(records);

        var existingRecords =
                stream(records)
                        .filter(record -> existingIds.contains(record.id()))
                        .collect(toImmutableList());
        var newRecords =
                stream(records)
                        .filter(record -> !existingIds.contains(record.id()))
                        .collect(toImmutableList());

        updateAll(existingRecords);
        insertAll(newRecords);
    }

    private Collection<I> existingIds(Iterable<JdbcRecord<I, R>> records) {
        var ids = stream(records)
                .map(JdbcRecord::id)
                .collect(toList());

        var existingRecords = operations.readManyByIds(table())
                                        .execute(ids);
        var existingIds = stream(existingRecords)
                .map(record -> table().spec()
                                      .idFromRecord(record))
                .collect(toList());
        return existingIds;
    }

    private void insertAll(ImmutableList<JdbcRecord<I, R>> records) {
        var query = newBulkInsert(records);
        query.execute();
    }

    private void updateAll(ImmutableList<JdbcRecord<I, R>> records) {
        var query = newBulkUpdate(records);
        query.execute();
    }

    private InsertMultipleQuery<I, R>
    newBulkInsert(ImmutableList<JdbcRecord<I, R>> records) {
        InsertMultipleQuery.Builder<I, R> builder = InsertMultipleQuery.newBuilder();
        var query = builder.setTableSpec(table().spec())
                           .setDataSource(dataSource())
                           .setTableSpec(table().spec())
                           .setRecords(records)
                           .build();
        return query;
    }

    private UpdateMultipleQuery<I, R>
    newBulkUpdate(ImmutableList<JdbcRecord<I, R>> records) {
        UpdateMultipleQuery.Builder<I, R> builder = UpdateMultipleQuery.newBuilder();
        var query = builder.setTableSpec(table().spec())
                           .setDataSource(dataSource())
                           .setRecords(records)
                           .build();
        return query;
    }
}
