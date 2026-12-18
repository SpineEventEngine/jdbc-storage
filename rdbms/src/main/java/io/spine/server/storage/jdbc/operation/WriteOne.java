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
import io.spine.server.storage.jdbc.query.InsertOneQuery;
import io.spine.server.storage.jdbc.query.UpdateOneQuery;
import io.spine.server.storage.jdbc.record.JdbcRecord;
import io.spine.server.storage.jdbc.record.RecordTable;

import static com.google.common.base.Preconditions.checkNotNull;

/**
 * Writes a single record to the database.
 *
 * <p>This is a generic version of the operation, which performs an additional {@code SELECT} lookup
 * before either executing an {@code UPDATE} query or an {@code INSERT} query.
 *
 * @param <I>
 *         the type of the identifiers of the stored records
 * @param <R>
 *         the type of the stored records
 */
public class WriteOne<I, R extends Message> extends Operation<I, R> {

    /**
     * Creates a new operation.
     *
     * @param table
     *         table to write the records to
     * @param dataSource
     *         the data source to use for connectivity
     */
    protected WriteOne(RecordTable<I, R> table, DataSourceWrapper dataSource) {
        super(table, dataSource);
    }

    /**
     * Stores the given record to the database.
     *
     * @param record
     *         a record to store
     */
    public void execute(JdbcRecord<I, R> record) {
        checkNotNull(record);
        if (containsRecord(record.id())) {
            newUpdate(record).execute();
        } else {
            newInsert(record).execute();
        }
    }

    /**
     * Checks if the table contains a record with the given ID.
     *
     * @param id
     *         an ID to check
     * @return {@code true} if there is a record with such an ID in the table,
     *         {@code false} otherwise
     */
    protected final boolean containsRecord(I id) {
        var query = newContainsQuery(id);
        boolean result = query.execute();
        return result;
    }

    protected final UpdateOneQuery<I, R> newUpdate(JdbcRecord<I, R> record) {
        UpdateOneQuery.Builder<I, R> builder = UpdateOneQuery.newBuilder();
        var query = builder.setTableSpec(table().spec())
                           .setDataSource(dataSource())
                           .setRecord(record)
                           .build();
        return query;
    }

    protected final InsertOneQuery<I, R> newInsert(JdbcRecord<I, R> record) {
        InsertOneQuery.Builder<I, R> builder = InsertOneQuery.newBuilder();
        var query = builder.setTableSpec(table().spec())
                           .setDataSource(dataSource())
                           .setRecord(record)
                           .build();
        return query;
    }

    protected ContainsQuery<I, R> newContainsQuery(I id) {
        ContainsQuery.Builder<I, R> builder = ContainsQuery.newBuilder();
        var query = builder.setId(id)
                           .setTableSpec(table().spec())
                           .setDataSource(dataSource())
                           .build();
        return query;
    }
}
