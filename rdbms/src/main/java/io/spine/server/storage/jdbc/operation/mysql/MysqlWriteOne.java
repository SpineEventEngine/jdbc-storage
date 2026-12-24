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

package io.spine.server.storage.jdbc.operation.mysql;

import com.google.protobuf.Message;
import io.spine.annotation.SPI;
import io.spine.server.storage.jdbc.DataSourceWrapper;
import io.spine.server.storage.jdbc.operation.WriteOne;
import io.spine.server.storage.jdbc.query.MySqlUpsertOneQuery;
import io.spine.server.storage.jdbc.record.JdbcRecord;
import io.spine.server.storage.jdbc.record.RecordTable;

/**
 * A MySQL-optimized operation for writing a single record into the database.
 *
 * <p>Updates the table row in case the record already exists, otherwise inserts a new record
 * into the table.
 *
 * @param <I>
 *         the type of the identifiers of the stored records
 * @param <R>
 *         the type of the stored records
 * @see MySqlUpsertOneQuery for more details on the SQL query executed
 */
@SPI
public class MysqlWriteOne<I, R extends Message> extends WriteOne<I, R> {

    /**
     * Creates a new operation.
     *
     * @param table
     *         a table to write into
     * @param dataSource
     *         data source to use
     */
    public MysqlWriteOne(RecordTable<I, R> table, DataSourceWrapper dataSource) {
        super(table, dataSource);
    }

    @Override
    public void execute(JdbcRecord<I, R> record) {
        MySqlUpsertOneQuery.Builder<I, R> builder = MySqlUpsertOneQuery.newBuilder();
        var query = builder.setTableSpec(table().spec())
                           .setDataSource(dataSource())
                           .setRecord(record)
                           .build();
        query.execute();
    }
}
