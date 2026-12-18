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
import io.spine.server.storage.jdbc.query.SelectMultipleByIds;
import io.spine.server.storage.jdbc.record.RecordTable;

import java.util.Iterator;

/**
 * Reads the data from a database table by provided record identifiers.
 *
 * @param <I>
 *         the type of the identifiers of the stored records
 * @param <R>
 *         the type of the stored records
 */
public class ReadManyByIds<I, R extends Message> extends Operation<I, R>  {

    @SuppressWarnings("WeakerAccess" /* Available to SPI users. */)
    public ReadManyByIds(RecordTable<I, R> table, DataSourceWrapper dataSource) {
        super(table, dataSource);
    }

    public Iterator<R> execute(Iterable<I> ids) {
        var query = newSelectMany(ids);
        var result = query.execute();
        return result;
    }

    private SelectMultipleByIds<I, R> newSelectMany(Iterable<I> ids) {
        SelectMultipleByIds.Builder<I, R> builder = SelectMultipleByIds.newBuilder();
        var query = builder.setTableSpec(table().spec())
                           .setDataSource(dataSource())
                           .setIds(ids)
                           .build();
        return query;
    }
}
