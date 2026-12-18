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
import io.spine.server.storage.jdbc.query.TableIndexQuery;
import io.spine.server.storage.jdbc.record.RecordTable;

import java.util.Iterator;

/**
 * Reads the IDs of the database table.
 *
 * @param <I>
 *         the type of identifiers of the table records
 * @param <R>
 *         the type of the stored records
 */
public class FetchIndex<I, R extends Message> extends Operation<I, R> {

    public FetchIndex(RecordTable<I, R> table, DataSourceWrapper dataSource) {
        super(table, dataSource);
    }

    public Iterator<I> execute() {
        var query = TableIndexQuery.<I, R>newBuilder()
                .setTableSpec(table().spec())
                .setDataSource(dataSource())
                .build();
        var result = query.execute();
        return result;
    }
}
