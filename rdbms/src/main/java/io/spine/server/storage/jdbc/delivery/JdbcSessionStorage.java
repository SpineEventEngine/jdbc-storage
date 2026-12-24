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

package io.spine.server.storage.jdbc.delivery;

import io.spine.server.ContextSpec;
import io.spine.server.delivery.ShardIndex;
import io.spine.server.delivery.ShardSessionRecord;
import io.spine.server.storage.RecordSpec;
import io.spine.server.storage.RecordWithColumns;
import io.spine.server.storage.jdbc.JdbcStorageFactory;
import io.spine.server.storage.jdbc.record.JdbcRecordStorage;

import java.util.Iterator;

/**
 * A JDBC-based storage for work session records.
 *
 * <p>This storage is always multitenant.
 *
 * <p>Stores all the records in a single table regardless of target entity type, shard, etc.
 */
public class JdbcSessionStorage extends JdbcRecordStorage<ShardIndex, ShardSessionRecord> {

    private static final RecordSpec<ShardIndex, ShardSessionRecord> spec = newRecordSpec();

    public JdbcSessionStorage(ContextSpec contextSpec, JdbcStorageFactory factory) {
        super(contextSpec, spec, factory);
    }

    private static RecordSpec<ShardIndex, ShardSessionRecord> newRecordSpec() {
        @SuppressWarnings("ConstantConditions") // Proto messages never return `null`s.
        var spec = new RecordSpec<>(
                ShardIndex.class,
                ShardSessionRecord.class,
                ShardSessionRecord::getIndex,
                SessionRecordColumn.definitions()
        );
        return spec;
    }

    @Override
    public void write(ShardIndex id, ShardSessionRecord record) {
        var withCols = RecordWithColumns.create(id, record, spec);
        writeRecord(withCols);
    }

    /**
     * {@inheritDoc}
     *
     * <p>This method is exposed to this package.
     */
    @Override
    protected Iterator<ShardSessionRecord> readAll() {
        return super.readAll();
    }
}
