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

package io.spine.server.storage.jdbc.record.column;

import io.spine.server.storage.RecordWithColumns;
import io.spine.server.storage.jdbc.TableColumn;
import io.spine.server.storage.jdbc.Type;
import io.spine.server.storage.jdbc.record.RecordTable;
import io.spine.server.storage.jdbc.record.Serializer;
import io.spine.server.storage.jdbc.type.JdbcColumnMapping;
import org.jspecify.annotations.Nullable;

import static io.spine.server.storage.jdbc.Type.BYTE_ARRAY;
import static io.spine.server.storage.jdbc.record.Serializer.serialize;

/**
 * A column responsible for storing serialized message bytes.
 *
 * <p>This column is present in any {@link RecordTable
 * RecordTable} and serves for convenient record
 * {@link Serializer deserialization}.
 */
public final class BytesColumn extends TableColumn {

    private static final String NAME = "bytes";

    public BytesColumn(JdbcColumnMapping mapping) {
        super(NAME, byte[].class, mapping);
    }

    /**
     * Returns the name of this column.
     *
     * <p>This method is designed for those wishing to use the columns
     * of this type in SQL expressions.
     */
    public static String bytesColumnName() {
        return NAME;
    }

    /**
     * Returns the name of this column.
     */
    @Override
    public String name() {
        return NAME;
    }

    @Override
    public Type type() {
        return BYTE_ARRAY;
    }

    @Override
    public @Nullable Object valueIn(RecordWithColumns<?, ?> record) {
        return serialize(record.record());
    }
}
