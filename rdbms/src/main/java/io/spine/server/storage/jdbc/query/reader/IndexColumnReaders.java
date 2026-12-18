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

package io.spine.server.storage.jdbc.query.reader;

import com.google.common.primitives.Primitives;
import com.google.protobuf.Message;

import static io.spine.util.Exceptions.newIllegalArgumentException;

/**
 * A helper class that allows distinguishing between the different {@link ColumnReader} types for
 * the different ID columns.
 */
final class IndexColumnReaders {

    /** Prevents instantiation of this utility class. */
    private IndexColumnReaders() {
    }

    /**
     * Creates a new iterator for the column storing entity IDs.
     *
     * @param columnName
     *         the name of the ID column
     * @param idType
     *         the type of the IDs stored in the column
     * @param <I>
     *         the compile-time type of the IDs
     * @return a new instance of the {@code ColumnReader}
     */
    @SuppressWarnings({"unchecked", "rawtypes" /* Logically checked by if statements. */,
            "IfStatementWithTooManyBranches" /* Required to distinguish reader types. */})
    static <I> ColumnReader<I> create(String columnName, Class<I> idType) {
        var wrapper = Primitives.wrap(idType);
        if (String.class.equals(idType)) {
            return (ColumnReader<I>) new StringColumnReader(columnName);
        } else if (Integer.class == wrapper) {
            return (ColumnReader<I>) new IntegerColumnReader(columnName);
        } else if (Long.class == wrapper) {
            return (ColumnReader<I>) new LongColumnReader(columnName);
        } else if (Message.class.isAssignableFrom(idType)) {
            return new MessageColumnReader(columnName, idType);
        } else {
            throw newIllegalArgumentException("ID type '%s' is not supported.", idType);
        }
    }
}
