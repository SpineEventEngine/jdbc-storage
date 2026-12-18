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

package io.spine.server.storage.jdbc.query.given;

import com.google.protobuf.Timestamp;
import io.spine.server.storage.jdbc.JdbcStorageFactory;
import io.spine.server.storage.jdbc.PredefinedMapping;
import io.spine.server.storage.jdbc.given.table.TimestampByString;
import io.spine.server.storage.jdbc.query.DbIterator;
import io.spine.server.storage.jdbc.query.reader.ColumnReader;

import java.sql.ResultSet;
import java.sql.SQLException;

import static io.spine.base.Identifier.newUuid;
import static io.spine.server.storage.jdbc.GivenDataSource.whichIsStoredInMemory;
import static io.spine.server.storage.jdbc.PredefinedMapping.H2_2_5;

public final class DbIteratorTestEnv {

    /** Prevents instantiation of this utility class. */
    private DbIteratorTestEnv() {
    }

    public static DbIterator<?> emptyIterator() {
        var resultSet = emptyResultSet();
        var iterator = anIterator(resultSet);
        return iterator;
    }

    /**
     * An iterator that produces failure on every operation except {@link DbIterator#close()}, as
     * it's using a closed {@link ResultSet}.
     */
    public static DbIterator<?> faultyResultIterator() throws SQLException {
        var resultSet = closedResultSet();
        var iterator = anIterator(resultSet);
        return iterator;
    }

    public static DbIterator<?> sneakyResultIterator() {
        var resultSet = resultSetWithSingleResult();
        var iterator = throwingIterator(resultSet);
        return iterator;
    }

    public static DbIterator<?> nonEmptyIterator() {
        var resultSet = resultSetWithSingleResult();
        var iterator = anIterator(resultSet);
        return iterator;
    }

    private static ResultSet emptyResultSet() {
        var table = table();
        table.create();

        var resultSet = table.resultSet(newUuid());
        return resultSet;
    }

    private static ResultSet closedResultSet() throws SQLException {
        var table = table();
        table.create();

        var resultSet = table.resultSet(newUuid());
        resultSet.close();
        return resultSet;
    }

    private static ResultSet resultSetWithSingleResult() {
        var table = table();
        table.create();

        var timestamp = Timestamp
                .newBuilder()
                .setSeconds(142)
                .setNanos(15)
                .build();
        table.write(timestamp);

        var id = table.idOf(timestamp);
        var resultSet = table.resultSet(id);
        return resultSet;
    }

    private static TimestampByString table() {
        var factory = inMemoryFactory(H2_2_5);
        var table = new TimestampByString(factory);
        return table;
    }

    private static JdbcStorageFactory inMemoryFactory(PredefinedMapping typeMapping) {
        return JdbcStorageFactory.newBuilder()
                .setTypeMapping(typeMapping)
                .setDataSource(whichIsStoredInMemory(newUuid()))
                .build();
    }

    private static DbIterator<?> anIterator(ResultSet resultSet) {
        var identityReader = new ColumnReader<ResultSet>("") {
            @Override
            public ResultSet readValue(ResultSet resultSet) {
                return resultSet;
            }
        };
        var result = DbIterator.over(resultSet, identityReader);
        return result;
    }

    private static DbIterator<?> throwingIterator(ResultSet resultSet) {
        var throwingReader = new ColumnReader<ResultSet>("") {
            @Override
            public ResultSet readValue(ResultSet resultSet) throws SQLException {
                throw new SQLException("Read is not allowed; I'm sneaky");
            }
        };
        var result = DbIterator.over(resultSet, throwingReader);
        return result;
    }
}
