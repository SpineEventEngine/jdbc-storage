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

package io.spine.server.storage.jdbc.query;

import com.google.protobuf.Timestamp;
import com.querydsl.sql.AbstractSQLQuery;
import io.spine.server.storage.jdbc.DataSourceWrapper;
import io.spine.server.storage.jdbc.DatabaseException;
import io.spine.server.storage.jdbc.JdbcStorageFactory;
import io.spine.server.storage.jdbc.given.table.TimestampByString;
import io.spine.server.storage.jdbc.query.given.Given.ASelectMessageByIdQuery;
import io.spine.testing.logging.mute.MuteLogging;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;

import static com.google.common.truth.Truth.assertThat;
import static io.spine.base.Identifier.newUuid;
import static io.spine.server.storage.jdbc.GivenDataSource.whichIsStoredInMemory;
import static io.spine.server.storage.jdbc.GivenDataSource.whichIsThrowingByCommand;
import static io.spine.server.storage.jdbc.PredefinedMapping.H2_2_5;
import static io.spine.server.storage.jdbc.query.given.Given.selectMsgBuilder;
import static org.junit.jupiter.api.Assertions.assertThrows;

@DisplayName("`SelectMessageByIdQuery` should")
class SelectMessageByIdQueryTest {

    private final ASelectMessageByIdQuery.Builder<String, Timestamp> builder = selectMsgBuilder();

    @SuppressWarnings("CheckReturnValue") // Run method to close result set.
    @Test
    @DisplayName("close result set")
    void closeResultSet() throws SQLException {
        var dataSource = whichIsStoredInMemory(newUuid());
        var table = table(dataSource);
        var timestamp = timestamp();
        table.write(timestamp);

        var id = table.idOf(timestamp);
        var underlyingQuery = table.composeSelectTimestampById(id)
                                   .query();
        var query = query(dataSource, table, underlyingQuery);

        var results = underlyingQuery.getResults();
        var ignored = query.execute();
        assertThat(results.isClosed())
                .isTrue();
    }

    @Test
    @MuteLogging
    @DisplayName("handle SQL exception")
    void handleSqlException() {
        var underlyingDataSource = whichIsThrowingByCommand(newUuid());
        var dataSource = DataSourceWrapper.wrap(underlyingDataSource);
        var table = table(dataSource);
        var timestamp = timestamp();
        table.write(timestamp);

        var id = table.idOf(timestamp);
        var underlyingQuery = table.composeSelectTimestampById(id)
                                   .query();
        var query = query(dataSource, table, underlyingQuery);

        underlyingDataSource.setThrowOnGetConnection(true);
        assertThrows(DatabaseException.class, query::execute);
    }

    @Test
    @DisplayName("return `null` on deserialization if value is not present")
    void returnNullForValueNotPresent() {
        var dataSource = whichIsStoredInMemory(newUuid());
        var table = table(dataSource);
        var timestamp = Timestamp.getDefaultInstance();

        var id = table.idOf(timestamp);
        var underlyingQuery = table.composeSelectTimestampById(id)
                                   .query();
        var query = query(dataSource, table, underlyingQuery);

        var message = query.execute();
        assertThat(message)
                .isNull();
    }

    private ASelectMessageByIdQuery<String, Timestamp>
    query(DataSourceWrapper dataSource,
          TimestampByString table,
          AbstractSQLQuery<Object, ?> underlyingQuery) {
        var query = builder.setTableSpec(table.spec())
                           .setQuery(underlyingQuery)
                           .setDataSource(dataSource)
                           .setId(newUuid())
                           .build();
        return query;
    }

    private static TimestampByString table(DataSourceWrapper dataSource) {
        var factory = JdbcStorageFactory.newBuilder()
                .setDataSource(dataSource)
                .setTypeMapping(H2_2_5)
                .build();
        var table = new TimestampByString(factory);
        table.create();
        return table;
    }

    private static Timestamp timestamp() {
        var timestamp = Timestamp.newBuilder()
                .setSeconds(42)
                .setNanos(15)
                .build();
        return timestamp;
    }
}
