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

package io.spine.server.storage.jdbc;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.SQLException;

import static com.google.common.truth.Truth.assertThat;
import static io.spine.base.Identifier.newUuid;
import static io.spine.server.storage.jdbc.GivenDataSource.whichIsStoredInMemory;
import static org.junit.jupiter.api.Assertions.assertThrows;

@DisplayName("`ConnectionWrapper` should")
class ConnectionWrapperTest {

    private final DataSourceWrapper dataSource = whichIsStoredInMemory(newUuid());

    @Test
    @DisplayName("store and retrieve connection")
    void storeAndRetrieveConnection() {
        var connection = connection();
        var wrapper = ConnectionWrapper.wrap(connection);
        var stored = wrapper.get();
        assertThat(stored)
                .isSameInstanceAs(connection);
    }

    @Test
    @DisplayName("throw `DatabaseException` in case of `SQLException` on commit")
    void handleExceptionOnCommit() throws SQLException {
        var connection = connection();
        // Close the connection so it can't commit.
        connection.close();
        var wrapper = ConnectionWrapper.wrap(connection);
        assertThrows(DatabaseException.class, wrapper::commit);
    }

    @Test
    @DisplayName("throw `DatabaseException` in case of `SQLException` on rollback")
    void handleExceptionOnRollback() throws SQLException {
        var connection = connection();
        // Close the connection so the rollback is not available.
        connection.close();
        var wrapper = ConnectionWrapper.wrap(connection);
        assertThrows(DatabaseException.class, wrapper::rollback);
    }

    @Test
    @DisplayName("throw `DatabaseException` in case of `SQLException` on preparing statement")
    void handleExceptionOnPrepareStatement() throws SQLException {
        var connection = connection();
        // Close the connection so the statement cannot be prepared.
        connection.close();
        var wrapper = ConnectionWrapper.wrap(connection);
        assertThrows(DatabaseException.class,
                     () -> wrapper.prepareStatement("SOME SQL STATEMENT."));
    }

    private Connection connection() {
        var connection = dataSource.getConnection(false);
        return connection.get();
    }
}
