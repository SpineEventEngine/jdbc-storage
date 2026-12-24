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

import io.spine.server.storage.jdbc.DataSourceWrapper;
import io.spine.server.storage.jdbc.query.AbstractQuery.TransactionHandler;
import io.spine.server.storage.jdbc.query.given.Given.AStorageQuery;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;

import static com.google.common.truth.Truth.assertThat;
import static io.spine.base.Identifier.newUuid;
import static io.spine.server.storage.jdbc.GivenDataSource.whichIsStoredInMemory;
import static io.spine.server.storage.jdbc.query.given.Given.storageQueryBuilder;
import static io.spine.server.storage.jdbc.query.given.Given.tableSpec;
import static java.sql.ResultSet.HOLD_CURSORS_OVER_COMMIT;

@DisplayName("`AbstractQuery` should")
class AbstractQueryTest {

    private final DataSourceWrapper dataSource = whichIsStoredInMemory(newUuid());
    private final AStorageQuery query = storageQueryBuilder().setTableSpec(tableSpec())
                                                             .setDataSource(dataSource)
                                                             .build();

    /**
     * A commit is executed after a query execution, but a {@code ResultSet} should be used after
     * this; hence the result set should not be closed. This test verifies that the correct
     * holdability was set, assuming that the JDBC implementation does the rest correctly.
     */
    @Test
    @DisplayName("set `HOLD_CURSORS_OVER_COMMIT` for connection")
    void holdCursorsOverCommit() throws SQLException {
        var connection = query.factory()
                              .getConnection();

        assertThat(connection.getHoldability())
                .isEqualTo(HOLD_CURSORS_OVER_COMMIT);
    }

    @Test
    @DisplayName("specify a `TransactionHandler` as one of the transaction listeners")
    void injectTransactionHandler() {
        var configuration = query.factory()
                                 .getConfiguration();
        var listeners = configuration.getListeners();
        assertThat(listeners.getListeners())
                .contains(TransactionHandler.INSTANCE);
    }

    @Test
    @DisplayName("be able to provide a MySQL-specific query factory")
    void returnMySqlSpecificFactory() {
        var factory = query.mySqlFactory();
        assertThat(factory).isNotNull();
    }
}
