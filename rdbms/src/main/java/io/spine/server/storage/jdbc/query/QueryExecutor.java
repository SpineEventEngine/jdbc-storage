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

import io.spine.logging.Logger;
import io.spine.server.storage.jdbc.DataSourceWrapper;
import io.spine.server.storage.jdbc.DatabaseException;

import java.sql.SQLException;

import static java.lang.String.format;

/**
 * A helper class for execution of SQL queries.
 */
public final class QueryExecutor {

    private final DataSourceWrapper dataSource;
    private final Logger logger;

    public QueryExecutor(DataSourceWrapper dataSource, Logger logger) {
        this.dataSource = dataSource;
        this.logger = logger;
    }

    /**
     * Executes the given SQL query and ignores the result.
     */
    public void execute(String query) {
        try (var connection = dataSource.getConnection(true);
             var statement = connection.prepareStatement(query)
        ) {
            statement.execute();
        } catch (SQLException e) {
            logger.atError()
                  .withCause(e)
                  .log(() -> format("Error executing statement `%s`.", query));
            throw new DatabaseException(e);
        }
    }
}
