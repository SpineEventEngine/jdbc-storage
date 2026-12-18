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

import io.spine.annotation.Internal;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;

/**
 * The wrapper for {@link Connection} instances.
 */
@Internal
public final class ConnectionWrapper implements AutoCloseable {

    private final Connection connection;

    /**
     * Creates a new instance wrapping the {@code connection}.
     *
     * @param connection the connection to wrap
     */
    static ConnectionWrapper wrap(Connection connection) {
        return new ConnectionWrapper(connection);
    }

    private ConnectionWrapper(Connection connection) {
        this.connection = connection;
    }

    /** Returns the wrapped connection object. */
    public Connection get() {
        return connection;
    }

    /**
     * Wraps {@link Connection#prepareStatement(String)} method.
     *
     * @throws DatabaseException
     *         if SQLException occurs
     */
    public PreparedStatement prepareStatement(String sql) {
        try {
            @SuppressWarnings("JDBCPrepareStatementWithNonConstantString")
            // Preparing a statement provided by a StorageQuery.
            var statement = connection.prepareStatement(sql);
            return statement;
        } catch (SQLException e) {
            throw new DatabaseException("Error executing statement " + sql, e);
        }
    }

    /**
     * Wraps {@link Connection#commit()} method.
     *
     * @throws DatabaseException
     *         if SQLException occurs
     */
    public void commit() {
        try {
            connection.commit();
        } catch (SQLException e) {
            throw new DatabaseException(e);
        }
    }

    /**
     * Wraps {@link Connection#rollback()} method.
     *
     * @throws DatabaseException
     *         if SQLException occurs
     */
    public void rollback() {
        try {
            connection.rollback();
        } catch (SQLException e) {
            throw new DatabaseException(e);
        }
    }

    /**
     * Wraps {@link Connection#close()} method.
     *
     * @throws DatabaseException
     *         if SQLException occurs
     */
    @Override
    public void close() {
        try {
            connection.close();
        } catch (SQLException e) {
            throw new DatabaseException(e);
        }
    }
}
