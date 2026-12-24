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

import com.querydsl.sql.SQLTemplates;
import com.querydsl.sql.SQLTemplatesRegistry;
import io.spine.annotation.Internal;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;

/**
 * Wrapper for {@link DataSource} instances.
 */
@Internal
public interface DataSourceWrapper extends AutoCloseable {

    /**
     * Retrieves a wrapped connection with the given auto commit mode.
     *
     * @throws DatabaseException
     *         if an error occurs during an interaction with the DB
     * @throws IllegalStateException
     *         if the data source is closed
     * @see Connection#setAutoCommit(boolean)
     */
    ConnectionWrapper getConnection(boolean autoCommit) throws DatabaseException;

    /**
     * Obtains the metadata of the wrapped {@link DataSource}.
     *
     * @throws DatabaseException
     *         if an error occurs during an interaction with the DB
     * @throws IllegalStateException
     *         if the data source is closed
     */
    DataSourceMetaData metaData() throws DatabaseException;

    /**
     * Obtains {@linkplain SQLTemplates templates} for the JDBC dialect.
     *
     * @return templates for a particular JDBC implementation
     */
    default SQLTemplates templates() {
        try (var connection = getConnection(true)) {
            var metaData = connection.get()
                                     .getMetaData();
            var templatesRegistry = new SQLTemplatesRegistry();
            return templatesRegistry.getTemplates(metaData);
        } catch (SQLException e) {
            throw new DatabaseException(e);
        }
    }

    /**
     * Closes the wrapped {@link DataSource}.
     *
     * <p>Overridden from {@link AutoCloseable} to get rid of thrown exception type.
     *
     * @throws DatabaseException
     *         if an error occurs during an interaction with the DB
     * @throws IllegalStateException
     *         if the data source is closed
     */
    @Override
    void close();

    /**
     * Returns {@code true} if the data source is closed, {@code false} otherwise.
     */
    boolean isClosed();

    /** Wraps a {@link DataSource} implementation. */
    static DataSourceWrapper wrap(DataSource dataSource) {
        return new DefaultDataSourceWrapper(dataSource);
    }
}
