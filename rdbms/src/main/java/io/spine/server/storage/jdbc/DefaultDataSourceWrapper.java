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
import io.spine.logging.WithLogging;

import javax.sql.DataSource;
import java.sql.SQLException;

import static com.google.common.base.Preconditions.checkState;
import static java.lang.String.format;

/**
 * A default implementation of the {@link DataSourceWrapper}.
 */
final class DefaultDataSourceWrapper implements DataSourceWrapper, WithLogging {

    private final DataSource dataSource;
    private final SQLTemplates templates;
    private boolean isClosed;

    DefaultDataSourceWrapper(DataSource dataSource) {
        this.dataSource = dataSource;
        this.templates = DataSourceWrapper.super.templates();
    }

    @Override
    public ConnectionWrapper getConnection(boolean autoCommit) {
        checkNotClosed();
        try {
            var connection = dataSource.getConnection();
            connection.setAutoCommit(autoCommit);
            var wrapper = ConnectionWrapper.wrap(connection);
            return wrapper;
        } catch (SQLException e) {
            logger().atError()
                    .withCause(e)
                    .log(() -> "Failed to obtain a connection.");
            throw new DatabaseException(e);
        }
    }

    @Override
    public DataSourceMetaData metaData() {
        checkNotClosed();
        try (final var connection = getConnection(true)) {
            var metaData = connection.get()
                                     .getMetaData();
            return DataSourceMetaData.of(metaData);
        } catch (SQLException e) {
            throw new DatabaseException(e);
        }
    }

    @Override
    public SQLTemplates templates() {
        return templates;
    }

    /**
     * {@inheritDoc}
     *
     * <p>Closes wrapped {@link DataSource} implementation if it implements {@link AutoCloseable}.
     *
     * <p>Otherwise a warning is logged.
     */
    @Override
    public void close() {
        checkNotClosed();
        isClosed = true;
        if (dataSource instanceof AutoCloseable autoCloseable) {
            try {
                autoCloseable.close();
            } catch (Exception e) {
                logger().atError()
                        .withCause(e)
                        .log(() -> "Error occurred while closing DataSource.");
                throw new DatabaseException(e);
            }
            return;
        }
        var dataSourceCls = dataSource.getClass();
        logger().atWarning()
                .log(() -> format("Close method is not implemented in `%s`.",
                                  dataSourceCls.getCanonicalName()));
    }

    @Override
    public boolean isClosed() {
        return isClosed;
    }

    private void checkNotClosed() {
        checkState(!isClosed(), "The data source is closed.");
    }
}
