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

import com.zaxxer.hikari.HikariConfig;

import static com.google.common.base.Preconditions.checkNotNull;

/**
 * Produces the {@link HikariConfig} from the generic {@link DataSourceConfig}.
 */
final class HikariConfiguration {

    /** Prevents this utility class from instantiation. */
    private HikariConfiguration() {
    }

    static HikariConfig from(DataSourceConfig config) {
        checkNotNull(config);
        var result = new HikariConfig();

        /* Required fields */

        result.setDataSourceClassName(config.getDataSourceClassName());
        result.setJdbcUrl(config.getJdbcUrl());
        result.setUsername(config.getUsername());
        result.setPassword(config.getPassword());

        /* Optional fields */

        autoCommit(config, result);
        connectionTimeout(config, result);
        idleTimeout(config, result);
        maxLifetime(config, result);
        connectionTestQuery(config, result);
        maxPoolSize(config, result);
        poolName(config, result);

        return result;
    }

    private static void poolName(DataSourceConfig config, HikariConfig result) {
        var poolName = config.getPoolName();
        if (poolName != null) {
            result.setPoolName(poolName);
        }
    }

    private static void maxPoolSize(DataSourceConfig config, HikariConfig result) {
        var maxPoolSize = config.getMaxPoolSize();
        if (maxPoolSize != null) {
            result.setMaximumPoolSize(maxPoolSize);
        }
    }

    private static void connectionTestQuery(DataSourceConfig config, HikariConfig result) {
        var connectionTestQuery = config.getConnectionTestQuery();
        if (connectionTestQuery != null) {
            result.setConnectionTestQuery(connectionTestQuery);
        }
    }

    private static void maxLifetime(DataSourceConfig config, HikariConfig result) {
        var maxLifetime = config.getMaxLifetime();
        if (maxLifetime != null) {
            result.setMaxLifetime(maxLifetime);
        }
    }

    private static void idleTimeout(DataSourceConfig config, HikariConfig result) {
        var idleTimeout = config.getIdleTimeout();
        if (idleTimeout != null) {
            result.setIdleTimeout(idleTimeout);
        }
    }

    private static void connectionTimeout(DataSourceConfig config, HikariConfig result) {
        var connectionTimeout = config.getConnectionTimeout();
        if (connectionTimeout != null) {
            result.setConnectionTimeout(connectionTimeout);
        }
    }

    private static void autoCommit(DataSourceConfig config, HikariConfig result) {
        var autoCommit = config.getAutoCommit();
        if (autoCommit != null) {
            result.setAutoCommit(autoCommit);
        }
    }
}
