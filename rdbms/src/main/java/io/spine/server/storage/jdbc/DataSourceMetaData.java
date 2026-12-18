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

import java.sql.DatabaseMetaData;
import java.sql.SQLException;

/**
 * A metadata of the {@linkplain javax.sql.DataSource data source}.
 */
@Internal
public interface DataSourceMetaData {

    /**
     * Obtains the database product name.
     */
    String productName();

    /**
     * Obtains the database major version number.
     */
    int majorVersion();

    /**
     * Obtains the database minor version number.
     */
    int minorVersion();

    /**
     * Wraps a given database {@linkplain DatabaseMetaData metadata}.
     *
     * @throws DatabaseException
     *         in case something went wrong when interacting with database
     */
    static DataSourceMetaData of(DatabaseMetaData metaData) throws DatabaseException {
        try {
            var productName = metaData.getDatabaseProductName();
            var majorVersion = metaData.getDatabaseMajorVersion();
            var minorVersion = metaData.getDatabaseMinorVersion();

            return new DataSourceMetaData() {
                @Override
                public String productName() {
                    return productName;
                }

                @Override
                public int majorVersion() {
                    return majorVersion;
                }

                @Override
                public int minorVersion() {
                    return minorVersion;
                }
            };
        } catch (SQLException e) {
            throw new DatabaseException(e);
        }
    }
}
