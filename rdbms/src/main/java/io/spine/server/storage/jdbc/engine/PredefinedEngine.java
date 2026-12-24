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

package io.spine.server.storage.jdbc.engine;

import io.spine.server.storage.jdbc.DataSourceMetaData;
import io.spine.server.storage.jdbc.operation.Operation;

import java.util.Locale;

import static com.google.common.base.Preconditions.checkNotNull;

/**
 * The DB engines known to this library,
 * which make a difference in terms of providing specific {@link Operation} implementations.
 *
 * <p>This list isn't expected to be complete. However, it may get bigger as
 * the Spine routines are getting some known optimizations on other DB engines.
 */
public enum PredefinedEngine implements DetectedEngine {

    /**
     * MySQL of all versions.
     */
    MySQL,

    /**
     * Postgres of all versions.
     */
    Postgres,

    /**
     * None of the above.
     *
     * <p>Some default implementation of {@link Operation}s will be supplied.
     */
    Generic;

    /**
     * Detects the engine from the passed data source metadata.
     *
     * <p>Returns {@link #Generic Generic} if no other was detected.
     *
     * @implNote This implementation is inspired by {@link com.querydsl.sql.SQLTemplatesRegistry}.
     */
    public static PredefinedEngine from(DataSourceMetaData metaData) {
        checkNotNull(metaData);
        var productName = metaData.productName()
                                  .toLowerCase(Locale.getDefault());
        if (productName.contains("mysql")) {
            return MySQL;
        }
        if (productName.contains("postgresql")) {
            return Postgres;
        }
        return Generic;
    }

    /**
     * Returns a generic name for each of the predefined engines.
     *
     * <p>Version is not included.
     */
    @Override
    public String id() {
        return this.name();
    }
}
