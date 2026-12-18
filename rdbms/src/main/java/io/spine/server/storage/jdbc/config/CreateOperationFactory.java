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

package io.spine.server.storage.jdbc.config;

import io.spine.server.storage.jdbc.DataSourceWrapper;
import io.spine.server.storage.jdbc.TypeMapping;
import io.spine.server.storage.jdbc.operation.OperationFactory;

/**
 * A function that creates an instance of {@link OperationFactory}.
 *
 * @see io.spine.server.storage.jdbc.JdbcStorageFactory.Builder#useOperationFactory(CreateOperationFactory)
 */
@FunctionalInterface
public interface CreateOperationFactory {

    /**
     * Creates a new factory on top of the passed data source and type mapping.
     */
    OperationFactory apply(DataSourceWrapper dataSource, TypeMapping mapping);
}
