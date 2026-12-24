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

import io.spine.logging.WithLogging;
import io.spine.server.storage.jdbc.DatabaseException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static io.spine.base.Identifier.newUuid;
import static io.spine.server.storage.jdbc.GivenDataSource.whichIsStoredInMemory;
import static org.junit.jupiter.api.Assertions.assertThrows;

@DisplayName("`QueryExecutor` should")
class QueryExecutorTest implements WithLogging {

    @Test
    @DisplayName("handle SQL exception on query execution")
    void handleExceptionOnExecution() {
        var dataSource = whichIsStoredInMemory(newUuid());
        var executor = new QueryExecutor(dataSource, logger());
        var erroneousQuery = "SELECT * FROM \"non-existent-table\"";

        assertThrows(DatabaseException.class, () -> executor.execute(erroneousQuery));
    }
}
