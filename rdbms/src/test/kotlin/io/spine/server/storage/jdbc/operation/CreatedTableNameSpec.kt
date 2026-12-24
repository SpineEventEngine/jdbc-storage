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

package io.spine.server.storage.jdbc.operation

import io.kotest.matchers.collections.shouldContain
import io.kotest.matchers.collections.shouldNotContain
import io.spine.server.ContextSpec
import io.spine.server.storage.jdbc.JdbcStorageFactory
import io.spine.server.storage.jdbc.record.given.HistoryStorageTestEnv.h2Factory
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

/**
 * Pins the physical form of the created table names.
 *
 * An ordinary name — Latin letters, digits, and `_`, not a reserved word —
 * is emitted unquoted, so the engine folds it: H2 stores it in upper case,
 * PostgreSQL would store it in lower case. The migration guidance in
 * `docs/event-log-migration.md` relies on this contract: unquoted references
 * in user-run SQL fold the same way and match the stored names.
 */
@DisplayName("A table created for an ordinary name should")
internal class CreatedTableNameSpec {

    @Test
    fun `be stored under the engine-folded form of the name`() {
        h2Factory().use { factory ->
            factory.createEventStore(ContextSpec.singleTenant("Billing"))

            val names = tableNames(factory)

            names shouldContain "BILLING_EVENT"
            names shouldNotContain "Billing_Event"
        }
    }

    /**
     * Reads the names of all user tables via the JDBC metadata.
     */
    private fun tableNames(factory: JdbcStorageFactory): List<String> =
        factory.dataSource().getConnection(true).use { wrapper ->
            val tables = wrapper.get()
                .metaData
                .getTables(null, null, "%", arrayOf("TABLE", "BASE TABLE"))
            buildList {
                while (tables.next()) {
                    add(tables.getString("TABLE_NAME"))
                }
            }
        }
}
