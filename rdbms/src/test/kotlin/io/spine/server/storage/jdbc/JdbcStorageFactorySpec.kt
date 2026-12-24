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

package io.spine.server.storage.jdbc

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import io.kotest.matchers.shouldBe
import io.spine.base.Identifier.newUuid
import io.spine.server.ContextSpec
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

/**
 * Supplements the Java-based [JdbcStorageFactoryTest] with the configuration
 * path taking a plain JDBC [javax.sql.DataSource] — the entry point shown
 * in `docs/configuration.md`.
 */
@DisplayName("`JdbcStorageFactory` should")
internal class JdbcStorageFactorySpec {

    @Test
    fun `accept a plain JDBC data source and report its openness`() {
        val config = HikariConfig()
        config.jdbcUrl = "jdbc:h2:mem:${newUuid()}"
        val factory = JdbcStorageFactory.newBuilder()
            .setDataSource(HikariDataSource(config))
            .setTypeMapping(PredefinedMapping.H2_2_5)
            .build()

        factory.isOpen shouldBe true
        factory.createEventStore(ContextSpec.singleTenant("Billing"))
        factory.close()

        factory.isOpen shouldBe false
    }
}
