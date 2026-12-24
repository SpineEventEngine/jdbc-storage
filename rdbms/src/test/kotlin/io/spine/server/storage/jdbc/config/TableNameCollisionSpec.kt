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

package io.spine.server.storage.jdbc.config

import io.kotest.assertions.throwables.shouldThrow
import io.kotest.matchers.nulls.shouldNotBeNull
import io.kotest.matchers.string.shouldContain
import io.spine.base.Identifier.newUuid
import io.spine.core.BoundedContextNames.newName
import io.spine.core.Event
import io.spine.server.ContextSpec
import io.spine.server.storage.jdbc.GivenDataSource.whichIsStoredInMemory
import io.spine.server.storage.jdbc.JdbcStorageFactory
import io.spine.server.storage.jdbc.PredefinedMapping.H2_2_5
import io.spine.server.storage.jdbc.record.given.HistoryStorageTestEnv.h2Factory
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

/**
 * Tests that [TableSpecs] rejects distinct storages whose table names alias
 * after the replacement of the characters prohibited in table names.
 */
@DisplayName("`TableSpecs` should")
internal class TableNameCollisionSpec {

    @Test
    fun `reject two contexts whose names alias to one event table`() {
        h2Factory().use { factory ->
            factory.createEventStore(ContextSpec.singleTenant("Sales.EU"))

            val exception = shouldThrow<IllegalStateException> {
                factory.createEventStore(ContextSpec.singleTenant("Sales_EU"))
            }

            val message = exception.message.shouldNotBeNull()
            message shouldContain "Sales.EU"
            message shouldContain "Sales_EU"
            message shouldContain "Sales_EU_Event"
        }
    }

    @Test
    fun `tolerate the same storage resolving its table repeatedly`() {
        h2Factory().use { factory ->
            val context = ContextSpec.singleTenant("Billing")
            factory.createEventStore(context)
            factory.createEventStore(context)
        }
    }

    @Test
    fun `reject a custom name clashing with a derived one`() {
        val factory = JdbcStorageFactory.newBuilder()
            .setDataSource(whichIsStoredInMemory(newUuid()))
            .setTypeMapping(H2_2_5)
            .setTableName(newName("Billing"), Event::class.java, "Shipping_Event")
            .build()
        factory.use {
            it.createEventStore(ContextSpec.singleTenant("Shipping"))

            shouldThrow<IllegalStateException> {
                it.createEventStore(ContextSpec.singleTenant("Billing"))
            }
        }
    }

    @Test
    fun `reject two contexts whose names differ only in case`() {
        h2Factory().use { factory ->
            factory.createEventStore(ContextSpec.singleTenant("Billing"))

            // MySQL may run with a case-insensitive `lower_case_table_names`,
            // mapping the two names onto one table.
            shouldThrow<IllegalStateException> {
                factory.createEventStore(ContextSpec.singleTenant("billing"))
            }
        }
    }

    @Test
    fun `compare the names truncated to the strictest identifier limit`() {
        h2Factory().use { factory ->
            val prefix = "A".repeat(63)
            factory.createEventStore(ContextSpec.singleTenant(prefix + "One"))

            shouldThrow<IllegalStateException> {
                factory.createEventStore(ContextSpec.singleTenant(prefix + "Two"))
            }
        }
    }

    @Test
    fun `clip the compared names at a whole-character boundary`() {
        // A 62-byte prefix followed by a three-byte character crosses the 63-byte
        // limit mid-character. PostgreSQL clips such an identifier to the last
        // whole character — the bare prefix — so the two custom names below
        // denote one table there.
        val prefix = "A".repeat(62)
        val factory = JdbcStorageFactory.newBuilder()
            .setDataSource(whichIsStoredInMemory(newUuid()))
            .setTypeMapping(H2_2_5)
            .setTableName(newName("First"), Event::class.java, prefix + "€")
            .setTableName(newName("Second"), Event::class.java, prefix)
            .build()
        factory.use {
            it.createEventStore(ContextSpec.singleTenant("First"))

            shouldThrow<IllegalStateException> {
                it.createEventStore(ContextSpec.singleTenant("Second"))
            }
        }
    }
}
