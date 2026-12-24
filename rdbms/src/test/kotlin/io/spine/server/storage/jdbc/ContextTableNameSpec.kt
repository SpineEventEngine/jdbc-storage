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

import io.kotest.matchers.shouldBe
import io.spine.base.Identifier.newUuid
import io.spine.core.BoundedContextNames.newName
import io.spine.core.Event
import io.spine.core.EventId
import io.spine.server.storage.RecordSpec
import io.spine.server.storage.StorageGroup
import io.spine.server.storage.jdbc.GivenDataSource.whichIsStoredInMemory
import io.spine.server.storage.jdbc.PredefinedMapping.H2_2_5
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

/**
 * Tests the custom naming of the event table of a Bounded Context via
 * `JdbcStorageFactory.Builder.setTableName(BoundedContextName, Class, String)`.
 */
@DisplayName("`JdbcStorageFactory` should")
internal class ContextTableNameSpec {

    @Test
    fun `honor the custom name of a context-grouped event table`() {
        val factory = newFactory {
            it.setTableName(newName("Billing"), Event::class.java, "billing_events")
        }
        factory.use {
            val spec = it.tableSpecFor(eventSpec(), StorageGroup.of(newName("Billing")))
            spec.tableName() shouldBe "billing_events"
        }
    }

    @Test
    fun `not apply a single-type custom name to the event table of a context`() {
        val factory = newFactory {
            it.setTableName(Event::class.java, "all_events")
        }
        factory.use {
            val spec = it.tableSpecFor(eventSpec(), StorageGroup.of(newName("Billing")))
            spec.tableName() shouldBe "Billing_Event"
        }
    }

    private fun newFactory(
        configure: (JdbcStorageFactory.Builder) -> Unit
    ): JdbcStorageFactory {
        val builder = JdbcStorageFactory.newBuilder()
            .setDataSource(whichIsStoredInMemory(newUuid()))
            .setTypeMapping(H2_2_5)
        configure(builder)
        return builder.build()
    }

    /**
     * Composes a record specification equal in identity to the one used by
     * the event store: `Event` records under `EventId` identifiers.
     */
    private fun eventSpec(): RecordSpec<EventId, Event> =
        RecordSpec(EventId::class.java, Event::class.java) { event ->
            requireNotNull(event.id)
        }
}
