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

package io.spine.server.storage.jdbc.record

import io.kotest.matchers.collections.shouldContainExactly
import io.spine.base.Identifier
import io.spine.base.Identifier.newUuid
import io.spine.core.Event
import io.spine.core.EventId
import io.spine.grpc.StreamObservers.memoizingObserver
import io.spine.server.ContextSpec
import io.spine.server.event.EventStore
import io.spine.server.event.EventStreamQuery
import io.spine.server.storage.jdbc.JdbcStorageFactory
import io.spine.server.storage.jdbc.record.given.HistoryStorageTestEnv.h2Factory
import io.spine.test.storage.event.StgProjectCreated
import io.spine.test.storage.stgProjectId
import io.spine.testdata.Sample
import io.spine.testing.server.TestEventFactory
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

/**
 * Tests that the event stores of distinct Bounded Contexts served by one
 * [JdbcStorageFactory] land in distinct DB tables.
 *
 * Since core-jvm groups the storage of an event store by the Bounded Context,
 * the storages of the two contexts below arrive at the factory with
 * distinct groups, and each `read` observes only the events appended
 * to its own context.
 */
@DisplayName("`JdbcStorageFactory`, when serving distinct Bounded Contexts, should")
internal class EventLogIsolationSpec {

    private lateinit var factory: JdbcStorageFactory

    @BeforeEach
    fun setUpFactory() {
        factory = h2Factory()
    }

    @AfterEach
    fun closeFactory() {
        factory.close()
    }

    @Test
    fun `store the events of each context in its own table`() {
        val billing = factory.createEventStore(ContextSpec.singleTenant("Billing"))
        val shipping = factory.createEventStore(ContextSpec.singleTenant("Shipping"))

        val billingEvent = newEvent()
        val shippingEvent = newEvent()
        billing.append(billingEvent)
        shipping.append(shippingEvent)

        idsOf(billing) shouldContainExactly listOf(billingEvent.id)
        idsOf(shipping) shouldContainExactly listOf(shippingEvent.id)
    }

    /**
     * Reads the identifiers of all events stored in the given store.
     */
    private fun idsOf(store: EventStore): List<EventId> {
        val observer = memoizingObserver<Event>()
        store.read(EventStreamQuery.getDefaultInstance(), observer)
        return observer.responses().map { it.id }
    }

    private fun newEvent(): Event {
        val producer = stgProjectId {
            id = newUuid()
        }
        val eventFactory = TestEventFactory.newInstance(
            Identifier.pack(producer),
            EventLogIsolationSpec::class.java
        )
        return eventFactory.createEvent(Sample.messageOfType(StgProjectCreated::class.java))
    }
}
