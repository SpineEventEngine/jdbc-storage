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

import com.google.protobuf.Message
import com.google.protobuf.Timestamp
import com.google.protobuf.util.Durations
import com.google.protobuf.util.Timestamps
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.matchers.collections.shouldContainExactly
import io.kotest.matchers.shouldBe
import io.kotest.matchers.types.shouldBeSameInstanceAs
import io.kotest.matchers.types.shouldBeTypeOf
import io.spine.base.Identifier
import io.spine.base.Time.currentTime
import io.spine.core.Event
import io.spine.core.TenantId
import io.spine.core.copy
import io.spine.grpc.MemoizingObserver
import io.spine.server.delivery.CatchUp
import io.spine.server.delivery.CatchUpId
import io.spine.server.delivery.InboxMessage
import io.spine.server.delivery.ShardIndex
import io.spine.server.delivery.ShardSessionRecord
import io.spine.server.event.EventStore
import io.spine.server.event.eventStreamQuery
import io.spine.server.storage.RecordSpec
import io.spine.server.storage.StorageGroup
import io.spine.server.storage.given.GivenStorageProject
import io.spine.server.storage.jdbc.GivenDataSource.whichIsStoredInMemory
import io.spine.server.storage.jdbc.JdbcStorageFactory
import io.spine.server.storage.jdbc.PredefinedMapping.H2_2_5
import io.spine.server.storage.jdbc.given.JdbcStorageFactoryTestEnv.StgProjectAggregate
import io.spine.server.storage.jdbc.given.JdbcStorageFactoryTestEnv.TestColumnMapping
import io.spine.server.storage.jdbc.given.JdbcStorageFactoryTestEnv.inboxMessageSpec
import io.spine.server.storage.jdbc.record.JdbcTableSpec
import io.spine.server.storage.jdbc.record.given.HistoryStorageTestEnv.context
import io.spine.server.storage.jdbc.record.given.HistoryStorageTestEnv.journalSpec
import io.spine.server.storage.jdbc.record.given.HistoryStorageTestEnv.stateHistorySpec
import io.spine.server.storage.jdbc.type.JdbcColumnMapping
import io.spine.server.tenant.Tenant
import io.spine.test.storage.StgProject
import io.spine.test.storage.event.StgProjectCreated
import io.spine.test.storage.stgProjectId
import io.spine.testdata.Sample
import io.spine.testing.UtilityClassTest
import io.spine.testing.server.TestEventFactory
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Nested
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource

@DisplayName("`FrameworkRecords` should")
internal class FrameworkRecordsSpec :
    UtilityClassTest<FrameworkRecords>(FrameworkRecords::class.java) {

    /**
     * The factory-wide mapping of the application, which stores every value as the same
     * string.
     *
     * If it reached the records of the framework, they could not be told apart.
     */
    private val appMapping = TestColumnMapping()

    private val factory = JdbcStorageFactory.newBuilder()
        .setDataSource(whichIsStoredInMemory(Identifier.newUuid()))
        .setTypeMapping(H2_2_5)
        .setColumnMapping(appMapping)
        .build()

    @AfterEach
    fun closeFactory() {
        factory.close()
    }

    @Nested inner class
    `tell that the framework stores for its own needs` {

        @Test
        fun `the events`() {
            FrameworkRecords.includes(journalSpec()) shouldBe true
        }

        @Test
        fun `the inbox messages`() {
            FrameworkRecords.includes(inboxMessageSpec()) shouldBe true
        }

        @Test
        fun `the catch-up processes`() {
            FrameworkRecords.includes(catchUpSpec()) shouldBe true
        }

        @Test
        fun `the sessions of the delivery shards`() {
            FrameworkRecords.includes(sessionSpec()) shouldBe true
        }

        @Test
        fun `the tenants`() {
            FrameworkRecords.includes(tenantSpec()) shouldBe true
        }

        @Test
        fun `the state history of entities, by the type of its identifiers`() {
            FrameworkRecords.includes(stateHistorySpec()) shouldBe true
        }

        @Test
        fun `not the records of the application`() {
            FrameworkRecords.includes(GivenStorageProject.messageSpec()) shouldBe false
        }
    }

    @Nested inner class
    `ignore the column mapping of the application for` {

        private val projectGroup = StorageGroup.of(StgProjectAggregate::class.java)

        @Test
        fun `the event history of entities`() {
            factory.tableSpecFor(journalSpec(), projectGroup).shouldUseDefaultMapping()
        }

        @Test
        fun `the state history of entities`() {
            factory.tableSpecFor(stateHistorySpec(), projectGroup).shouldUseDefaultMapping()
        }

        @Test
        fun `the inbox messages`() {
            factory.tableSpecFor(inboxMessageSpec()).shouldUseDefaultMapping()
        }

        @Test
        fun `the catch-up processes`() {
            factory.tableSpecFor(catchUpSpec()).shouldUseDefaultMapping()
        }

        @Test
        fun `the tenants`() {
            factory.tableSpecFor(tenantSpec()).shouldUseDefaultMapping()
        }

        @Test
        fun `the sessions of the delivery shards`() {
            factory.createSessionStorage(context())
                .table()
                .spec()
                .shouldUseDefaultMapping()
        }
    }

    @Test
    fun `apply the column mapping of the application to its records`() {
        factory.tableSpecFor(GivenStorageProject.messageSpec())
            .columnMapping() shouldBeSameInstanceAs appMapping
    }

    @ParameterizedTest
    @ValueSource(
        classes = [
            Event::class,
            InboxMessage::class,
            CatchUp::class,
            ShardSessionRecord::class,
            Tenant::class
        ]
    )
    fun `not allow to customize the column mapping of framework records`(type: Class<*>) {
        val recordType = type.asSubclass(Message::class.java)
        shouldThrow<IllegalArgumentException> {
            JdbcStorageFactory.newBuilder()
                .setCustomMapping(recordType, TestColumnMapping())
        }
    }

    @Test
    fun `allow to customize the column mapping of the records of the application`() {
        val custom = TestColumnMapping()
        JdbcStorageFactory.newBuilder()
            .setDataSource(whichIsStoredInMemory(Identifier.newUuid()))
            .setTypeMapping(H2_2_5)
            .setCustomMapping(StgProject::class.java, custom)
            .build()
            .use {
                it.tableSpecFor(GivenStorageProject.messageSpec())
                    .columnMapping() shouldBeSameInstanceAs custom
            }
    }

    @Test
    fun `let the event store read the events created within one microsecond in their order`() {
        val start = Timestamps.fromSeconds(currentTime().seconds)
        val events = (0L..2L).map { newEvent(Timestamps.add(start, Durations.fromNanos(it))) }
        val eventStore = factory.createEventStore(context())
        // Store in the reversed order, so that it does not match the expected one.
        events.reversed().forEach(eventStore::append)

        eventStore.readAll() shouldContainExactly events
        eventStore.readAll(after = events[0].context.timestamp) shouldContainExactly
                events.drop(1)
    }

    private companion object {

        val eventFactory: TestEventFactory = TestEventFactory.newInstance(
            Identifier.pack(stgProjectId { id = "event-producer" }),
            FrameworkRecordsSpec::class.java
        )

        fun catchUpSpec(): RecordSpec<CatchUpId, CatchUp> =
            RecordSpec(CatchUpId::class.java, CatchUp::class.java, CatchUp::getId)

        fun sessionSpec(): RecordSpec<ShardIndex, ShardSessionRecord> =
            RecordSpec(
                ShardIndex::class.java,
                ShardSessionRecord::class.java,
                ShardSessionRecord::getIndex
            )

        fun tenantSpec(): RecordSpec<TenantId, Tenant> =
            RecordSpec(TenantId::class.java, Tenant::class.java, Tenant::getId)

        fun JdbcTableSpec<*, *>.shouldUseDefaultMapping() {
            // The exact type: the mapping of the application extends `JdbcColumnMapping`.
            columnMapping().shouldBeTypeOf<JdbcColumnMapping>()
        }

        fun newEvent(at: Timestamp): Event {
            val event = eventFactory.createEvent(
                Sample.messageOfType(StgProjectCreated::class.java)
            )
            return event.copy {
                context = context.copy { timestamp = at }
            }
        }

        fun EventStore.readAll(after: Timestamp? = null): List<Event> {
            val query = eventStreamQuery {
                if (after != null) {
                    this.after = after
                }
            }
            val observer = MemoizingObserver<Event>()
            read(query, observer)
            return observer.responses()
        }
    }
}
