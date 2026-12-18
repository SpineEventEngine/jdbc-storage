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

package io.spine.server.storage.jdbc.mysql

import com.google.protobuf.StringValue
import io.kotest.matchers.optional.shouldBePresent
import io.kotest.matchers.shouldBe
import io.spine.server.storage.RecordSpec
import io.spine.server.storage.Storage
import io.spine.server.storage.jdbc.given.JdbcStorageFactoryTestEnv.singleTenantSpec
import io.spine.test.storage.StgProject
import io.spine.test.storage.StgProjectId
import io.spine.test.storage.stgProject
import io.spine.test.storage.stgProjectId
import io.spine.testing.SlowTest
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

/**
 * A regression test for [issue #164](https://github.com/SpineEventEngine/jdbc-storage/issues/164).
 *
 * The ID column used to be `VARCHAR(255)`, so storing a record whose (possibly serialized)
 * identifier was longer than 255 characters failed on MySQL with a `MysqlDataTruncation`
 * ("Data too long for column") error. The ID column is now `VARCHAR(512)`, both for plain
 * `String` identifiers and for message identifiers serialized to JSON.
 *
 * These tests run against a real MySQL server, reproducing the original failure environment.
 */
@DisplayName(
    "`JdbcRecordStorage` on MySQL should store a record whose identifier exceeds 255 characters"
)
@SlowTest
@EnableConditionally
internal class MysqlLongIdSpec {

    @Test
    fun `when the identifier is a 'String'`() {
        val factory = MysqlTests.newFactory()
        val spec = RecordSpec(
            String::class.java,
            StringValue::class.java,
            StringValue::getValue
        )
        val storage: Storage<String, StringValue> =
            factory.createRecordStorage(singleTenantSpec(), spec)

        val longId = "i".repeat(LONG_ID_LENGTH)
        val record = StringValue.of(longId)

        storage.write(longId, record)

        val stored = storage.read(longId).shouldBePresent()
        stored shouldBe record
    }

    @Test
    fun `when the identifier is a message serialized to a long 'String'`() {
        val factory = MysqlTests.newFactory()
        val spec = RecordSpec(
            StgProjectId::class.java,
            StgProject::class.java,
            StgProject::getId
        )
        val storage: Storage<StgProjectId, StgProject> =
            factory.createRecordStorage(singleTenantSpec(), spec)

        val projectId = stgProjectId { id = "i".repeat(LONG_ID_LENGTH) }
        val project = stgProject {
            id = projectId
            name = "A project with a long identifier"
        }

        storage.write(projectId, project)

        val stored = storage.read(projectId).shouldBePresent()
        stored shouldBe project
    }

    companion object {

        /**
         * The length of the identifiers used in these tests.
         *
         * It is well above the former `VARCHAR(255)` limit of the ID column, yet within the
         * `VARCHAR(512)` width now used, so the identifiers are stored without truncation. The
         * serialized form of the message identifier is longer still, and so also overflows the
         * old limit.
         */
        private const val LONG_ID_LENGTH = 300
    }
}
