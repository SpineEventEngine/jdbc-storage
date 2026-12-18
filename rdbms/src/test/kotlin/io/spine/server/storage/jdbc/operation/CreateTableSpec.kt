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

import io.kotest.matchers.optional.shouldBePresent
import io.kotest.matchers.shouldBe
import io.kotest.matchers.string.shouldContain
import io.spine.base.Identifier.newUuid
import io.spine.query.RecordColumn
import io.spine.server.storage.RecordSpec
import io.spine.server.storage.Storage
import io.spine.server.storage.jdbc.GivenDataSource.whichIsStoredInMemory
import io.spine.server.storage.jdbc.JdbcStorageFactory
import io.spine.server.storage.jdbc.PredefinedMapping.H2_2_5
import io.spine.server.storage.jdbc.PredefinedMapping.MYSQL_9_7
import io.spine.server.storage.jdbc.given.JdbcStorageFactoryTestEnv.singleTenantSpec
import io.spine.server.storage.jdbc.record.RecordTable
import io.spine.test.storage.StgProject
import io.spine.test.storage.StgProjectId
import io.spine.test.storage.stgProject
import io.spine.test.storage.stgProjectId
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

/**
 * Tests that [CreateTable] composes a valid `CREATE TABLE` statement: it escapes column and
 * table names so records with columns named after reserved SQL keywords can be stored, and it
 * applies a binary collation to MySQL string columns so identifiers stay case-sensitive.
 */
@DisplayName("`CreateTable` should")
internal class CreateTableSpec {

    @Test
    fun `escape a column named after a reserved SQL keyword in the generated SQL`() {
        val factory = h2Factory()
        val tableSpec = factory.tableSpecFor(specWithGroupColumn())
        val table = RecordTable.by(tableSpec, factory)

        val sql = table.creationSql()

        // H2 quotes the reserved identifiers with the double quote character.
        sql shouldContain "\"group\""
    }

    @Test
    fun `apply a binary collation to MySQL string columns to keep IDs case-sensitive`() {
        val factory = mysqlFactory()
        val tableSpec = factory.tableSpecFor(specWithGroupColumn())
        val table = RecordTable.by(tableSpec, factory)

        val sql = table.creationSql()

        // The ID column is stored as `VARCHAR(512)`, and the `group` column as `TEXT`; both
        // must carry the binary collation; otherwise MySQL compares them case-insensitively
        // and distinct identifiers like `"name"` and `"Name"` collide.
        sql shouldContain "VARCHAR(512) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin"
        sql shouldContain "TEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin"
    }

    @Test
    fun `create a table and store a record with a reserved-keyword column`() {
        val factory = h2Factory()

        // Before the fix, creating the storage failed with a `DatabaseException`, as the
        // generated `CREATE TABLE` statement referred to the unescaped `group` column.
        val storage: Storage<StgProjectId, StgProject> =
            factory.createRecordStorage(singleTenantSpec(), specWithGroupColumn())

        val projectId = stgProjectId { id = newUuid() }
        val project = stgProject {
            id = projectId
            name = "Engineering"
        }
        storage.write(projectId, project)

        val stored = storage.read(projectId).shouldBePresent()
        stored shouldBe project
    }

    companion object {

        /**
         * A column named after the `GROUP` SQL keyword, which is reserved in the H2, MySQL,
         * and PostgreSQL dialects, and as such must be escaped when used as a column name.
         *
         * The column reuses the `name` field of [StgProject] as its value, which is
         * irrelevant for the purpose of these tests.
         */
        private val group: RecordColumn<StgProject, String> =
            RecordColumn.create("group", String::class.java) { it.name }

        private fun h2Factory(): JdbcStorageFactory =
            JdbcStorageFactory.newBuilder()
                .setDataSource(whichIsStoredInMemory(newUuid()))
                .setTypeMapping(H2_2_5)
                .build()

        /**
         * A factory configured with the [MYSQL_9_7] type mapping over an in-memory data source.
         *
         * The data source merely backs the SQL composition (no `CREATE TABLE` is executed), so
         * the resulting DDL carries MySQL type names while staying free of a running MySQL server.
         */
        private fun mysqlFactory(): JdbcStorageFactory =
            JdbcStorageFactory.newBuilder()
                .setDataSource(whichIsStoredInMemory(newUuid()))
                .setTypeMapping(MYSQL_9_7)
                .build()

        private fun specWithGroupColumn(): RecordSpec<StgProjectId, StgProject> =
            RecordSpec(
                StgProjectId::class.java,
                StgProject::class.java,
                StgProject::getId,
                listOf(group)
            )
    }
}
