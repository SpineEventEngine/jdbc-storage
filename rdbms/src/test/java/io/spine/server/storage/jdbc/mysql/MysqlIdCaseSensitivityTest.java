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

package io.spine.server.storage.jdbc.mysql;

import io.spine.server.storage.RecordSpec;
import io.spine.server.storage.RecordStorage;
import io.spine.test.storage.StgProject;
import io.spine.test.storage.StgProjectId;
import io.spine.testing.SlowTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static com.google.common.truth.Truth.assertThat;
import static io.spine.server.storage.jdbc.given.JdbcStorageFactoryTestEnv.singleTenantSpec;

/**
 * Verifies that identifiers are stored case-sensitively on MySQL.
 *
 * <p>MySQL compares non-binary string types case-insensitively by default. Entity identifiers
 * are stored in a {@code VARCHAR} column, so without an explicit binary collation two
 * identifiers differing only by case — such as a username {@code "name"} versus
 * {@code "Name"} — would map to the same row, and commands addressed to one entity would
 * reach the other.
 *
 * @see io.spine.server.storage.jdbc.PredefinedMapping#MYSQL_9_7
 */
@DisplayName("`JdbcRecordStorage` running on top of MySQL instance should")
@SlowTest
@EnableConditionally
final class MysqlIdCaseSensitivityTest {

    @Test
    @DisplayName("not let identifiers differing only by case collide")
    void notCollideOnIdCase() {
        var factory = MysqlTests.newFactory();
        RecordStorage<StgProjectId, StgProject> storage =
                factory.createRecordStorage(singleTenantSpec(), projectSpec());

        var lowerId = projectId("name");
        var upperId = projectId("Name");
        var lowerCase = project(lowerId, "Lower-case project");
        var upperCase = project(upperId, "Upper-case project");

        storage.write(lowerId, lowerCase);
        storage.write(upperId, upperCase);

        // Each identifier must address its own record. Under MySQL's default case-insensitive
        // collation both writes would target a single row, so the second would overwrite the
        // first and both reads would return `upperCase`.
        assertThat(storage.read(lowerId)).hasValue(lowerCase);
        assertThat(storage.read(upperId)).hasValue(upperCase);
    }

    private static RecordSpec<StgProjectId, StgProject> projectSpec() {
        return new RecordSpec<>(StgProjectId.class, StgProject.class, StgProject::getId);
    }

    private static StgProjectId projectId(String value) {
        return StgProjectId.newBuilder()
                .setId(value)
                .build();
    }

    private static StgProject project(StgProjectId id, String name) {
        return StgProject.newBuilder()
                .setId(id)
                .setName(name)
                .build();
    }
}
