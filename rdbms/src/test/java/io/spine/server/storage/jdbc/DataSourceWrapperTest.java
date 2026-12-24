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

package io.spine.server.storage.jdbc;

import io.spine.testing.logging.mute.MuteLogging;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static com.google.common.truth.Truth.assertThat;
import static io.spine.base.Identifier.newUuid;
import static io.spine.server.storage.jdbc.GivenDataSource.whichIsStoredInMemory;
import static io.spine.server.storage.jdbc.GivenDataSource.whichIsThrowingByCommand;
import static io.spine.server.storage.jdbc.PredefinedMapping.H2_2_5;
import static org.junit.jupiter.api.Assertions.assertThrows;

@DisplayName("`DataSourceWrapper` should")
class DataSourceWrapperTest {

    @Test
    @MuteLogging
    @DisplayName("throw `DatabaseException` if failing to close")
    void throwIfFailToClose() {
        var dataSource = whichIsThrowingByCommand(newUuid());
        var wrapper = DataSourceWrapper.wrap(dataSource);
        dataSource.setThrowOnClose(true);
        assertThrows(DatabaseException.class, wrapper::close);
    }

    @Test
    @DisplayName("provide database metadata")
    void returnMetaData() {
        var dataSourceWrapper = whichIsStoredInMemory(newUuid());
        var metaData = dataSourceWrapper.metaData();

        assertThat(metaData.productName())
                .isEqualTo(H2_2_5.getDatabaseProductName());
        assertThat(metaData.majorVersion())
                .isEqualTo(H2_2_5.getMajorVersion());
        assertThat(metaData.minorVersion())
                .isEqualTo(H2_2_5.getMinorVersion());
    }

    @Test
    @MuteLogging
    @DisplayName("throw `DatabaseException` if failed to obtain a metadata")
    void throwOnGetMetaDataError() {
        var dataSource = whichIsThrowingByCommand(newUuid());
        var wrapper = DataSourceWrapper.wrap(dataSource);
        dataSource.setThrowOnGetConnection(true);

        assertThrows(DatabaseException.class, wrapper::metaData);
    }

    @Test
    @DisplayName("throw ISE if obtaining metadata when already closed")
    void throwIseIfAlreadyClosed() {
        var dataSource = whichIsStoredInMemory(newUuid());
        dataSource.close();

        assertThrows(IllegalStateException.class, dataSource::metaData);
    }
}
