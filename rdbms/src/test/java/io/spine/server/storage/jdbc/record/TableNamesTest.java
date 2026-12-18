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

package io.spine.server.storage.jdbc.record;

import com.google.common.testing.NullPointerTester;
import com.google.common.testing.NullPointerTester.Visibility;
import io.spine.core.Event;
import io.spine.server.storage.StorageGroup;
import io.spine.test.storage.StgProject;
import io.spine.testing.UtilityClassTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;

@DisplayName("`TableNames` should")
final class TableNamesTest extends UtilityClassTest<TableNames> {

    TableNamesTest() {
        super(TableNames.class, Visibility.PACKAGE);
    }

    @Override
    protected void configure(NullPointerTester tester) {
        super.configure(tester);
        tester.setDefault(StorageGroup.class, new StorageGroup("spine.test.storage.StgProject"));
    }

    @Test
    @DisplayName("produce same name for same class")
    void produceSameForSameClass() {
        assertEquals(TableNames.of(StgProject.class), TableNames.of(StgProject.class));
    }

    @Test
    @DisplayName("reflect the Proto package of the stored `Message` along with the Message name")
    void reflectRecordName() {
        var actual = TableNames.of(StgProject.class);
        assertThat(actual).
                isEqualTo("spine_test_storage_StgProject");
    }

    @Test
    @DisplayName("compose the name of a grouped table from the group and the record type")
    void composeGroupedName() {
        var group = new StorageGroup("spine.test.storage.StgProject");
        var actual = TableNames.of(Event.class, group);
        assertThat(actual)
                .isEqualTo("spine_test_storage_StgProject_Event");
    }
}
