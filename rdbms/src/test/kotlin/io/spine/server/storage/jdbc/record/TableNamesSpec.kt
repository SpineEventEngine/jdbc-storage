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

import io.kotest.matchers.shouldBe
import io.spine.core.Event
import io.spine.server.storage.StorageGroup
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

/**
 * Supplements the Java-based [TableNamesTest] with the cases of composing
 * table names from free-form group values, such as Bounded Context names.
 */
@DisplayName("`TableNames` should")
internal class TableNamesSpec {

    @Test
    fun `keep the name derived from a dotted Proto type as it is today`() {
        TableNames.of(Event::class.java) shouldBe "spine_core_Event"
    }

    @Test
    fun `compose a grouped name from the group name and the record type`() {
        TableNames.of(Event::class.java, StorageGroup("Billing")) shouldBe "Billing_Event"
    }

    @Test
    fun `replace the characters prohibited in table names`() {
        TableNames.of(Event::class.java, StorageGroup("Billing Dept")) shouldBe
                "Billing_Dept_Event"
        TableNames.of(Event::class.java, StorageGroup("Context-1")) shouldBe
                "Context_1_Event"
    }
}
