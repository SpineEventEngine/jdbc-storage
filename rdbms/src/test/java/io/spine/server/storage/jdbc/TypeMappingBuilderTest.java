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

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static io.spine.server.storage.jdbc.Type.BYTE_ARRAY;
import static io.spine.server.storage.jdbc.TypeMappingBuilder.mappingBuilder;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

@DisplayName("`TypeMappingBuilder` should")
class TypeMappingBuilderTest {

    @Test
    @DisplayName("override type names")
    void overrideTypeNames() {
        var type = BYTE_ARRAY;
        var originalName = "original";
        var nameReplacement = "replacement";
        var mapping = mappingBuilder()
                .add(type, originalName)
                .add(type, nameReplacement)
                .build();
        var resultingName = mapping.typeNameFor(type);
        assertEquals(nameReplacement, resultingName.value());
    }

    @Test
    @DisplayName("not allow empty type names")
    void rejectEmptyTypeNames() {
        var builder = mappingBuilder();
        assertThrows(IllegalArgumentException.class, () -> builder.add(BYTE_ARRAY, ""));
    }

    @Test
    @DisplayName("throw ISE if not all types are mapped")
    void throwIfNotAllTypesMapped() {
        var builder = new TypeMappingBuilder();
        assertThrows(IllegalStateException.class, builder::build);
    }
}
