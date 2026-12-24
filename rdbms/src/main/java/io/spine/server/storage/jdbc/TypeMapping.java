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

import com.google.errorprone.annotations.Immutable;
import io.spine.type.TypeName;

/**
 * A {@link Type}-to-name mapping.
 *
 * <p>A data type may have different names in different databases.
 * E.g., for binary data {@code BLOB} is used in MySQL, but in PostgreSQL it's {@code BYTEA}.
 *
 * <p>A type mapping provides a flexible way to point out
 * database-specific names of {@linkplain Type types}.
 */
@Immutable
public interface TypeMapping {

    /**
     * Obtains the name of the specified {@link Type}.
     *
     * @param type
     *         the type to get the name
     * @return the type name
     * @throws IllegalStateException
     *         if the name for the specified type is not defined
     */
    TypeName typeNameFor(Type type);
}
