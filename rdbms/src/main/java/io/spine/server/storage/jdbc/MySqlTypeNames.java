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

/**
 * SQL type names specific to MySQL, which differ from the
 * {@linkplain TypeMappingBuilder default mapping}.
 */
final class MySqlTypeNames {

    /**
     * The character set and binary collation appended to every character-based column type.
     *
     * <p>By default, MySQL uses a case- and accent-insensitive collation for non-binary
     * string types, so {@code 'name'} and {@code 'Name'} compare as equal. Entity
     * identifiers and {@code String} columns must be matched exactly; otherwise distinct
     * identifiers collide and commands for one entity get routed to another. A binary
     * collation restores exact, case-sensitive matching.
     *
     * <p>{@code utf8mb4} (rather than the deprecated {@code utf8}/{@code utf8mb3}) is used to
     * keep the full Unicode range available. The collation does not change the stored byte
     * width, so the {@code VARCHAR(512)} primary key stays within InnoDB index limits.
     */
    private static final String BINARY = "CHARACTER SET utf8mb4 COLLATE utf8mb4_bin";

    /** {@code VARCHAR(255)} with a {@linkplain #BINARY binary collation}. */
    static final String VARCHAR_255 = "VARCHAR(255) " + BINARY;

    /** {@code VARCHAR(512)} with a {@linkplain #BINARY binary collation}. */
    static final String VARCHAR_512 = "VARCHAR(512) " + BINARY;

    /** {@code TEXT} with a {@linkplain #BINARY binary collation}. */
    static final String TEXT = "TEXT " + BINARY;

    private MySqlTypeNames() {
    }
}
