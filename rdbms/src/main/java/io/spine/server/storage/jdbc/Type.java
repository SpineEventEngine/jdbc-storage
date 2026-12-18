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
 * Data types used in the SQL tables of the project.
 *
 * <p>These types are abstract and have no relation to a particular SQL database.
 *
 * <p>The names of the types for a particular database are specified by a {@link TypeMapping}.
 */
public enum Type {

    /**
     * The type representing a byte array.
     */
    BYTE_ARRAY,

    /**
     * The type representing an {@code int} value.
     */
    INT,

    /**
     * The type representing a {@code long} value.
     */
    LONG,

    /**
     * The type representing a {@code float} value.
     */
    FLOAT,

    /**
     * The type representing a {@code double} value.
     */
    DOUBLE,

    /**
     * The type representing a {@code String}, the maximum length of which
     * doesn't exceed 255 characters.
     */
    STRING_255,

    /**
     * The type representing a {@code String}, the maximum length of which
     * doesn't exceed 512 characters.
     */
    STRING_512,

    /**
     * The type representing a {@code String}, the maximum length of which is unknown.
     */
    STRING,

    /**
     * The type representing a {@code boolean} value.
     */
    BOOLEAN
}
