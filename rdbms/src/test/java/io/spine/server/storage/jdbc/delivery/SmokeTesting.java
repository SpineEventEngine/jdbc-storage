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

package io.spine.server.storage.jdbc.delivery;

/**
 * Constants shared by the JDBC-backed smoke tests of this package.
 *
 * @see JdbcDeliverySmokeTest
 * @see JdbcCatchUpSmokeTest
 */
final class SmokeTesting {

    /**
     * The reason a smoke test case is {@link org.junit.jupiter.api.Disabled @Disabled}.
     *
     * <p>The disabled cases inherit extremely slow scenarios of the original test suites.
     * Only a small portion of those suites is launched as a smoke check; the remaining
     * cases are disabled to keep the build reasonably fast. See the documentation of the
     * referencing test class for details.
     */
    static final String DISABLED_REASON =
            "Too slow for the smoke suite. Only a small portion of the inherited tests" +
            " is launched; see the class documentation.";

    /** Prevents instantiation of this constants holder. */
    private SmokeTesting() {
    }
}
