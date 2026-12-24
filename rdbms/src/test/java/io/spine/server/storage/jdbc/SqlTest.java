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

import io.spine.testing.UtilityClassTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

@DisplayName("`Sql` utility should")
class SqlTest extends UtilityClassTest<Sql> {

    SqlTest() {
        super(Sql.class);
    }

    @SuppressWarnings("DuplicateStringLiteralInspection")
    @Test
    @DisplayName("provide valid SQL tokens")
    void provideValidSqlTokens() {
        var createTableExpected = "CREATE TABLE";
        var createTableActual = Sql.Query.CREATE_TABLE.toString()
                                                      .trim();
        assertEquals(createTableExpected, createTableActual);

        var countExpected = "COUNT";
        var countActual = Sql.Function.COUNT.toString()
                                            .trim();
        assertEquals(countExpected, countActual);
    }

    @Test
    @DisplayName("provide tokens wrapped into whitespace")
    void provideTokensWithWhitespaces() {
        var sumExpected = " SUM ";
        var sumActual = Sql.Function.SUM.toString();
        assertEquals(sumExpected, sumActual);

        var primaryKeyExpected = " PRIMARY KEY ";
        var primaryKeyActual = Sql.Query.PRIMARY_KEY.toString();
        assertEquals(primaryKeyExpected, primaryKeyActual);

        var commaExpected = " , ";
        var commaActual = Sql.BuildingBlock.COMMA.toString();
        assertEquals(commaExpected, commaActual);
    }
}
