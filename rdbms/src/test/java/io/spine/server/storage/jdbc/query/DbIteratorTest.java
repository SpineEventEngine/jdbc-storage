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

package io.spine.server.storage.jdbc.query;

import io.spine.server.storage.jdbc.DatabaseException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.util.NoSuchElementException;

import static com.google.common.truth.Truth.assertThat;
import static io.spine.server.storage.jdbc.query.given.DbIteratorTestEnv.emptyIterator;
import static io.spine.server.storage.jdbc.query.given.DbIteratorTestEnv.faultyResultIterator;
import static io.spine.server.storage.jdbc.query.given.DbIteratorTestEnv.nonEmptyIterator;
import static io.spine.server.storage.jdbc.query.given.DbIteratorTestEnv.sneakyResultIterator;
import static org.junit.jupiter.api.Assertions.assertThrows;

@DisplayName("`DbIterator` should")
class DbIteratorTest {

    @Nested
    @DisplayName("throw `DatabaseException`")
    @SuppressWarnings("NonExceptionNameEndsWithException") // For test name clarity.
    class ThrowDatabaseException {

        @Test
        @DisplayName("on `hasNext` check failure")
        void onNextCheckFailure() throws SQLException {
            var iterator = faultyResultIterator();
            assertThrows(DatabaseException.class, iterator::hasNext);
        }

        @Test
        @DisplayName("on read failure")
        void onReadFailure() {
            var iterator = sneakyResultIterator();
            assertThrows(DatabaseException.class, () -> {
                if (iterator.hasNext()) {
                    iterator.next();
                }
            });
        }
    }

    @Test
    @DisplayName("allow `next` without `hasNext`")
    @SuppressWarnings({"CheckReturnValue", "ResultOfMethodCallIgnored"})
    void allowNextWithoutHasNext() {
        var iterator = nonEmptyIterator();
        iterator.next();
    }

    @Nested
    @DisplayName("close `ResultSet`")
    class CloseResultSet {

        @Test
        @DisplayName("when told to do so")
        void whenTold() throws SQLException {
            var iterator = nonEmptyIterator();
            iterator.close();

            assertClosed(iterator);
        }

        @Test
        @DisplayName("when no more elements are present to iterate")
        @SuppressWarnings({"CheckReturnValue", "ResultOfMethodCallIgnored"})
        void whenNoElementsPresent() throws SQLException {
            var iterator = emptyIterator();
            iterator.hasNext();

            assertClosed(iterator);
        }
    }

    @Test
    @DisplayName("not support removal")
    @SuppressWarnings("deprecation") // Use deprecated method to make sure it's not supported.
    void notSupportRemoval() {
        var iterator = emptyIterator();
        assertThrows(UnsupportedOperationException.class, iterator::remove);
    }

    @Test
    @DisplayName("throw `NoSuchElementException` if trying to get absent element")
    @SuppressWarnings({"CheckReturnValue", "ResultOfMethodCallIgnored"})
    void notGetAbsentElement() {
        var iterator = emptyIterator();

        // Ignore that the element is absent.
        iterator.hasNext();

        assertThrows(NoSuchElementException.class, iterator::next);
    }

    @Test
    @DisplayName("do nothing on close if result set is already closed")
    void doNothingIfAlreadyClosed() throws SQLException {
        var iterator = emptyIterator();

        var resultSet = iterator.resultSet();
        resultSet.close();
        assertThat(resultSet.isClosed())
                .isTrue();

        iterator.close();
        assertClosed(iterator);
    }

    private static void assertClosed(DbIterator<?> iterator) throws SQLException {
        var resultSet = iterator.resultSet();
        assertThat(resultSet.isClosed())
                .isTrue();
    }
}
