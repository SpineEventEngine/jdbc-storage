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

package io.spine.server.storage.jdbc.record.column;

import com.google.protobuf.Message;
import io.spine.server.storage.jdbc.record.column.given.IdColumnTestEnv.IntIdEntity;
import io.spine.server.storage.jdbc.record.column.given.IdColumnTestEnv.LongIdEntity;
import io.spine.server.storage.jdbc.record.column.given.IdColumnTestEnv.MessageIdEntity;
import io.spine.server.storage.jdbc.record.column.given.IdColumnTestEnv.StringIdEntity;
import io.spine.server.storage.jdbc.type.JdbcColumnMapping;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static io.spine.server.entity.storage.SpecScanner.scan;
import static io.spine.server.storage.jdbc.Type.INT;
import static io.spine.server.storage.jdbc.Type.LONG;
import static io.spine.server.storage.jdbc.Type.STRING_512;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

@DisplayName("`IdColumn` should")
class IdColumnTest {

    private static final JdbcColumnMapping mapping = new JdbcColumnMapping();

    @Test
    @DisplayName("allow `LONG` SQL type")
    void haveBigintImpl() {
        IdColumn<?> column = IdColumn.of(scan(LongIdEntity.class), mapping);
        assertEquals(LONG, column.sqlType());
        assertSame(Long.class, column.javaType());
    }

    @Test
    @DisplayName("allow `INT` SQL type")
    void haveIntImpl() {
        IdColumn<?> column = IdColumn.of(scan(IntIdEntity.class), mapping);
        assertEquals(INT, column.sqlType());
        assertSame(Integer.class, column.javaType());
    }

    @Test
    @DisplayName("allow `VARCHAR_512` SQL type")
    void haveStringImpl() {
        IdColumn<?> column = IdColumn.of(scan(StringIdEntity.class), mapping);
        assertEquals(STRING_512, column.sqlType());
        assertSame(String.class, column.javaType());
    }

    @Test
    @DisplayName("cast message IDs to string")
    void castMessageIdsToString() {
        IdColumn<?> column = IdColumn.of(scan(MessageIdEntity.class), mapping);
        assertEquals(STRING_512, column.sqlType());
        assertTrue(Message.class.isAssignableFrom(column.javaType()));
    }
}
