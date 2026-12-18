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

package io.spine.server.storage.jdbc.record.column.given;

import com.google.protobuf.Timestamp;
import io.spine.server.entity.AbstractEntity;
import io.spine.server.test.shared.IntIdAggregate;
import io.spine.server.test.shared.LongIdAggregate;
import io.spine.server.test.shared.StringProjection;
import io.spine.server.test.shared.TimestampIdAggregate;

public final class IdColumnTestEnv {

    /** Prevents instantiation of this utility class. */
    private IdColumnTestEnv() {
    }

    public static class LongIdEntity extends AbstractEntity<Long, LongIdAggregate> {
        protected LongIdEntity(Long id) {
            super(id);
        }
    }

    public static class IntIdEntity extends AbstractEntity<Integer, IntIdAggregate> {
        protected IntIdEntity(Integer id) {
            super(id);
        }
    }

    public static class StringIdEntity extends AbstractEntity<String, StringProjection> {
        protected StringIdEntity(String id) {
            super(id);
        }
    }

    public static class MessageIdEntity extends AbstractEntity<Timestamp, TimestampIdAggregate> {
        protected MessageIdEntity(Timestamp id) {
            super(id);
        }
    }
}
