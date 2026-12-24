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

package io.spine.server.storage.jdbc.given.table;

import com.google.protobuf.StringValue;
import com.google.protobuf.Timestamp;
import com.google.protobuf.util.Timestamps;
import io.spine.server.storage.RecordSpec;
import io.spine.server.storage.jdbc.JdbcStorageFactory;
import org.checkerframework.checker.nullness.qual.NonNull;

/**
 * Holds {@link Timestamp} records by {@code StringValue} IDs.
 */
public final class TimestampByMessage extends TimestampTable<StringValue> {

    private static final String NAME = "timestamp_by_message";

    public TimestampByMessage(JdbcStorageFactory storageFactory) {
        super(NAME, recordSpec(), storageFactory);
    }

    @NonNull
    private static RecordSpec<StringValue, Timestamp> recordSpec() {
        return new RecordSpec<>(
                StringValue.class, Timestamp.class, t -> StringValue.of(Timestamps.toString(t))
        );
    }
}
