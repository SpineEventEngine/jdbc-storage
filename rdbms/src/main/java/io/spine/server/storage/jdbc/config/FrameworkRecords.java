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

package io.spine.server.storage.jdbc.config;

import com.google.common.collect.ImmutableSet;
import com.google.protobuf.Message;
import io.spine.annotation.Internal;
import io.spine.core.Event;
import io.spine.server.delivery.CatchUp;
import io.spine.server.delivery.InboxMessage;
import io.spine.server.delivery.ShardSessionRecord;
import io.spine.server.entity.EntityStateKey;
import io.spine.server.storage.RecordSpec;
import io.spine.server.storage.jdbc.type.JdbcColumnMapping;
import io.spine.server.tenant.Tenant;

import static com.google.common.base.Preconditions.checkNotNull;

/**
 * The records that the framework stores for its own needs.
 *
 * <p>The columns of these records always use {@linkplain #columnMapping() the default mapping
 * of this library}. The mappings that an application sets via
 * {@code JdbcStorageFactory.Builder.setColumnMapping()} and
 * {@code JdbcStorageFactory.Builder.setCustomMapping()} apply only to the records of
 * the application. The framework relies on the format of these columns. For example, it reads
 * the events page by page by the time of their creation, so the stored time must keep
 * the nanoseconds.
 *
 * <p>The framework records are:
 * <ul>
 *     <li>the {@link Event}s of the event store and of the event history of entities;
 *     <li>the {@link InboxMessage}s;
 *     <li>the states of the {@link CatchUp} processes;
 *     <li>the {@link ShardSessionRecord}s of the delivery;
 *     <li>the {@link Tenant}s of a multitenant application;
 *     <li>the state history of entities, which has {@link EntityStateKey}s as identifiers.
 * </ul>
 *
 * <p>The state history is told apart by the type of its identifiers, because the source type
 * of its records is the class of the entity state, as for the storage of the entities.
 */
@Internal
public final class FrameworkRecords {

    private static final ImmutableSet<Class<? extends Message>> sourceTypes = ImmutableSet.of(
            Event.class, InboxMessage.class, CatchUp.class, ShardSessionRecord.class, Tenant.class
    );

    /** Prevents instantiation of this utility class. */
    private FrameworkRecords() {
    }

    /**
     * Tells whether the records of the given specification are stored by the framework
     * for its own needs.
     */
    public static boolean includes(RecordSpec<?, ?> spec) {
        checkNotNull(spec);
        return isFrameworkType(spec.sourceType())
                || spec.idType().equals(EntityStateKey.class);
    }

    /**
     * Tells whether the given type is the source type of framework records.
     *
     * <p>An application cannot set a custom column mapping for such a type.
     */
    public static boolean isFrameworkType(Class<? extends Message> sourceType) {
        checkNotNull(sourceType);
        return sourceTypes.contains(sourceType);
    }

    /**
     * Returns the column mapping for the framework records.
     *
     * <p>It is the default mapping of this library, {@link JdbcColumnMapping}.
     */
    public static JdbcColumnMapping columnMapping() {
        return new JdbcColumnMapping();
    }
}
