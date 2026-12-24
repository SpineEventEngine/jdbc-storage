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

package io.spine.server.storage.jdbc.record;

import com.google.common.testing.NullPointerTester;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.StringValue;
import com.google.protobuf.Timestamp;
import io.spine.testing.UtilityClassTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static io.spine.base.Identifier.newUuid;
import static io.spine.server.storage.jdbc.record.Serializer.deserialize;
import static io.spine.server.storage.jdbc.record.Serializer.serialize;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@DisplayName("`Serializer` should")
class SerializerTest extends UtilityClassTest<Serializer> {

    SerializerTest() {
        super(Serializer.class);
    }

    @Override
    protected void configure(NullPointerTester tester) {
        super.configure(tester);
        tester.setDefault(Descriptor.class, Timestamp.getDescriptor());
    }

    @Test
    @DisplayName("serialize and deserialize message")
    void serializeAndDeserializeMsg() {
        var expected = StringValue.newBuilder()
                .setValue(newUuid())
                .build();

        var bytes = serialize(expected);
        assertTrue(bytes.length > 0);

        var actual = (StringValue) deserialize(bytes, expected.getDescriptorForType());
        assertEquals(expected, actual);
    }
}
