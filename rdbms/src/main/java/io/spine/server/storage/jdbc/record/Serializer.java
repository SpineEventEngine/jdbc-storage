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

import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import io.spine.annotation.Internal;
import io.spine.protobuf.AnyPacker;
import io.spine.type.Binary;
import io.spine.type.TypeName;
import io.spine.type.UnexpectedTypeException;

import static com.google.common.base.Preconditions.checkNotNull;

/**
 * A utility class for serializing/deserializing Protobuf records.
 */
@Internal
public final class Serializer {

    private Serializer() {
        // Prevent utility class instantiation.
    }

    /**
     * Serializes a message to an array of bytes.
     *
     * @param message
     *         the message to serialize
     * @return a byte array
     */
    public static byte[] serialize(Message message) {
        checkNotNull(message);
        var any = AnyPacker.pack(message);
        var bytes = any.getValue()
                       .toByteArray();
        return bytes;
    }

    /**
     * Deserializes a {@link Message}.
     *
     * @param bytes
     *         the serialized message
     * @param messageDescriptor
     *         the descriptor of a message
     * @return a message instance
     * @throws io.spine.type.UnknownTypeException
     *         if the type of the descriptor is not known
     * @throws UnexpectedTypeException
     *         if the bytes cannot be parsed as a message of this type
     */
    public static Message deserialize(byte[] bytes, Descriptor messageDescriptor) {
        checkNotNull(bytes);
        checkNotNull(messageDescriptor);
        Class<? extends Message> messageClass = TypeName.from(messageDescriptor)
                                                        .toMessageClass();
        var parser = Binary.getParser(messageClass);
        try {
            var result = parser.parseFrom(bytes);
            return result;
        } catch (InvalidProtocolBufferException e) {
            throw new UnexpectedTypeException(e);
        }
    }
}
