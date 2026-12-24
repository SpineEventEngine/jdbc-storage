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

/**
 * This package describes the I/O operations performed
 * over the {@linkplain io.spine.server.storage.jdbc.record.RecordTable DB tables}.
 *
 * @see io.spine.server.storage.jdbc.operation.OperationFactory on SPI-scenario usage
 */
@CheckReturnValue
@ParametersAreNonnullByDefault
package io.spine.server.storage.jdbc.operation;

import com.google.errorprone.annotations.CheckReturnValue;

import javax.annotation.ParametersAreNonnullByDefault;
