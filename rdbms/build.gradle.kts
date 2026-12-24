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

import io.spine.dependency.lib.Grpc
import io.spine.dependency.lib.Slf4J
import io.spine.dependency.local.CoreJvm
import io.spine.dependency.storage.H2
import io.spine.dependency.storage.Hikari
import io.spine.dependency.storage.HsqlDb
import io.spine.dependency.storage.MySql
import io.spine.dependency.storage.PostgreSql
import io.spine.dependency.storage.QueryDsl
import io.spine.dependency.test.Testcontainers

plugins {
    module
    id("io.spine.core-jvm")
}

dependencies {
    implementation(CoreJvm.server)

    api(QueryDsl.sql) {
        exclude(group = "com.google.guava")
    }
    implementation(Hikari.lib)

    testImplementation(CoreJvm.serverTestLib)

    // The test fixtures of `spine-server` provide the shared test message types
    // (e.g. `io.spine.test.storage.StgProject`) used by the storage tests.
    //
    // The capability is requested explicitly because `spine-server` publishes its
    // test fixtures under the `io.spine:server-test-fixtures` capability (derived from
    // the `server` module name), which does not match the name the `testFixtures(...)`
    // helper would expect for the `spine-`-prefixed artifact.
    testImplementation(CoreJvm.server) {
        capabilities {
            requireCapability("io.spine:server-test-fixtures")
        }
    }

    // `EntityRecordStorageTest` is a concrete contract test published in the `tests`-classified
    // JAR of `spine-server` (it is not part of the `server-test-fixtures` set, unlike the other
    // storage-contract bases). It is consumed here so that `JdbcEntityRecordStorageTest` can
    // reuse it against the JDBC-backed storage.
    testImplementation("${CoreJvm.server}:test")

    testImplementation(Grpc.stub)
    testImplementation(HsqlDb.lib)
    testImplementation(H2.lib)
    testImplementation(Testcontainers.lib)
    testImplementation(Testcontainers.junitJupiter)
    testImplementation(Testcontainers.mySql) {
        exclude(group = "org.jetbrains")
    }
    testImplementation(MySql.connector)
    testImplementation(Testcontainers.postgresql) {
        exclude(group = "org.jetbrains")
    }
    testImplementation(PostgreSql.connector)

    testRuntimeOnly(Slf4J.simple)
}

/**
 * Hardens the resource-heavy storage test suite.
 *
 * Each test class spins up a bounded context and a JDBC connection pool. Run in a single JVM,
 * the full suite accumulates enough resources (pooled connections, executor threads, contexts)
 * to crash the test worker before it finishes. We enlarge the worker heap and recycle the worker
 * every few classes to release those resources.
 */
tasks.withType<Test>().configureEach {
    maxHeapSize = "2g"
    setForkEvery(10)
}
