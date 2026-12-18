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

package io.spine.server.storage.jdbc.operation;

import com.google.protobuf.Message;
import io.spine.annotation.SPI;
import io.spine.server.storage.jdbc.DataSourceWrapper;
import io.spine.server.storage.jdbc.TypeMapping;
import io.spine.server.storage.jdbc.engine.DetectedEngine;
import io.spine.server.storage.jdbc.engine.PredefinedEngine;
import io.spine.server.storage.jdbc.operation.mysql.MysqlWriteOne;
import io.spine.server.storage.jdbc.record.RecordTable;

import static com.google.common.base.Preconditions.checkNotNull;
import static io.spine.server.storage.jdbc.engine.PredefinedEngine.MySQL;

/**
 * A factory of {@link Operation}s.
 *
 * <p>Descendants may extend this type in order to customize the execution of certain operations
 * performed over the underlying database.
 *
 * <p>End-users may choose to use their own operation implementations
 * by extending this type, returning appropriate operation implementations,
 * and using this custom operation factory
 * {@linkplain io.spine.server.storage.jdbc.JdbcStorageFactory.Builder#useOperationFactory(io.spine.server.storage.jdbc.config.CreateOperationFactory)
 *  to build a JdbcStorageFactory}.
 *
 *  <p>Also, all query types are made {@code public} and marked as {@code SPI} elements,
 *  since they may also be involved in customizing the actual SQL queries.
 */
@SPI
public class OperationFactory {

    private final DataSourceWrapper dataSource;
    private final DetectedEngine engine;
    private final TypeMapping typeMapping;

    /**
     * Creates a new factory on top of the passed data source and the Java-SQL type mapping.
     */
    public OperationFactory(DataSourceWrapper wrapper, TypeMapping mapping) {
        this(wrapper, mapping, detectedEngine(wrapper));
    }

    private static PredefinedEngine detectedEngine(DataSourceWrapper wrapper) {
        var metadata = wrapper.metaData();
        var result = PredefinedEngine.from(metadata);
        return result;
    }

    /**
     * Creates a new factory on top of the passed data source and the Java-SQL type mapping.
     */
    protected OperationFactory(DataSourceWrapper wrapper,
                               TypeMapping mapping,
                               DetectedEngine engine) {
        checkNotNull(wrapper);
        checkNotNull(mapping);
        checkNotNull(engine);
        this.dataSource = wrapper;
        this.typeMapping = mapping;
        this.engine = engine;

    }

    /**
     * Produces an operation that writes a single record to the table.
     *
     * @param t
     *         the table to perform the operation over
     * @param <I>
     *         the type of the record identifiers
     * @param <R>
     *         the type of the records stored in the table
     * @return a new operation
     */
    public <I, R extends Message> WriteOne<I, R> writeOne(RecordTable<I, R> t) {
        if (engine == MySQL) {
            return new MysqlWriteOne<>(t, dataSource);
        }

        return new WriteOne<>(t, dataSource);
    }

    /**
     * Produces an operation that writes several records to the table.
     *
     * @param t
     *         the table to perform the operation over
     * @param <I>
     *         the type of the record identifiers
     * @param <R>
     *         the type of the records stored in the table
     * @return a new operation
     */
    public <I, R extends Message> WriteBulk<I, R> writeBulk(RecordTable<I, R> t) {
        return new WriteBulk<>(t, dataSource, this);
    }

    /**
     * Produces an operation that reads several records from the table by their IDs.
     *
     * @param t
     *         the table to perform the operation over
     * @param <I>
     *         the type of the record identifiers
     * @param <R>
     *         the type of the records stored in the table
     * @return a new operation
     */
    public <I, R extends Message> ReadManyByIds<I, R> readManyByIds(RecordTable<I, R> t) {
        return new ReadManyByIds<>(t, dataSource);
    }

    /**
     * Produces an operation that reads several records from the table by executing a query.
     *
     * @param t
     *         the table to perform the operation over
     * @param <I>
     *         the type of the record identifiers
     * @param <R>
     *         the type of the records stored in the table
     * @return a new operation
     */
    public <I, R extends Message> ReadManyByQuery<I, R> readManyByQuery(RecordTable<I, R> t) {
        return new ReadManyByQuery<>(t, dataSource);
    }

    /**
     * Produces an operation that deletes a single record from the table.
     *
     * @param t
     *         the table to perform the operation over
     * @param <I>
     *         the type of the record identifiers
     * @param <R>
     *         the type of the records stored in the table
     * @return a new operation
     */
    public <I, R extends Message> DeleteOne<I, R> deleteOne(RecordTable<I, R> t) {
        return new DeleteOne<>(t, dataSource);
    }

    /**
     * Produces an operation that deletes several records from the table by their IDs.
     *
     * @param t
     *         the table to perform the operation over
     * @param <I>
     *         the type of the record identifiers
     * @param <R>
     *         the type of the records stored in the table
     * @return a new operation
     */
    public <I, R extends Message> DeleteManyByIds<I, R> deleteManyByIds(RecordTable<I, R> t) {
        return new DeleteManyByIds<>(t, dataSource);
    }

    /**
     * Produces an operation that creates the table in the underlying database.
     *
     * @param t
     *         the table to perform the operation over
     * @param <I>
     *         the type of the record identifiers
     * @param <R>
     *         the type of the records stored in the table
     * @return a new operation
     */
    public <I, R extends Message> CreateTable<I, R> createTable(RecordTable<I, R> t) {
        return new CreateTable<>(t, dataSource, typeMapping);
    }

    /**
     * Produces an operation that reads the identifiers of the records stored in the table.
     *
     * @param t
     *         the table to perform the operation over
     * @param <I>
     *         the type of the record identifiers
     * @param <R>
     *         the type of the records stored in the table
     * @return a new operation
     */
    public <I, R extends Message> FetchIndex<I, R> index(RecordTable<I, R> t) {
        return new FetchIndex<>(t, dataSource);
    }

    /**
     * Returns the detected storage engine.
     */
    protected final DetectedEngine engine() {
        return engine;
    }

    /**
     * Returns the data source, against which the created operations
     * are to be performed.
     */
    protected final DataSourceWrapper dataSource() {
        return dataSource;
    }

    /**
     * Returns the Java-SQL type mapping to use within
     * the operations created by this factory.
     */
    protected final TypeMapping typeMapping() {
        return typeMapping;
    }
}
