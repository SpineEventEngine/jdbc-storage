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

import com.google.common.annotations.VisibleForTesting;
import io.spine.annotation.Internal;
import io.spine.server.storage.jdbc.DatabaseException;
import io.spine.server.storage.jdbc.query.reader.ColumnReader;
import io.spine.server.storage.jdbc.record.Serializer;

import java.io.Closeable;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Iterator;
import java.util.NoSuchElementException;

import static com.google.common.base.Preconditions.checkNotNull;

/**
 * An iterator over a {@link ResultSet} of storage records.
 *
 * <p>This class internally uses {@link ResultSet}.
 * See how to {@linkplain #close() finish} the usage of the iterator properly.
 *
 * <p>Uses {@link Serializer} to deserialize records.
 *
 * <p><b>NOTE:</b> the {@code remove} operation is not supported.
 *
 * @param <R>
 *         the type of storage records
 */
@Internal
public abstract class DbIterator<R> implements Iterator<R>, Closeable {

    private final ResultSet resultSet;
    private boolean hasNextCalled = false;
    private boolean nextCalled = true;
    private boolean memoizedHasNext = false;

    private DbIterator(ResultSet resultSet) {
        this.resultSet = resultSet;
    }

    /**
     * Creates a {@code DbIterator} over the given {@code ResultSet}.
     *
     * @param resultSet
     *         the results of a DB query to iterate over
     * @param columnReader
     *         the column reader that extracts the required column values from the result set
     * @param <R>
     *         the type of storage records
     * @return a new instance of {@code DbIterator}
     */
    public static <R> DbIterator<R> over(ResultSet resultSet, ColumnReader<R> columnReader) {
        checkNotNull(resultSet);
        checkNotNull(columnReader);
        return new SingleColumnIterator<>(resultSet, columnReader);
    }

    /**
     * Creates a {@code DbIterator} for the simultaneous iteration over the entity records and
     * their IDs in the {@code ResultSet}.
     *
     * @param resultSet
     *         the results of a DB query to iterate over
     * @param columnReaderA
     *         the reader of the first column
     * @param columnReaderB
     *         the reader of the second column
     * @param <A>
     *         the type of values in the first column
     * @param <B>
     *         the type of values in the second column
     * @return a new instance of {@code DbIterator}
     */
    public static <A, B> DbIterator<DoubleColumnRecord<A, B>>
    over(ResultSet resultSet, ColumnReader<A> columnReaderA, ColumnReader<B> columnReaderB) {
        checkNotNull(resultSet);
        checkNotNull(columnReaderA);
        checkNotNull(columnReaderB);
        return new DoubleColumnIterator<>(resultSet, columnReaderA, columnReaderB);
    }

    /**
     * {@inheritDoc}
     *
     * <p>Calls {@link #close()}, if {@link ResultSet#next()} returns {@code false}.
     */
    @Override
    public boolean hasNext() {
        if (!nextCalled) {
            return memoizedHasNext;
        }
        try {
            var hasNextElem = resultSet.next();
            if (!hasNextElem) {
                close();
            }

            // ResultSet.previous() is not used here because some JDBC drivers do not support it.
            memoizedHasNext = hasNextElem;

            hasNextCalled = true;
            nextCalled = false;

            return hasNextElem;
        } catch (SQLException e) {
            throw new DatabaseException(e);
        }
    }

    @Override
    public R next() {
        if (!memoizedHasNext && (hasNextCalled || !hasNext())) {
            throw noSuchElement();
        }

        hasNextCalled = false;
        memoizedHasNext = false;
        nextCalled = true;

        R result;
        try {
            result = readResult();
        } catch (SQLException e) {
            throw new DatabaseException(e);
        }
        return result;
    }

    protected abstract R readResult() throws SQLException;

    @VisibleForTesting
    public ResultSet resultSet() {
        return resultSet;
    }

    /**
     * Removal is unsupported.
     *
     * @throws UnsupportedOperationException
     *         always
     * @deprecated as unsupported
     */
    @Override
    @Deprecated
    @SuppressWarnings("DeprecatedIsStillUsed") /* Used in tests to verify the exception. */
    public final void remove() throws UnsupportedOperationException {
        throw new UnsupportedOperationException("Removing is not supported.");
    }

    /**
     * Closes {@link #resultSet} and the related {@link Statement} and {@link Connection}.
     *
     * <p>This method should be called either manually or by {@link #hasNext()}.
     *
     * @throws DatabaseException
     *         if {@code SQLException} occurred
     */
    @Override
    public void close() throws DatabaseException {
        try {
            if (!resultSet.isClosed()) {

                // Get statement before closing the result set, because PostgreSQL doesn't allow
                // retrieving a statement if a result set is closed.
                // The same strategy to obtain the connection is also safer.
                var statement = resultSet.getStatement();
                resultSet.close();
                var statementClosed = statement == null || statement.isClosed();
                if (!statementClosed) {
                    var connection = statement.getConnection();
                    statement.close();
                    var connectionClosed = connection == null || connection.isClosed();
                    if (!connectionClosed) {
                        connection.close();
                    }
                }
            }
        } catch (SQLException e) {
            throw new DatabaseException(e);
        }
    }

    private static NoSuchElementException noSuchElement() {
        throw new NoSuchElementException("No elements remained.");
    }

    /**
     * A {@code DbIterator} that iterates over a single column in the given {@code ResultSet}.
     *
     * @param <R>
     *         the type of the storage records
     */
    private static class SingleColumnIterator<R> extends DbIterator<R> {

        private final ColumnReader<R> columnReader;

        /**
         * Creates a new instance of the {@code SingleColumnIterator}.
         *
         * @param resultSet
         *         the SQL query results to iterate over
         * @param columnReader
         *         the column reader that extracts column values from the {@code ResultSet}
         */
        private SingleColumnIterator(ResultSet resultSet, ColumnReader<R> columnReader) {
            super(resultSet);
            this.columnReader = columnReader;
        }

        @Override
        protected R readResult() throws SQLException {
            var result = columnReader.readValue(resultSet());
            return result;
        }
    }

    /**
     * A {@code DbIterator} that iterates over a pair of columns in the given {@code ResultSet}
     * simultaneously.
     *
     * @param <A>
     *         the type of the storage records in the first column
     * @param <B>
     *         the type of the storage records in the second column
     */
    private static class DoubleColumnIterator<A, B>
            extends DbIterator<DoubleColumnRecord<A, B>> {

        private final ColumnReader<A> firstColumnReader;
        private final ColumnReader<B> secondColumnReader;

        /**
         * Creates a new instance of the {@code DoubleColumnIterator}.
         *
         * @param resultSet
         *         the SQL query results to iterate over
         * @param firstColumnReader
         *         the reader for the values of the first column
         * @param secondColumnReader
         *         the reader for the values of the second column
         */
        private DoubleColumnIterator(ResultSet resultSet,
                                     ColumnReader<A> firstColumnReader,
                                     ColumnReader<B> secondColumnReader) {
            super(resultSet);
            this.firstColumnReader = firstColumnReader;
            this.secondColumnReader = secondColumnReader;
        }

        @Override
        protected DoubleColumnRecord<A, B> readResult() throws SQLException {
            var value1 = firstColumnReader.readValue(resultSet());
            var value2 = secondColumnReader.readValue(resultSet());
            var result = DoubleColumnRecord.of(value1, value2);
            return result;
        }
    }

    /**
     * A holder of a pair of column values for the simultaneous iteration over a {@link ResultSet}.
     *
     * @param <A>
     *         the type of the first column value
     * @param <B>
     *         the type of the second column value
     */
    public static final class DoubleColumnRecord<A, B> {

        private final A first;
        private final B second;

        private DoubleColumnRecord(A first, B second) {
            this.first = first;
            this.second = second;
        }

        public static <A, B> DoubleColumnRecord<A, B> of(A first, B second) {
            checkNotNull(first);
            checkNotNull(second);
            return new DoubleColumnRecord<>(first, second);
        }

        public A first() {
            return first;
        }

        public B second() {
            return second;
        }
    }
}
