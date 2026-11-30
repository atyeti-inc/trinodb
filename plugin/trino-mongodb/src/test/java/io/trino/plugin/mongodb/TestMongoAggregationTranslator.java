/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.plugin.mongodb;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.spi.connector.AggregateFunction;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.SortItem;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.expression.Constant;
import io.trino.spi.expression.Variable;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.RowType;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Optional;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;

public class TestMongoAggregationTranslator
{
    private static final MongoColumnHandle SYNTHETIC_COLUMN = new MongoColumnHandle(
            "_trino_agg_0",
            ImmutableList.of(),
            BIGINT,
            false,
            false,
            Optional.empty());

    private static final MongoColumnHandle BIGINT_COL = new MongoColumnHandle("bigint_col", ImmutableList.of(), BIGINT, false, false, Optional.empty());
    private static final MongoColumnHandle INTEGER_COL = new MongoColumnHandle("int_col", ImmutableList.of(), INTEGER, false, false, Optional.empty());
    private static final MongoColumnHandle SMALLINT_COL = new MongoColumnHandle("smallint_col", ImmutableList.of(), SMALLINT, false, false, Optional.empty());
    private static final MongoColumnHandle TINYINT_COL = new MongoColumnHandle("tinyint_col", ImmutableList.of(), TINYINT, false, false, Optional.empty());
    private static final MongoColumnHandle REAL_COL = new MongoColumnHandle("real_col", ImmutableList.of(), REAL, false, false, Optional.empty());
    private static final MongoColumnHandle DOUBLE_COL = new MongoColumnHandle("double_col", ImmutableList.of(), DOUBLE, false, false, Optional.empty());
    private static final MongoColumnHandle DECIMAL_COL = new MongoColumnHandle("decimal_col", ImmutableList.of(), DecimalType.createDecimalType(10, 2), false, false, Optional.empty());
    private static final MongoColumnHandle VARCHAR_COL = new MongoColumnHandle("varchar_col", ImmutableList.of(), VARCHAR, false, false, Optional.empty());
    private static final MongoColumnHandle BOOLEAN_COL = new MongoColumnHandle("boolean_col", ImmutableList.of(), BOOLEAN, false, false, Optional.empty());
    private static final MongoColumnHandle DATE_COL = new MongoColumnHandle("date_col", ImmutableList.of(), DATE, false, false, Optional.empty());
    private static final MongoColumnHandle TIMESTAMP_COL = new MongoColumnHandle("timestamp_col", ImmutableList.of(), TIMESTAMP_MILLIS, false, false, Optional.empty());
    private static final MongoColumnHandle ARRAY_COL = new MongoColumnHandle("array_col", ImmutableList.of(), new ArrayType(BIGINT), false, false, Optional.empty());
    private static final MongoColumnHandle ROW_COL = new MongoColumnHandle("row_col", ImmutableList.of(), RowType.anonymousRow(BIGINT), false, false, Optional.empty());

    private static final Map<String, ColumnHandle> ASSIGNMENTS = ImmutableMap.<String, ColumnHandle>builder()
            .put("bigint_col", BIGINT_COL)
            .put("int_col", INTEGER_COL)
            .put("smallint_col", SMALLINT_COL)
            .put("tinyint_col", TINYINT_COL)
            .put("real_col", REAL_COL)
            .put("double_col", DOUBLE_COL)
            .put("decimal_col", DECIMAL_COL)
            .put("varchar_col", VARCHAR_COL)
            .put("boolean_col", BOOLEAN_COL)
            .put("date_col", DATE_COL)
            .put("timestamp_col", TIMESTAMP_COL)
            .put("array_col", ARRAY_COL)
            .put("row_col", ROW_COL)
            .buildOrThrow();

    @Test
    public void testCountAll()
    {
        AggregateFunction countAll = new AggregateFunction(
                "count",
                BIGINT,
                ImmutableList.of(),
                ImmutableList.of(),
                false,
                Optional.empty());

        Optional<MongoAccumulator> accumulator = MongoAggregationTranslator.translate(countAll, ASSIGNMENTS, SYNTHETIC_COLUMN);
        assertThat(accumulator).isPresent();
        assertThat(accumulator.get().functionName()).isEqualTo("count");
        assertThat(accumulator.get().arguments()).isEmpty();
        assertThat(accumulator.get().distinct()).isFalse();
        assertThat(accumulator.get().projectedColumn()).isEqualTo(SYNTHETIC_COLUMN);
    }

    @Test
    public void testCountColumn()
    {
        for (MongoColumnHandle column : ImmutableList.of(BIGINT_COL, VARCHAR_COL, BOOLEAN_COL, DATE_COL, ARRAY_COL)) {
            AggregateFunction countCol = new AggregateFunction(
                    "count",
                    BIGINT,
                    ImmutableList.of(new Variable(column.baseName(), column.type())),
                    ImmutableList.of(),
                    false,
                    Optional.empty());

            Optional<MongoAccumulator> accumulator = MongoAggregationTranslator.translate(countCol, ASSIGNMENTS, SYNTHETIC_COLUMN);
            assertThat(accumulator).isPresent();
            assertThat(accumulator.get().functionName()).isEqualTo("count");
            assertThat(accumulator.get().arguments()).containsExactly(column);
            assertThat(accumulator.get().distinct()).isFalse();
        }
    }

    @Test
    public void testSumSupportedNumericTypes()
    {
        for (MongoColumnHandle column : ImmutableList.of(TINYINT_COL, SMALLINT_COL, INTEGER_COL, BIGINT_COL, REAL_COL, DOUBLE_COL, DECIMAL_COL)) {
            AggregateFunction sum = new AggregateFunction(
                    "sum",
                    column.type(),
                    ImmutableList.of(new Variable(column.baseName(), column.type())),
                    ImmutableList.of(),
                    false,
                    Optional.empty());

            Optional<MongoAccumulator> accumulator = MongoAggregationTranslator.translate(sum, ASSIGNMENTS, SYNTHETIC_COLUMN);
            assertThat(accumulator).isPresent();
            assertThat(accumulator.get().functionName()).isEqualTo("sum");
            assertThat(accumulator.get().arguments()).containsExactly(column);
        }
    }

    @Test
    public void testSumRejectedNonNumericTypes()
    {
        for (MongoColumnHandle column : ImmutableList.of(VARCHAR_COL, BOOLEAN_COL, DATE_COL, TIMESTAMP_COL, ARRAY_COL, ROW_COL)) {
            AggregateFunction sum = new AggregateFunction(
                    "sum",
                    column.type(),
                    ImmutableList.of(new Variable(column.baseName(), column.type())),
                    ImmutableList.of(),
                    false,
                    Optional.empty());

            Optional<MongoAccumulator> accumulator = MongoAggregationTranslator.translate(sum, ASSIGNMENTS, SYNTHETIC_COLUMN);
            assertThat(accumulator).isEmpty();
        }
    }

    @Test
    public void testAvgSupportedNumericTypes()
    {
        for (MongoColumnHandle column : ImmutableList.of(TINYINT_COL, SMALLINT_COL, INTEGER_COL, BIGINT_COL, REAL_COL, DOUBLE_COL, DECIMAL_COL)) {
            AggregateFunction avg = new AggregateFunction(
                    "avg",
                    DOUBLE,
                    ImmutableList.of(new Variable(column.baseName(), column.type())),
                    ImmutableList.of(),
                    false,
                    Optional.empty());

            Optional<MongoAccumulator> accumulator = MongoAggregationTranslator.translate(avg, ASSIGNMENTS, SYNTHETIC_COLUMN);
            assertThat(accumulator).isPresent();
            assertThat(accumulator.get().functionName()).isEqualTo("avg");
            assertThat(accumulator.get().arguments()).containsExactly(column);
        }
    }

    @Test
    public void testAvgRejectedNonNumericTypes()
    {
        for (MongoColumnHandle column : ImmutableList.of(VARCHAR_COL, BOOLEAN_COL, DATE_COL, TIMESTAMP_COL, ARRAY_COL, ROW_COL)) {
            AggregateFunction avg = new AggregateFunction(
                    "avg",
                    DOUBLE,
                    ImmutableList.of(new Variable(column.baseName(), column.type())),
                    ImmutableList.of(),
                    false,
                    Optional.empty());

            Optional<MongoAccumulator> accumulator = MongoAggregationTranslator.translate(avg, ASSIGNMENTS, SYNTHETIC_COLUMN);
            assertThat(accumulator).isEmpty();
        }
    }

    @Test
    public void testMinMaxOrderableAndPushdownSupportedTypes()
    {
        for (String func : ImmutableList.of("min", "max")) {
            for (MongoColumnHandle column : ImmutableList.of(BIGINT_COL, DOUBLE_COL, VARCHAR_COL, DATE_COL, TIMESTAMP_COL, DECIMAL_COL)) {
                AggregateFunction aggregate = new AggregateFunction(
                        func,
                        column.type(),
                        ImmutableList.of(new Variable(column.baseName(), column.type())),
                        ImmutableList.of(),
                        false,
                        Optional.empty());

                Optional<MongoAccumulator> accumulator = MongoAggregationTranslator.translate(aggregate, ASSIGNMENTS, SYNTHETIC_COLUMN);
                assertThat(accumulator).isPresent();
                assertThat(accumulator.get().functionName()).isEqualTo(func);
                assertThat(accumulator.get().arguments()).containsExactly(column);
            }
        }
    }

    @Test
    public void testMinMaxRejectedTypes()
    {
        for (String func : ImmutableList.of("min", "max")) {
            for (MongoColumnHandle column : ImmutableList.of(ARRAY_COL, ROW_COL)) {
                AggregateFunction aggregate = new AggregateFunction(
                        func,
                        column.type(),
                        ImmutableList.of(new Variable(column.baseName(), column.type())),
                        ImmutableList.of(),
                        false,
                        Optional.empty());

                Optional<MongoAccumulator> accumulator = MongoAggregationTranslator.translate(aggregate, ASSIGNMENTS, SYNTHETIC_COLUMN);
                assertThat(accumulator).isEmpty();
            }
        }
    }

    @Test
    public void testRejectionClauses()
    {
        // Distinct rejected
        AggregateFunction distinctCount = new AggregateFunction(
                "count",
                BIGINT,
                ImmutableList.of(new Variable("bigint_col", BIGINT)),
                ImmutableList.of(),
                true,
                Optional.empty());
        assertThat(MongoAggregationTranslator.translate(distinctCount, ASSIGNMENTS, SYNTHETIC_COLUMN)).isEmpty();

        // Filter rejected
        AggregateFunction filteredCount = new AggregateFunction(
                "count",
                BIGINT,
                ImmutableList.of(new Variable("bigint_col", BIGINT)),
                ImmutableList.of(),
                false,
                Optional.of(Constant.TRUE));
        assertThat(MongoAggregationTranslator.translate(filteredCount, ASSIGNMENTS, SYNTHETIC_COLUMN)).isEmpty();

        // Sort items rejected
        AggregateFunction sortedMin = new AggregateFunction(
                "min",
                BIGINT,
                ImmutableList.of(new Variable("bigint_col", BIGINT)),
                ImmutableList.of(new SortItem("bigint_col", SortOrder.ASC_NULLS_LAST)),
                false,
                Optional.empty());
        assertThat(MongoAggregationTranslator.translate(sortedMin, ASSIGNMENTS, SYNTHETIC_COLUMN)).isEmpty();
    }

    @Test
    public void testUnsupportedFunctions()
    {
        for (String unsupported : ImmutableList.of("approx_distinct", "stddev", "stddev_pop", "arbitrary", "sum_data_size")) {
            AggregateFunction aggregate = new AggregateFunction(
                    unsupported,
                    BIGINT,
                    ImmutableList.of(new Variable("bigint_col", BIGINT)),
                    ImmutableList.of(),
                    false,
                    Optional.empty());
            assertThat(MongoAggregationTranslator.translate(aggregate, ASSIGNMENTS, SYNTHETIC_COLUMN)).isEmpty();
        }
    }

    @Test
    public void testInvalidArguments()
    {
        // Multiple arguments to count
        AggregateFunction multiArgCount = new AggregateFunction(
                "count",
                BIGINT,
                ImmutableList.of(new Variable("bigint_col", BIGINT), new Variable("int_col", INTEGER)),
                ImmutableList.of(),
                false,
                Optional.empty());
        assertThat(MongoAggregationTranslator.translate(multiArgCount, ASSIGNMENTS, SYNTHETIC_COLUMN)).isEmpty();

        // Non-variable argument (Constant)
        AggregateFunction constantArgSum = new AggregateFunction(
                "sum",
                BIGINT,
                ImmutableList.of(new Constant(1L, BIGINT)),
                ImmutableList.of(),
                false,
                Optional.empty());
        assertThat(MongoAggregationTranslator.translate(constantArgSum, ASSIGNMENTS, SYNTHETIC_COLUMN)).isEmpty();

        // Missing variable in assignments
        AggregateFunction unknownVarSum = new AggregateFunction(
                "sum",
                BIGINT,
                ImmutableList.of(new Variable("unknown_col", BIGINT)),
                ImmutableList.of(),
                false,
                Optional.empty());
        assertThat(MongoAggregationTranslator.translate(unknownVarSum, ASSIGNMENTS, SYNTHETIC_COLUMN)).isEmpty();
    }
}
