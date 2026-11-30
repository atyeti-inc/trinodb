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
import io.trino.spi.type.CharType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.plugin.mongodb.ObjectIdType.OBJECT_ID;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimeType.TIME_MILLIS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.type.JsonType.JSON;
import static org.assertj.core.api.Assertions.assertThat;

public class TestMongoAggregationTranslator
{
    private static final MongoColumnHandle SYNTHETIC_COLUMN = new MongoColumnHandle("_trino_agg_0", ImmutableList.of(), BIGINT, false, false, Optional.empty());

    @Test
    public void testIsNumericType()
    {
        assertThat(MongoAggregationTranslator.isNumericType(TINYINT)).isTrue();
        assertThat(MongoAggregationTranslator.isNumericType(SMALLINT)).isTrue();
        assertThat(MongoAggregationTranslator.isNumericType(INTEGER)).isTrue();
        assertThat(MongoAggregationTranslator.isNumericType(BIGINT)).isTrue();
        assertThat(MongoAggregationTranslator.isNumericType(REAL)).isTrue();
        assertThat(MongoAggregationTranslator.isNumericType(DOUBLE)).isTrue();
        assertThat(MongoAggregationTranslator.isNumericType(DecimalType.createDecimalType(10, 2))).isTrue();
        assertThat(MongoAggregationTranslator.isNumericType(DecimalType.createDecimalType(38, 4))).isTrue();

        assertThat(MongoAggregationTranslator.isNumericType(VARCHAR)).isFalse();
        assertThat(MongoAggregationTranslator.isNumericType(BOOLEAN)).isFalse();
        assertThat(MongoAggregationTranslator.isNumericType(DATE)).isFalse();
        assertThat(MongoAggregationTranslator.isNumericType(OBJECT_ID)).isFalse();
    }

    @Test
    public void testIsComparableType()
    {
        assertThat(MongoAggregationTranslator.isComparableType(TINYINT)).isTrue();
        assertThat(MongoAggregationTranslator.isComparableType(BIGINT)).isTrue();
        assertThat(MongoAggregationTranslator.isComparableType(DOUBLE)).isTrue();
        assertThat(MongoAggregationTranslator.isComparableType(BOOLEAN)).isTrue();
        assertThat(MongoAggregationTranslator.isComparableType(DATE)).isTrue();
        assertThat(MongoAggregationTranslator.isComparableType(TIME_MILLIS)).isTrue();
        assertThat(MongoAggregationTranslator.isComparableType(TIMESTAMP_MILLIS)).isTrue();
        assertThat(MongoAggregationTranslator.isComparableType(TIMESTAMP_TZ_MILLIS)).isTrue();
        assertThat(MongoAggregationTranslator.isComparableType(OBJECT_ID)).isTrue();
        assertThat(MongoAggregationTranslator.isComparableType(CharType.createCharType(10))).isTrue();
        assertThat(MongoAggregationTranslator.isComparableType(VARCHAR)).isTrue();

        assertThat(MongoAggregationTranslator.isComparableType(JSON)).isFalse();
        assertThat(MongoAggregationTranslator.isComparableType(RowType.anonymousRow(BIGINT))).isFalse();
    }

    @Test
    public void testTranslateCountStar()
    {
        AggregateFunction countStar = new AggregateFunction(
                "count",
                BIGINT,
                ImmutableList.of(),
                ImmutableList.of(),
                false,
                Optional.empty());

        Optional<MongoAccumulator> result = MongoAggregationTranslator.translate(countStar, ImmutableMap.of(), SYNTHETIC_COLUMN);

        assertThat(result).isPresent();
        assertThat(result.get()).isEqualTo(new MongoAccumulator(SYNTHETIC_COLUMN, "count", ImmutableList.of(), false));
    }

    @Test
    public void testTranslateCountColumn()
    {
        MongoColumnHandle column = new MongoColumnHandle("col", ImmutableList.of(), VARCHAR, false, false, Optional.empty());
        Map<String, ColumnHandle> assignments = ImmutableMap.of("col", column);

        AggregateFunction countCol = new AggregateFunction(
                "COUNT",
                BIGINT,
                ImmutableList.of(new Variable("col", VARCHAR)),
                ImmutableList.of(),
                false,
                Optional.empty());

        Optional<MongoAccumulator> result = MongoAggregationTranslator.translate(countCol, assignments, SYNTHETIC_COLUMN);

        assertThat(result).isPresent();
        assertThat(result.get()).isEqualTo(new MongoAccumulator(SYNTHETIC_COLUMN, "count", ImmutableList.of(column), false));
    }

    @Test
    public void testTranslateSumAndAvgSupportedNumericTypes()
    {
        List<Type> numericTypes = ImmutableList.of(
                TINYINT,
                SMALLINT,
                INTEGER,
                BIGINT,
                REAL,
                DOUBLE,
                DecimalType.createDecimalType(10, 2));

        for (Type type : numericTypes) {
            MongoColumnHandle column = new MongoColumnHandle("num_col", ImmutableList.of(), type, false, false, Optional.empty());
            Map<String, ColumnHandle> assignments = ImmutableMap.of("num_col", column);

            // SUM
            AggregateFunction sumFunc = new AggregateFunction(
                    "sum",
                    type,
                    ImmutableList.of(new Variable("num_col", type)),
                    ImmutableList.of(),
                    false,
                    Optional.empty());

            Optional<MongoAccumulator> sumResult = MongoAggregationTranslator.translate(sumFunc, assignments, SYNTHETIC_COLUMN);
            assertThat(sumResult).as("SUM for " + type).isPresent();
            assertThat(sumResult.get()).isEqualTo(new MongoAccumulator(SYNTHETIC_COLUMN, "sum", ImmutableList.of(column), false));

            // AVG
            AggregateFunction avgFunc = new AggregateFunction(
                    "avg",
                    DOUBLE,
                    ImmutableList.of(new Variable("num_col", type)),
                    ImmutableList.of(),
                    false,
                    Optional.empty());

            Optional<MongoAccumulator> avgResult = MongoAggregationTranslator.translate(avgFunc, assignments, SYNTHETIC_COLUMN);
            assertThat(avgResult).as("AVG for " + type).isPresent();
            assertThat(avgResult.get()).isEqualTo(new MongoAccumulator(SYNTHETIC_COLUMN, "avg", ImmutableList.of(column), false));
        }
    }

    @Test
    public void testTranslateSumAndAvgUnsupportedTypes()
    {
        List<Type> unsupportedTypes = ImmutableList.of(VARCHAR, BOOLEAN, DATE, OBJECT_ID);

        for (Type type : unsupportedTypes) {
            MongoColumnHandle column = new MongoColumnHandle("col", ImmutableList.of(), type, false, false, Optional.empty());
            Map<String, ColumnHandle> assignments = ImmutableMap.of("col", column);

            AggregateFunction sumFunc = new AggregateFunction(
                    "sum",
                    type,
                    ImmutableList.of(new Variable("col", type)),
                    ImmutableList.of(),
                    false,
                    Optional.empty());
            assertThat(MongoAggregationTranslator.translate(sumFunc, assignments, SYNTHETIC_COLUMN)).isEmpty();

            AggregateFunction avgFunc = new AggregateFunction(
                    "avg",
                    DOUBLE,
                    ImmutableList.of(new Variable("col", type)),
                    ImmutableList.of(),
                    false,
                    Optional.empty());
            assertThat(MongoAggregationTranslator.translate(avgFunc, assignments, SYNTHETIC_COLUMN)).isEmpty();
        }
    }

    @Test
    public void testTranslateMinMaxComparableTypes()
    {
        List<Type> comparableTypes = ImmutableList.of(
                BIGINT,
                DOUBLE,
                VARCHAR,
                DATE,
                TIMESTAMP_MILLIS,
                BOOLEAN,
                OBJECT_ID);

        for (Type type : comparableTypes) {
            MongoColumnHandle column = new MongoColumnHandle("comp_col", ImmutableList.of(), type, false, false, Optional.empty());
            Map<String, ColumnHandle> assignments = ImmutableMap.of("comp_col", column);

            AggregateFunction minFunc = new AggregateFunction(
                    "min",
                    type,
                    ImmutableList.of(new Variable("comp_col", type)),
                    ImmutableList.of(),
                    false,
                    Optional.empty());

            Optional<MongoAccumulator> minResult = MongoAggregationTranslator.translate(minFunc, assignments, SYNTHETIC_COLUMN);
            assertThat(minResult).as("MIN for " + type).isPresent();
            assertThat(minResult.get()).isEqualTo(new MongoAccumulator(SYNTHETIC_COLUMN, "min", ImmutableList.of(column), false));

            AggregateFunction maxFunc = new AggregateFunction(
                    "max",
                    type,
                    ImmutableList.of(new Variable("comp_col", type)),
                    ImmutableList.of(),
                    false,
                    Optional.empty());

            Optional<MongoAccumulator> maxResult = MongoAggregationTranslator.translate(maxFunc, assignments, SYNTHETIC_COLUMN);
            assertThat(maxResult).as("MAX for " + type).isPresent();
            assertThat(maxResult.get()).isEqualTo(new MongoAccumulator(SYNTHETIC_COLUMN, "max", ImmutableList.of(column), false));
        }
    }

    @Test
    public void testTranslateMinMaxUnsupportedTypes()
    {
        List<Type> unsupportedTypes = ImmutableList.of(JSON, RowType.anonymousRow(BIGINT));

        for (Type type : unsupportedTypes) {
            MongoColumnHandle column = new MongoColumnHandle("col", ImmutableList.of(), type, false, false, Optional.empty());
            Map<String, ColumnHandle> assignments = ImmutableMap.of("col", column);

            AggregateFunction minFunc = new AggregateFunction(
                    "min",
                    type,
                    ImmutableList.of(new Variable("col", type)),
                    ImmutableList.of(),
                    false,
                    Optional.empty());
            assertThat(MongoAggregationTranslator.translate(minFunc, assignments, SYNTHETIC_COLUMN)).isEmpty();

            AggregateFunction maxFunc = new AggregateFunction(
                    "max",
                    type,
                    ImmutableList.of(new Variable("col", type)),
                    ImmutableList.of(),
                    false,
                    Optional.empty());
            assertThat(MongoAggregationTranslator.translate(maxFunc, assignments, SYNTHETIC_COLUMN)).isEmpty();
        }
    }

    @Test
    public void testRejectDistinct()
    {
        MongoColumnHandle column = new MongoColumnHandle("col", ImmutableList.of(), BIGINT, false, false, Optional.empty());
        Map<String, ColumnHandle> assignments = ImmutableMap.of("col", column);

        AggregateFunction distinctCount = new AggregateFunction(
                "count",
                BIGINT,
                ImmutableList.of(new Variable("col", BIGINT)),
                ImmutableList.of(),
                true,
                Optional.empty());

        assertThat(MongoAggregationTranslator.translate(distinctCount, assignments, SYNTHETIC_COLUMN)).isEmpty();
    }

    @Test
    public void testRejectFilter()
    {
        MongoColumnHandle column = new MongoColumnHandle("col", ImmutableList.of(), BIGINT, false, false, Optional.empty());
        Map<String, ColumnHandle> assignments = ImmutableMap.of("col", column);

        AggregateFunction filteredCount = new AggregateFunction(
                "count",
                BIGINT,
                ImmutableList.of(new Variable("col", BIGINT)),
                ImmutableList.of(),
                false,
                Optional.of(Constant.TRUE));

        assertThat(MongoAggregationTranslator.translate(filteredCount, assignments, SYNTHETIC_COLUMN)).isEmpty();
    }

    @Test
    public void testRejectSortItems()
    {
        MongoColumnHandle column = new MongoColumnHandle("col", ImmutableList.of(), BIGINT, false, false, Optional.empty());
        Map<String, ColumnHandle> assignments = ImmutableMap.of("col", column);

        AggregateFunction orderedCount = new AggregateFunction(
                "count",
                BIGINT,
                ImmutableList.of(new Variable("col", BIGINT)),
                ImmutableList.of(new SortItem("col", SortOrder.ASC_NULLS_LAST)),
                false,
                Optional.empty());

        assertThat(MongoAggregationTranslator.translate(orderedCount, assignments, SYNTHETIC_COLUMN)).isEmpty();
    }

    @Test
    public void testRejectUnknownFunction()
    {
        MongoColumnHandle column = new MongoColumnHandle("col", ImmutableList.of(), BIGINT, false, false, Optional.empty());
        Map<String, ColumnHandle> assignments = ImmutableMap.of("col", column);

        AggregateFunction approxDistinct = new AggregateFunction(
                "approx_distinct",
                BIGINT,
                ImmutableList.of(new Variable("col", BIGINT)),
                ImmutableList.of(),
                false,
                Optional.empty());

        assertThat(MongoAggregationTranslator.translate(approxDistinct, assignments, SYNTHETIC_COLUMN)).isEmpty();
    }

    @Test
    public void testRejectNonVariableArgumentOrMissingAssignment()
    {
        MongoColumnHandle column = new MongoColumnHandle("col", ImmutableList.of(), BIGINT, false, false, Optional.empty());
        Map<String, ColumnHandle> assignments = ImmutableMap.of("col", column);

        // Constant argument
        AggregateFunction constantArg = new AggregateFunction(
                "count",
                BIGINT,
                ImmutableList.of(new Constant(utf8Slice("test"), VARCHAR)),
                ImmutableList.of(),
                false,
                Optional.empty());
        assertThat(MongoAggregationTranslator.translate(constantArg, assignments, SYNTHETIC_COLUMN)).isEmpty();

        // Variable missing from assignments
        AggregateFunction missingArg = new AggregateFunction(
                "count",
                BIGINT,
                ImmutableList.of(new Variable("missing_col", BIGINT)),
                ImmutableList.of(),
                false,
                Optional.empty());
        assertThat(MongoAggregationTranslator.translate(missingArg, assignments, SYNTHETIC_COLUMN)).isEmpty();

        // More than 1 argument for count
        AggregateFunction multiArgCount = new AggregateFunction(
                "count",
                BIGINT,
                ImmutableList.of(new Variable("col", BIGINT), new Variable("col", BIGINT)),
                ImmutableList.of(),
                false,
                Optional.empty());
        assertThat(MongoAggregationTranslator.translate(multiArgCount, assignments, SYNTHETIC_COLUMN)).isEmpty();
    }
}
