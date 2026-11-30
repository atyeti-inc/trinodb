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
import io.trino.spi.connector.AggregateFunction;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Variable;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;

import java.util.Map;
import java.util.Optional;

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
import static java.util.Locale.ENGLISH;

final class MongoAggregationTranslator
{
    private MongoAggregationTranslator() {}

    public static boolean isNumericType(Type type)
    {
        return TINYINT.equals(type)
                || SMALLINT.equals(type)
                || INTEGER.equals(type)
                || BIGINT.equals(type)
                || REAL.equals(type)
                || DOUBLE.equals(type)
                || type instanceof DecimalType;
    }

    public static boolean isComparableType(Type type)
    {
        return isNumericType(type)
                || BOOLEAN.equals(type)
                || DATE.equals(type)
                || TIME_MILLIS.equals(type)
                || TIMESTAMP_MILLIS.equals(type)
                || TIMESTAMP_TZ_MILLIS.equals(type)
                || type instanceof ObjectIdType
                || type instanceof CharType
                || type instanceof VarcharType;
    }

    public static Optional<MongoAccumulator> translate(AggregateFunction function, Map<String, ColumnHandle> assignments, MongoColumnHandle projectedColumn)
    {
        if (function.isDistinct() || function.getFilter().isPresent() || !function.getSortItems().isEmpty()) {
            return Optional.empty();
        }

        String functionName = function.getFunctionName().toLowerCase(ENGLISH);
        return switch (functionName) {
            case "count" -> translateCount(function, assignments, projectedColumn);
            case "sum", "avg" -> translateNumericAggregation(functionName, function, assignments, projectedColumn);
            case "min", "max" -> translateComparableAggregation(functionName, function, assignments, projectedColumn);
            default -> Optional.empty();
        };
    }

    private static Optional<MongoAccumulator> translateCount(AggregateFunction function, Map<String, ColumnHandle> assignments, MongoColumnHandle projectedColumn)
    {
        if (function.getArguments().isEmpty()) {
            return Optional.of(new MongoAccumulator(projectedColumn, "count", ImmutableList.of(), false));
        }

        if (function.getArguments().size() == 1) {
            ConnectorExpression argument = function.getArguments().get(0);
            if (argument instanceof Variable variable) {
                ColumnHandle columnHandle = assignments.get(variable.getName());
                if (columnHandle instanceof MongoColumnHandle mongoColumnHandle) {
                    return Optional.of(new MongoAccumulator(projectedColumn, "count", ImmutableList.of(mongoColumnHandle), false));
                }
            }
        }

        return Optional.empty();
    }

    private static Optional<MongoAccumulator> translateNumericAggregation(String functionName, AggregateFunction function, Map<String, ColumnHandle> assignments, MongoColumnHandle projectedColumn)
    {
        if (function.getArguments().size() != 1) {
            return Optional.empty();
        }

        ConnectorExpression argument = function.getArguments().get(0);
        if (!(argument instanceof Variable variable)) {
            return Optional.empty();
        }

        ColumnHandle columnHandle = assignments.get(variable.getName());
        if (!(columnHandle instanceof MongoColumnHandle mongoColumnHandle)) {
            return Optional.empty();
        }

        if (!isNumericType(mongoColumnHandle.type())) {
            return Optional.empty();
        }

        return Optional.of(new MongoAccumulator(projectedColumn, functionName, ImmutableList.of(mongoColumnHandle), false));
    }

    private static Optional<MongoAccumulator> translateComparableAggregation(String functionName, AggregateFunction function, Map<String, ColumnHandle> assignments, MongoColumnHandle projectedColumn)
    {
        if (function.getArguments().size() != 1) {
            return Optional.empty();
        }

        ConnectorExpression argument = function.getArguments().get(0);
        if (!(argument instanceof Variable variable)) {
            return Optional.empty();
        }

        ColumnHandle columnHandle = assignments.get(variable.getName());
        if (!(columnHandle instanceof MongoColumnHandle mongoColumnHandle)) {
            return Optional.empty();
        }

        if (!isComparableType(mongoColumnHandle.type())) {
            return Optional.empty();
        }

        return Optional.of(new MongoAccumulator(projectedColumn, functionName, ImmutableList.of(mongoColumnHandle), false));
    }
}
