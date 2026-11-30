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
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Type;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.plugin.mongodb.TypeUtils.isPushdownSupportedType;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TinyintType.TINYINT;
import static java.util.Objects.requireNonNull;

final class MongoAggregationTranslator
{
    public static final String COUNT = "count";
    public static final String SUM = "sum";
    public static final String AVG = "avg";
    public static final String MIN = "min";
    public static final String MAX = "max";

    private MongoAggregationTranslator() {}

    public static Optional<MongoAccumulator> translate(
            AggregateFunction aggregate,
            Map<String, ColumnHandle> assignments,
            MongoColumnHandle projectedColumn)
    {
        requireNonNull(aggregate, "aggregate is null");
        requireNonNull(assignments, "assignments is null");
        requireNonNull(projectedColumn, "projectedColumn is null");

        if (aggregate.isDistinct() || aggregate.getFilter().isPresent() || !aggregate.getSortItems().isEmpty()) {
            return Optional.empty();
        }

        String functionName = aggregate.getFunctionName();
        List<ConnectorExpression> arguments = aggregate.getArguments();

        if (COUNT.equals(functionName)) {
            if (arguments.isEmpty()) {
                return Optional.of(new MongoAccumulator(projectedColumn, COUNT, ImmutableList.of(), false));
            }
            if (arguments.size() == 1) {
                return resolveArgumentColumn(arguments.getFirst(), assignments)
                        .map(column -> new MongoAccumulator(projectedColumn, COUNT, ImmutableList.of(column), false));
            }
            return Optional.empty();
        }

        if (SUM.equals(functionName)) {
            if (arguments.size() != 1) {
                return Optional.empty();
            }
            return resolveArgumentColumn(arguments.getFirst(), assignments)
                    .filter(column -> isNumericType(column.type()))
                    .map(column -> new MongoAccumulator(projectedColumn, SUM, ImmutableList.of(column), false));
        }

        if (AVG.equals(functionName)) {
            if (arguments.size() != 1) {
                return Optional.empty();
            }
            return resolveArgumentColumn(arguments.getFirst(), assignments)
                    .filter(column -> isNumericType(column.type()))
                    .map(column -> new MongoAccumulator(projectedColumn, AVG, ImmutableList.of(column), false));
        }

        if (MIN.equals(functionName) || MAX.equals(functionName)) {
            if (arguments.size() != 1) {
                return Optional.empty();
            }
            return resolveArgumentColumn(arguments.getFirst(), assignments)
                    .filter(column -> column.type().isOrderable() && isPushdownSupportedType(column.type()))
                    .map(column -> new MongoAccumulator(projectedColumn, functionName, ImmutableList.of(column), false));
        }

        return Optional.empty();
    }

    private static Optional<MongoColumnHandle> resolveArgumentColumn(ConnectorExpression argument, Map<String, ColumnHandle> assignments)
    {
        if (!(argument instanceof Variable variable)) {
            return Optional.empty();
        }
        ColumnHandle columnHandle = assignments.get(variable.getName());
        if (columnHandle instanceof MongoColumnHandle mongoColumnHandle && mongoColumnHandle.isBaseColumn()) {
            return Optional.of(mongoColumnHandle);
        }
        return Optional.empty();
    }

    private static boolean isNumericType(Type type)
    {
        return type.equals(TINYINT)
                || type.equals(SMALLINT)
                || type.equals(INTEGER)
                || type.equals(BIGINT)
                || type.equals(REAL)
                || type.equals(DOUBLE)
                || type instanceof DecimalType;
    }
}
