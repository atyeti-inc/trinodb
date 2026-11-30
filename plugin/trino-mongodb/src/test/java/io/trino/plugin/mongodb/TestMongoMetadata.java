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
import com.google.common.collect.ImmutableSet;
import io.trino.spi.connector.AggregateFunction;
import io.trino.spi.connector.AggregationApplicationResult;
import io.trino.spi.connector.Assignment;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.connector.LimitApplicationResult;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.SortItem;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.expression.Constant;
import io.trino.spi.expression.Variable;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.testing.TestingConnectorSession;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.plugin.mongodb.MongoSessionProperties.AGGREGATION_PUSHDOWN_ENABLED;
import static io.trino.plugin.mongodb.ObjectIdType.OBJECT_ID;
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
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
public class TestMongoMetadata
{
    private static final MongoSessionProperties SESSION_PROPERTIES = new MongoSessionProperties(new MongoClientConfig());
    private static final ConnectorSession SESSION = TestingConnectorSession.builder()
            .setPropertyMetadata(SESSION_PROPERTIES.getSessionProperties())
            .build();
    private static final ConnectorSession DISABLED_SESSION = TestingConnectorSession.builder()
            .setPropertyMetadata(SESSION_PROPERTIES.getSessionProperties())
            .setPropertyValues(ImmutableMap.of(AGGREGATION_PUSHDOWN_ENABLED, false))
            .build();

    private MongoSession mongoSession;
    private MongoMetadata metadata;

    @BeforeAll
    public void setUp()
    {
        mongoSession = new MongoSession(TESTING_TYPE_MANAGER, () -> {
            throw new UnsupportedOperationException();
        }, new MongoClientConfig());
        metadata = new MongoMetadata(mongoSession);
    }

    @Test
    public void testApplyFilterRejectedWhenAggregationPresent()
    {
        SchemaTableName schemaTableName = new SchemaTableName("schema", "table");
        RemoteTableName remoteTableName = new RemoteTableName("schema", "table");
        MongoColumnHandle groupCol = new MongoColumnHandle("region", ImmutableList.of(), VARCHAR, false, false, Optional.empty());
        MongoColumnHandle countCol = new MongoColumnHandle("cnt", ImmutableList.of(), BIGINT, false, false, Optional.empty());
        MongoAccumulator accumulator = new MongoAccumulator(countCol, "count", ImmutableList.of(), false);
        MongoAggregation aggregation = MongoAggregation.singleGroupingSet(ImmutableList.of(groupCol), ImmutableList.of(accumulator));

        MongoTableHandle aggregatedHandle = new MongoTableHandle(
                schemaTableName,
                remoteTableName,
                Optional.empty(),
                TupleDomain.all(),
                ImmutableSet.of(groupCol, countCol),
                OptionalInt.empty(),
                Optional.of(aggregation));

        Constraint constraint = new Constraint(TupleDomain.withColumnDomains(
                ImmutableMap.of(groupCol, Domain.singleValue(VARCHAR, utf8Slice("APAC")))));

        Optional<ConstraintApplicationResult<ConnectorTableHandle>> result =
                metadata.applyFilter(TestingConnectorSession.SESSION, aggregatedHandle, constraint);

        assertThat(result).isEmpty();
    }

    @Test
    public void testApplyFilterAllowedWithoutAggregation()
    {
        SchemaTableName schemaTableName = new SchemaTableName("schema", "table");
        RemoteTableName remoteTableName = new RemoteTableName("schema", "table");
        MongoColumnHandle column = new MongoColumnHandle("region", ImmutableList.of(), VARCHAR, false, false, Optional.empty());

        MongoTableHandle handle = new MongoTableHandle(
                schemaTableName,
                remoteTableName,
                Optional.empty(),
                TupleDomain.all(),
                ImmutableSet.of(column),
                OptionalInt.empty(),
                Optional.empty());

        Domain domain = Domain.singleValue(VARCHAR, utf8Slice("APAC"));
        Constraint constraint = new Constraint(TupleDomain.withColumnDomains(ImmutableMap.of(column, domain)));

        Optional<ConstraintApplicationResult<ConnectorTableHandle>> result =
                metadata.applyFilter(TestingConnectorSession.SESSION, handle, constraint);

        assertThat(result).isPresent();
        MongoTableHandle filteredHandle = (MongoTableHandle) result.get().getHandle();
        assertThat(filteredHandle.constraint()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of((ColumnHandle) column, domain)));
        assertThat(filteredHandle.aggregation()).isEmpty();
    }

    @Test
    public void testApplyLimitPreservesAggregation()
    {
        SchemaTableName schemaTableName = new SchemaTableName("schema", "table");
        RemoteTableName remoteTableName = new RemoteTableName("schema", "table");
        MongoColumnHandle groupCol = new MongoColumnHandle("region", ImmutableList.of(), VARCHAR, false, false, Optional.empty());
        MongoColumnHandle countCol = new MongoColumnHandle("cnt", ImmutableList.of(), BIGINT, false, false, Optional.empty());
        MongoAccumulator accumulator = new MongoAccumulator(countCol, "count", ImmutableList.of(), false);
        MongoAggregation aggregation = MongoAggregation.singleGroupingSet(ImmutableList.of(groupCol), ImmutableList.of(accumulator));

        MongoTableHandle aggregatedHandle = new MongoTableHandle(
                schemaTableName,
                remoteTableName,
                Optional.empty(),
                TupleDomain.all(),
                ImmutableSet.of(groupCol, countCol),
                OptionalInt.empty(),
                Optional.of(aggregation));

        Optional<LimitApplicationResult<ConnectorTableHandle>> result =
                metadata.applyLimit(TestingConnectorSession.SESSION, aggregatedHandle, 25);

        assertThat(result).isPresent();
        MongoTableHandle limitedHandle = (MongoTableHandle) result.get().getHandle();
        assertThat(limitedHandle.limit()).hasValue(25);
        assertThat(limitedHandle.aggregation()).isEqualTo(Optional.of(aggregation));
    }

    @Test
    public void testApplyAggregationDisabledBySession()
    {
        MongoTableHandle handle = createTableHandle();
        Optional<AggregationApplicationResult<ConnectorTableHandle>> result = metadata.applyAggregation(
                DISABLED_SESSION,
                handle,
                ImmutableList.of(countStar()),
                ImmutableMap.of(),
                ImmutableList.of(ImmutableList.of()));

        assertThat(result).isEmpty();
    }

    @Test
    public void testApplyAggregationIdempotency()
    {
        MongoColumnHandle countCol = createColumnHandle("cnt", BIGINT);
        MongoAccumulator accumulator = new MongoAccumulator(countCol, "count", ImmutableList.of(), false);
        MongoAggregation aggregation = MongoAggregation.singleGroupingSet(ImmutableList.of(), ImmutableList.of(accumulator));
        MongoTableHandle handle = createTableHandle().withAggregation(aggregation);

        Optional<AggregationApplicationResult<ConnectorTableHandle>> result = metadata.applyAggregation(
                SESSION,
                handle,
                ImmutableList.of(countStar()),
                ImmutableMap.of(),
                ImmutableList.of(ImmutableList.of()));

        assertThat(result).isEmpty();
    }

    @Test
    public void testApplyAggregationRejectsExistingLimit()
    {
        MongoTableHandle handle = createTableHandle().withLimit(OptionalInt.of(10));

        Optional<AggregationApplicationResult<ConnectorTableHandle>> result = metadata.applyAggregation(
                SESSION,
                handle,
                ImmutableList.of(countStar()),
                ImmutableMap.of(),
                ImmutableList.of(ImmutableList.of()));

        assertThat(result).isEmpty();
    }

    @Test
    public void testApplyAggregationRejectsMultipleGroupingSets()
    {
        MongoTableHandle handle = createTableHandle();
        MongoColumnHandle col1 = createColumnHandle("col1", VARCHAR);
        MongoColumnHandle col2 = createColumnHandle("col2", VARCHAR);

        Optional<AggregationApplicationResult<ConnectorTableHandle>> result = metadata.applyAggregation(
                SESSION,
                handle,
                ImmutableList.of(countStar()),
                ImmutableMap.of("col1", col1, "col2", col2),
                ImmutableList.of(ImmutableList.of(col1), ImmutableList.of(col2)));

        assertThat(result).isEmpty();
    }

    @Test
    public void testApplyAggregationEmptyGroupingAndAggregates()
    {
        MongoTableHandle handle = createTableHandle();

        Optional<AggregationApplicationResult<ConnectorTableHandle>> result = metadata.applyAggregation(
                SESSION,
                handle,
                ImmutableList.of(),
                ImmutableMap.of(),
                ImmutableList.of(ImmutableList.of()));

        assertThat(result).isEmpty();
    }

    @Test
    public void testApplyAggregationRejectsUnsupportedGroupingColumn()
    {
        MongoTableHandle handle = createTableHandle();
        MongoColumnHandle unsupportedCol = createColumnHandle("row_col", RowType.anonymousRow(BIGINT));

        Optional<AggregationApplicationResult<ConnectorTableHandle>> result = metadata.applyAggregation(
                SESSION,
                handle,
                ImmutableList.of(countStar()),
                ImmutableMap.of("row_col", unsupportedCol),
                ImmutableList.of(ImmutableList.of(unsupportedCol)));

        assertThat(result).isEmpty();
    }

    @Test
    public void testApplyAggregationRejectsDistinct()
    {
        MongoTableHandle handle = createTableHandle();
        MongoColumnHandle col = createColumnHandle("col", BIGINT);
        AggregateFunction distinctCount = new AggregateFunction(
                "count",
                BIGINT,
                ImmutableList.of(new Variable("col", BIGINT)),
                ImmutableList.of(),
                true,
                Optional.empty());

        Optional<AggregationApplicationResult<ConnectorTableHandle>> result = metadata.applyAggregation(
                SESSION,
                handle,
                ImmutableList.of(distinctCount),
                ImmutableMap.of("col", col),
                ImmutableList.of(ImmutableList.of()));

        assertThat(result).isEmpty();
    }

    @Test
    public void testApplyAggregationRejectsFilter()
    {
        MongoTableHandle handle = createTableHandle();
        MongoColumnHandle col = createColumnHandle("col", BIGINT);
        AggregateFunction filteredCount = new AggregateFunction(
                "count",
                BIGINT,
                ImmutableList.of(new Variable("col", BIGINT)),
                ImmutableList.of(),
                false,
                Optional.of(new Constant(true, BOOLEAN)));

        Optional<AggregationApplicationResult<ConnectorTableHandle>> result = metadata.applyAggregation(
                SESSION,
                handle,
                ImmutableList.of(filteredCount),
                ImmutableMap.of("col", col),
                ImmutableList.of(ImmutableList.of()));

        assertThat(result).isEmpty();
    }

    @Test
    public void testApplyAggregationRejectsSort()
    {
        MongoTableHandle handle = createTableHandle();
        MongoColumnHandle col = createColumnHandle("col", BIGINT);
        AggregateFunction sortedCount = new AggregateFunction(
                "count",
                BIGINT,
                ImmutableList.of(new Variable("col", BIGINT)),
                ImmutableList.of(new SortItem("col", SortOrder.ASC_NULLS_LAST)),
                false,
                Optional.empty());

        Optional<AggregationApplicationResult<ConnectorTableHandle>> result = metadata.applyAggregation(
                SESSION,
                handle,
                ImmutableList.of(sortedCount),
                ImmutableMap.of("col", col),
                ImmutableList.of(ImmutableList.of()));

        assertThat(result).isEmpty();
    }

    @Test
    public void testApplyAggregationGlobalAggregationCountStar()
    {
        MongoTableHandle handle = createTableHandle();

        Optional<AggregationApplicationResult<ConnectorTableHandle>> result = metadata.applyAggregation(
                SESSION,
                handle,
                ImmutableList.of(countStar()),
                ImmutableMap.of(),
                ImmutableList.of(ImmutableList.of()));

        assertThat(result).isPresent();
        AggregationApplicationResult<ConnectorTableHandle> appResult = result.get();
        MongoTableHandle newHandle = (MongoTableHandle) appResult.getHandle();

        assertThat(newHandle.aggregation()).isPresent();
        MongoAggregation aggregation = newHandle.aggregation().get();
        assertThat(aggregation.groupingSets()).containsExactly(ImmutableList.of());
        assertThat(aggregation.accumulators()).hasSize(1);

        MongoAccumulator accumulator = aggregation.accumulators().getFirst();
        assertThat(accumulator.functionName()).isEqualTo("count");
        assertThat(accumulator.arguments()).isEmpty();
        assertThat(accumulator.distinct()).isFalse();
        assertThat(accumulator.projectedColumn().baseName()).isEqualTo("_mfgnrtd_0");
        assertThat(accumulator.projectedColumn().type()).isEqualTo(BIGINT);

        assertThat(appResult.getProjections()).containsExactly(new Variable("_mfgnrtd_0", BIGINT));
        assertThat(appResult.getAssignments()).hasSize(1);
        Assignment assignment = appResult.getAssignments().getFirst();
        assertThat(assignment.getVariable()).isEqualTo("_mfgnrtd_0");
        assertThat(assignment.getType()).isEqualTo(BIGINT);
        assertThat(assignment.getColumn()).isEqualTo(accumulator.projectedColumn());

        assertThat(newHandle.projectedColumns()).containsExactly(accumulator.projectedColumn());
    }

    @Test
    public void testApplyAggregationCountColumn()
    {
        MongoTableHandle handle = createTableHandle();
        MongoColumnHandle col = createColumnHandle("region", VARCHAR);

        Optional<AggregationApplicationResult<ConnectorTableHandle>> result = metadata.applyAggregation(
                SESSION,
                handle,
                ImmutableList.of(aggregateFunction("count", BIGINT, "region", VARCHAR)),
                ImmutableMap.of("region", col),
                ImmutableList.of(ImmutableList.of()));

        assertThat(result).isPresent();
        AggregationApplicationResult<ConnectorTableHandle> appResult = result.get();
        MongoTableHandle newHandle = (MongoTableHandle) appResult.getHandle();

        MongoAggregation aggregation = newHandle.aggregation().orElseThrow();
        assertThat(aggregation.accumulators()).hasSize(1);
        MongoAccumulator accumulator = aggregation.accumulators().getFirst();
        assertThat(accumulator.functionName()).isEqualTo("count");
        assertThat(accumulator.arguments()).containsExactly(col);
    }

    @Test
    public void testApplyAggregationNumericSumAndAvg()
    {
        List<Type> numericTypes = ImmutableList.of(
                BIGINT,
                INTEGER,
                SMALLINT,
                TINYINT,
                REAL,
                DOUBLE,
                DecimalType.createDecimalType(10, 2),
                DecimalType.createDecimalType(38, 2));

        for (Type type : numericTypes) {
            MongoTableHandle handle = createTableHandle();
            MongoColumnHandle col = createColumnHandle("num_col", type);

            // Test SUM
            Optional<AggregationApplicationResult<ConnectorTableHandle>> sumResult = metadata.applyAggregation(
                    SESSION,
                    handle,
                    ImmutableList.of(aggregateFunction("sum", type, "num_col", type)),
                    ImmutableMap.of("num_col", col),
                    ImmutableList.of(ImmutableList.of()));

            assertThat(sumResult).as("SUM pushdown for type %s", type).isPresent();
            MongoAccumulator sumAccumulator = ((MongoTableHandle) sumResult.get().getHandle())
                    .aggregation().orElseThrow().accumulators().getFirst();
            assertThat(sumAccumulator.functionName()).isEqualTo("sum");
            assertThat(sumAccumulator.arguments()).containsExactly(col);

            // Test AVG
            Optional<AggregationApplicationResult<ConnectorTableHandle>> avgResult = metadata.applyAggregation(
                    SESSION,
                    handle,
                    ImmutableList.of(aggregateFunction("avg", DOUBLE, "num_col", type)),
                    ImmutableMap.of("num_col", col),
                    ImmutableList.of(ImmutableList.of()));

            assertThat(avgResult).as("AVG pushdown for type %s", type).isPresent();
            MongoAccumulator avgAccumulator = ((MongoTableHandle) avgResult.get().getHandle())
                    .aggregation().orElseThrow().accumulators().getFirst();
            assertThat(avgAccumulator.functionName()).isEqualTo("avg");
            assertThat(avgAccumulator.arguments()).containsExactly(col);
        }
    }

    @Test
    public void testApplyAggregationRejectsNonNumericSumAndAvg()
    {
        List<Type> nonNumericTypes = ImmutableList.of(VARCHAR, BOOLEAN, DATE, TIMESTAMP_MILLIS);

        for (Type type : nonNumericTypes) {
            MongoTableHandle handle = createTableHandle();
            MongoColumnHandle col = createColumnHandle("non_num_col", type);

            Optional<AggregationApplicationResult<ConnectorTableHandle>> sumResult = metadata.applyAggregation(
                    SESSION,
                    handle,
                    ImmutableList.of(aggregateFunction("sum", type, "non_num_col", type)),
                    ImmutableMap.of("non_num_col", col),
                    ImmutableList.of(ImmutableList.of()));
            assertThat(sumResult).as("SUM rejection for non-numeric type %s", type).isEmpty();

            Optional<AggregationApplicationResult<ConnectorTableHandle>> avgResult = metadata.applyAggregation(
                    SESSION,
                    handle,
                    ImmutableList.of(aggregateFunction("avg", DOUBLE, "non_num_col", type)),
                    ImmutableMap.of("non_num_col", col),
                    ImmutableList.of(ImmutableList.of()));
            assertThat(avgResult).as("AVG rejection for non-numeric type %s", type).isEmpty();
        }
    }

    @Test
    public void testApplyAggregationMinMax()
    {
        List<Type> supportedTypes = ImmutableList.of(
                BIGINT,
                INTEGER,
                DOUBLE,
                VARCHAR,
                BOOLEAN,
                DATE,
                TIMESTAMP_MILLIS,
                OBJECT_ID);

        for (Type type : supportedTypes) {
            MongoTableHandle handle = createTableHandle();
            MongoColumnHandle col = createColumnHandle("col", type);

            // MIN
            Optional<AggregationApplicationResult<ConnectorTableHandle>> minResult = metadata.applyAggregation(
                    SESSION,
                    handle,
                    ImmutableList.of(aggregateFunction("min", type, "col", type)),
                    ImmutableMap.of("col", col),
                    ImmutableList.of(ImmutableList.of()));
            assertThat(minResult).as("MIN pushdown for type %s", type).isPresent();
            MongoAccumulator minAccumulator = ((MongoTableHandle) minResult.get().getHandle())
                    .aggregation().orElseThrow().accumulators().getFirst();
            assertThat(minAccumulator.functionName()).isEqualTo("min");
            assertThat(minAccumulator.arguments()).containsExactly(col);

            // MAX
            Optional<AggregationApplicationResult<ConnectorTableHandle>> maxResult = metadata.applyAggregation(
                    SESSION,
                    handle,
                    ImmutableList.of(aggregateFunction("max", type, "col", type)),
                    ImmutableMap.of("col", col),
                    ImmutableList.of(ImmutableList.of()));
            assertThat(maxResult).as("MAX pushdown for type %s", type).isPresent();
            MongoAccumulator maxAccumulator = ((MongoTableHandle) maxResult.get().getHandle())
                    .aggregation().orElseThrow().accumulators().getFirst();
            assertThat(maxAccumulator.functionName()).isEqualTo("max");
            assertThat(maxAccumulator.arguments()).containsExactly(col);
        }
    }

    @Test
    public void testApplyAggregationRejectsUnsupportedFunctions()
    {
        MongoTableHandle handle = createTableHandle();
        MongoColumnHandle col = createColumnHandle("col", BIGINT);

        for (String functionName : ImmutableList.of("approx_distinct", "arbitrary", "stddev", "variance")) {
            Optional<AggregationApplicationResult<ConnectorTableHandle>> result = metadata.applyAggregation(
                    SESSION,
                    handle,
                    ImmutableList.of(aggregateFunction(functionName, BIGINT, "col", BIGINT)),
                    ImmutableMap.of("col", col),
                    ImmutableList.of(ImmutableList.of()));
            assertThat(result).as("Unsupported function %s", functionName).isEmpty();
        }
    }

    @Test
    public void testApplyAggregationSingleGroupingSetWithAggregates()
    {
        MongoTableHandle handle = createTableHandle();
        MongoColumnHandle regionCol = createColumnHandle("region", VARCHAR);
        MongoColumnHandle countryCol = createColumnHandle("country", VARCHAR);
        MongoColumnHandle salesCol = createColumnHandle("sales", DOUBLE);

        List<AggregateFunction> aggregates = ImmutableList.of(
                aggregateFunction("sum", DOUBLE, "sales", DOUBLE),
                countStar());

        Map<String, ColumnHandle> assignments = ImmutableMap.of(
                "region", regionCol,
                "country", countryCol,
                "sales", salesCol);

        List<List<ColumnHandle>> groupingSets = ImmutableList.of(
                ImmutableList.of(regionCol, countryCol));

        Optional<AggregationApplicationResult<ConnectorTableHandle>> result = metadata.applyAggregation(
                SESSION,
                handle,
                aggregates,
                assignments,
                groupingSets);

        assertThat(result).isPresent();
        AggregationApplicationResult<ConnectorTableHandle> appResult = result.get();
        MongoTableHandle newHandle = (MongoTableHandle) appResult.getHandle();

        MongoAggregation aggregation = newHandle.aggregation().orElseThrow();
        assertThat(aggregation.groupingSets()).containsExactly(ImmutableList.of(regionCol, countryCol));
        assertThat(aggregation.accumulators()).hasSize(2);

        MongoAccumulator sumAcc = aggregation.accumulators().get(0);
        assertThat(sumAcc.functionName()).isEqualTo("sum");
        assertThat(sumAcc.projectedColumn().baseName()).isEqualTo("_mfgnrtd_0");
        assertThat(sumAcc.arguments()).containsExactly(salesCol);

        MongoAccumulator countAcc = aggregation.accumulators().get(1);
        assertThat(countAcc.functionName()).isEqualTo("count");
        assertThat(countAcc.projectedColumn().baseName()).isEqualTo("_mfgnrtd_1");
        assertThat(countAcc.arguments()).isEmpty();

        assertThat(newHandle.projectedColumns()).containsExactlyInAnyOrder(
                regionCol, countryCol, sumAcc.projectedColumn(), countAcc.projectedColumn());

        assertThat(appResult.getProjections()).containsExactly(
                new Variable("_mfgnrtd_0", DOUBLE),
                new Variable("_mfgnrtd_1", BIGINT));

        assertThat(appResult.getAssignments()).hasSize(2);
    }

    @Test
    public void testApplyAggregationSyntheticColumnCollisionAvoidance()
    {
        MongoTableHandle handle = createTableHandle();
        // Suppose assignment variable name is "_mfgnrtd_0"
        MongoColumnHandle existingCol = createColumnHandle("existing", BIGINT);
        Map<String, ColumnHandle> assignments = ImmutableMap.of("_mfgnrtd_0", existingCol);

        Optional<AggregationApplicationResult<ConnectorTableHandle>> result = metadata.applyAggregation(
                SESSION,
                handle,
                ImmutableList.of(countStar()),
                assignments,
                ImmutableList.of(ImmutableList.of()));

        assertThat(result).isPresent();
        MongoTableHandle newHandle = (MongoTableHandle) result.get().getHandle();
        MongoAccumulator accumulator = newHandle.aggregation().orElseThrow().accumulators().getFirst();
        // Since "_mfgnrtd_0" is in assignments keys, name should be "__mfgnrtd_0"
        assertThat(accumulator.projectedColumn().baseName()).isEqualTo("__mfgnrtd_0");

        // Also test collision with columnNames (base column name is "_mfgnrtd_0")
        MongoColumnHandle collisionCol = createColumnHandle("_mfgnrtd_0", BIGINT);
        Map<String, ColumnHandle> colAssignments = ImmutableMap.of("col_alias", collisionCol);

        Optional<AggregationApplicationResult<ConnectorTableHandle>> result2 = metadata.applyAggregation(
                SESSION,
                handle,
                ImmutableList.of(countStar()),
                colAssignments,
                ImmutableList.of(ImmutableList.of()));

        assertThat(result2).isPresent();
        MongoTableHandle newHandle2 = (MongoTableHandle) result2.get().getHandle();
        MongoAccumulator accumulator2 = newHandle2.aggregation().orElseThrow().accumulators().getFirst();
        assertThat(accumulator2.projectedColumn().baseName()).isEqualTo("__mfgnrtd_0");
    }

    private static MongoTableHandle createTableHandle()
    {
        return new MongoTableHandle(
                new SchemaTableName("schema", "table"),
                new RemoteTableName("schema", "table"),
                Optional.empty(),
                TupleDomain.all(),
                ImmutableSet.of(),
                OptionalInt.empty(),
                Optional.empty());
    }

    private static MongoColumnHandle createColumnHandle(String name, Type type)
    {
        return new MongoColumnHandle(name, ImmutableList.of(), type, false, false, Optional.empty());
    }

    private static AggregateFunction countStar()
    {
        return new AggregateFunction("count", BIGINT, ImmutableList.of(), ImmutableList.of(), false, Optional.empty());
    }

    private static AggregateFunction aggregateFunction(String name, Type outputType, String columnName, Type columnType)
    {
        return new AggregateFunction(
                name,
                outputType,
                ImmutableList.of(new Variable(columnName, columnType)),
                ImmutableList.of(),
                false,
                Optional.empty());
    }
}
