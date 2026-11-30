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
import io.trino.spi.type.ArrayType;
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
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
public class TestMongoMetadata
{
    private static final ConnectorSession SESSION = TestingConnectorSession.builder()
            .setPropertyMetadata(new MongoSessionProperties(new MongoClientConfig()).getSessionProperties())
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
    public void testApplyAggregationSuccessSingleGroupingSet()
    {
        SchemaTableName schemaTableName = new SchemaTableName("schema", "table");
        RemoteTableName remoteTableName = new RemoteTableName("schema", "table");
        MongoColumnHandle groupCol = new MongoColumnHandle("region", ImmutableList.of(), VARCHAR, false, false, Optional.empty());
        MongoColumnHandle valCol = new MongoColumnHandle("amount", ImmutableList.of(), BIGINT, false, false, Optional.empty());

        MongoTableHandle handle = new MongoTableHandle(
                schemaTableName,
                remoteTableName,
                Optional.empty(),
                TupleDomain.all(),
                ImmutableSet.of(groupCol, valCol),
                OptionalInt.empty(),
                Optional.empty());

        Map<String, ColumnHandle> assignments = ImmutableMap.of(
                "region", groupCol,
                "amount", valCol);

        List<AggregateFunction> aggregates = ImmutableList.of(
                new AggregateFunction("count", BIGINT, ImmutableList.of(), ImmutableList.of(), false, Optional.empty()),
                new AggregateFunction("count", BIGINT, ImmutableList.of(new Variable("amount", BIGINT)), ImmutableList.of(), false, Optional.empty()),
                new AggregateFunction("sum", BIGINT, ImmutableList.of(new Variable("amount", BIGINT)), ImmutableList.of(), false, Optional.empty()),
                new AggregateFunction("avg", DOUBLE, ImmutableList.of(new Variable("amount", BIGINT)), ImmutableList.of(), false, Optional.empty()),
                new AggregateFunction("min", BIGINT, ImmutableList.of(new Variable("amount", BIGINT)), ImmutableList.of(), false, Optional.empty()),
                new AggregateFunction("max", BIGINT, ImmutableList.of(new Variable("amount", BIGINT)), ImmutableList.of(), false, Optional.empty()));

        List<List<ColumnHandle>> groupingSets = ImmutableList.of(ImmutableList.of(groupCol));

        Optional<AggregationApplicationResult<ConnectorTableHandle>> result =
                metadata.applyAggregation(SESSION, handle, aggregates, assignments, groupingSets);

        assertThat(result).isPresent();
        AggregationApplicationResult<ConnectorTableHandle> aggResult = result.get();
        MongoTableHandle updatedHandle = (MongoTableHandle) aggResult.getHandle();

        assertThat(updatedHandle.aggregation()).isPresent();
        MongoAggregation aggregation = updatedHandle.aggregation().get();
        assertThat(aggregation.groupingSets()).isEqualTo(ImmutableList.of(ImmutableList.of(groupCol)));
        assertThat(aggregation.accumulators()).hasSize(6);

        assertThat(aggResult.getProjections()).hasSize(6);
        assertThat(aggResult.getAssignments()).hasSize(6);
        assertThat(updatedHandle.projectedColumns()).hasSize(7); // groupCol + 6 synthetic columns
    }

    @Test
    public void testApplyAggregationSuccessGlobal()
    {
        SchemaTableName schemaTableName = new SchemaTableName("schema", "table");
        RemoteTableName remoteTableName = new RemoteTableName("schema", "table");
        MongoColumnHandle valCol = new MongoColumnHandle("amount", ImmutableList.of(), BIGINT, false, false, Optional.empty());

        MongoTableHandle handle = new MongoTableHandle(
                schemaTableName,
                remoteTableName,
                Optional.empty(),
                TupleDomain.all(),
                ImmutableSet.of(valCol),
                OptionalInt.empty(),
                Optional.empty());

        Map<String, ColumnHandle> assignments = ImmutableMap.of("amount", valCol);

        List<AggregateFunction> aggregates = ImmutableList.of(
                new AggregateFunction("count", BIGINT, ImmutableList.of(), ImmutableList.of(), false, Optional.empty()),
                new AggregateFunction("sum", BIGINT, ImmutableList.of(new Variable("amount", BIGINT)), ImmutableList.of(), false, Optional.empty()));

        List<List<ColumnHandle>> groupingSets = ImmutableList.of(ImmutableList.of());

        Optional<AggregationApplicationResult<ConnectorTableHandle>> result =
                metadata.applyAggregation(SESSION, handle, aggregates, assignments, groupingSets);

        assertThat(result).isPresent();
        MongoTableHandle updatedHandle = (MongoTableHandle) result.get().getHandle();
        assertThat(updatedHandle.aggregation()).isPresent();
        MongoAggregation aggregation = updatedHandle.aggregation().get();
        assertThat(aggregation.groupingSets()).isEqualTo(ImmutableList.of(ImmutableList.of()));
        assertThat(aggregation.accumulators()).hasSize(2);
    }

    @Test
    public void testApplyAggregationDisabledBySession()
    {
        SchemaTableName schemaTableName = new SchemaTableName("schema", "table");
        RemoteTableName remoteTableName = new RemoteTableName("schema", "table");
        MongoColumnHandle valCol = new MongoColumnHandle("amount", ImmutableList.of(), BIGINT, false, false, Optional.empty());

        MongoTableHandle handle = new MongoTableHandle(
                schemaTableName,
                remoteTableName,
                Optional.empty(),
                TupleDomain.all(),
                ImmutableSet.of(valCol),
                OptionalInt.empty(),
                Optional.empty());

        MongoSessionProperties properties = new MongoSessionProperties(new MongoClientConfig());
        ConnectorSession disabledSession = TestingConnectorSession.builder()
                .setPropertyMetadata(properties.getSessionProperties())
                .setPropertyValues(ImmutableMap.of(AGGREGATION_PUSHDOWN_ENABLED, false))
                .build();

        List<AggregateFunction> aggregates = ImmutableList.of(
                new AggregateFunction("count", BIGINT, ImmutableList.of(), ImmutableList.of(), false, Optional.empty()));
        List<List<ColumnHandle>> groupingSets = ImmutableList.of(ImmutableList.of());

        Optional<AggregationApplicationResult<ConnectorTableHandle>> result =
                metadata.applyAggregation(disabledSession, handle, aggregates, ImmutableMap.of("amount", valCol), groupingSets);

        assertThat(result).isEmpty();
    }

    @Test
    public void testApplyAggregationRejectedMultipleGroupingSets()
    {
        SchemaTableName schemaTableName = new SchemaTableName("schema", "table");
        RemoteTableName remoteTableName = new RemoteTableName("schema", "table");
        MongoColumnHandle groupCol = new MongoColumnHandle("region", ImmutableList.of(), VARCHAR, false, false, Optional.empty());

        MongoTableHandle handle = new MongoTableHandle(
                schemaTableName,
                remoteTableName,
                Optional.empty(),
                TupleDomain.all(),
                ImmutableSet.of(groupCol),
                OptionalInt.empty(),
                Optional.empty());

        List<AggregateFunction> aggregates = ImmutableList.of(
                new AggregateFunction("count", BIGINT, ImmutableList.of(), ImmutableList.of(), false, Optional.empty()));
        List<List<ColumnHandle>> multipleGroupingSets = ImmutableList.of(ImmutableList.of(groupCol), ImmutableList.of());

        Optional<AggregationApplicationResult<ConnectorTableHandle>> result =
                metadata.applyAggregation(SESSION, handle, aggregates, ImmutableMap.of("region", groupCol), multipleGroupingSets);

        assertThat(result).isEmpty();
    }

    @Test
    public void testApplyAggregationRejectedWhenAggregationAlreadyPresent()
    {
        SchemaTableName schemaTableName = new SchemaTableName("schema", "table");
        RemoteTableName remoteTableName = new RemoteTableName("schema", "table");
        MongoColumnHandle groupCol = new MongoColumnHandle("region", ImmutableList.of(), VARCHAR, false, false, Optional.empty());
        MongoAggregation existingAggregation = MongoAggregation.singleGroupingSet(ImmutableList.of(groupCol), ImmutableList.of());

        MongoTableHandle handle = new MongoTableHandle(
                schemaTableName,
                remoteTableName,
                Optional.empty(),
                TupleDomain.all(),
                ImmutableSet.of(groupCol),
                OptionalInt.empty(),
                Optional.of(existingAggregation));

        List<AggregateFunction> aggregates = ImmutableList.of(
                new AggregateFunction("count", BIGINT, ImmutableList.of(), ImmutableList.of(), false, Optional.empty()));

        Optional<AggregationApplicationResult<ConnectorTableHandle>> result =
                metadata.applyAggregation(SESSION, handle, aggregates, ImmutableMap.of("region", groupCol), ImmutableList.of(ImmutableList.of()));

        assertThat(result).isEmpty();
    }

    @Test
    public void testApplyAggregationRejectedWhenLimitAlreadyPresent()
    {
        SchemaTableName schemaTableName = new SchemaTableName("schema", "table");
        RemoteTableName remoteTableName = new RemoteTableName("schema", "table");
        MongoColumnHandle groupCol = new MongoColumnHandle("region", ImmutableList.of(), VARCHAR, false, false, Optional.empty());

        MongoTableHandle handle = new MongoTableHandle(
                schemaTableName,
                remoteTableName,
                Optional.empty(),
                TupleDomain.all(),
                ImmutableSet.of(groupCol),
                OptionalInt.of(10),
                Optional.empty());

        List<AggregateFunction> aggregates = ImmutableList.of(
                new AggregateFunction("count", BIGINT, ImmutableList.of(), ImmutableList.of(), false, Optional.empty()));

        Optional<AggregationApplicationResult<ConnectorTableHandle>> result =
                metadata.applyAggregation(SESSION, handle, aggregates, ImmutableMap.of("region", groupCol), ImmutableList.of(ImmutableList.of()));

        assertThat(result).isEmpty();
    }

    @Test
    public void testApplyAggregationRejectedWhenPassthroughFilterPresent()
    {
        SchemaTableName schemaTableName = new SchemaTableName("schema", "table");
        RemoteTableName remoteTableName = new RemoteTableName("schema", "table");
        MongoColumnHandle groupCol = new MongoColumnHandle("region", ImmutableList.of(), VARCHAR, false, false, Optional.empty());

        MongoTableHandle handle = new MongoTableHandle(
                schemaTableName,
                remoteTableName,
                Optional.of("{\"find\": \"table\"}"),
                TupleDomain.all(),
                ImmutableSet.of(groupCol),
                OptionalInt.empty(),
                Optional.empty());

        List<AggregateFunction> aggregates = ImmutableList.of(
                new AggregateFunction("count", BIGINT, ImmutableList.of(), ImmutableList.of(), false, Optional.empty()));

        Optional<AggregationApplicationResult<ConnectorTableHandle>> result =
                metadata.applyAggregation(SESSION, handle, aggregates, ImmutableMap.of("region", groupCol), ImmutableList.of(ImmutableList.of()));

        assertThat(result).isEmpty();
    }

    @Test
    public void testApplyAggregationRejectedWhenEmptyAggregatesAndEmptyGrouping()
    {
        SchemaTableName schemaTableName = new SchemaTableName("schema", "table");
        RemoteTableName remoteTableName = new RemoteTableName("schema", "table");

        MongoTableHandle handle = new MongoTableHandle(
                schemaTableName,
                remoteTableName,
                Optional.empty(),
                TupleDomain.all(),
                ImmutableSet.of(),
                OptionalInt.empty(),
                Optional.empty());

        Optional<AggregationApplicationResult<ConnectorTableHandle>> result =
                metadata.applyAggregation(SESSION, handle, ImmutableList.of(), ImmutableMap.of(), ImmutableList.of(ImmutableList.of()));

        assertThat(result).isEmpty();
    }

    @Test
    public void testApplyAggregationSyntheticColumnCollisionHandling()
    {
        SchemaTableName schemaTableName = new SchemaTableName("schema", "table");
        RemoteTableName remoteTableName = new RemoteTableName("schema", "table");
        MongoColumnHandle existingSyntheticCol = new MongoColumnHandle("_trino_agg_0", ImmutableList.of(), BIGINT, false, false, Optional.empty());

        MongoTableHandle handle = new MongoTableHandle(
                schemaTableName,
                remoteTableName,
                Optional.empty(),
                TupleDomain.all(),
                ImmutableSet.of(existingSyntheticCol),
                OptionalInt.empty(),
                Optional.empty());

        Map<String, ColumnHandle> assignments = ImmutableMap.of("_trino_agg_0", existingSyntheticCol);

        List<AggregateFunction> aggregates = ImmutableList.of(
                new AggregateFunction("count", BIGINT, ImmutableList.of(), ImmutableList.of(), false, Optional.empty()));

        Optional<AggregationApplicationResult<ConnectorTableHandle>> result =
                metadata.applyAggregation(SESSION, handle, aggregates, assignments, ImmutableList.of(ImmutableList.of()));

        assertThat(result).isPresent();
        AggregationApplicationResult<ConnectorTableHandle> aggResult = result.get();
        // Synthetic column should be prepended with underscore to avoid collision
        assertThat(aggResult.getAssignments().getFirst().getVariable()).isEqualTo("__trino_agg_0");
    }

    @Test
    public void testApplyAggregationRejectedForUnsupportedFunctionOrClauses()
    {
        SchemaTableName schemaTableName = new SchemaTableName("schema", "table");
        RemoteTableName remoteTableName = new RemoteTableName("schema", "table");
        MongoColumnHandle valCol = new MongoColumnHandle("amount", ImmutableList.of(), BIGINT, false, false, Optional.empty());

        MongoTableHandle handle = new MongoTableHandle(
                schemaTableName,
                remoteTableName,
                Optional.empty(),
                TupleDomain.all(),
                ImmutableSet.of(valCol),
                OptionalInt.empty(),
                Optional.empty());

        Map<String, ColumnHandle> assignments = ImmutableMap.of("amount", valCol);

        // Distinct rejected
        List<AggregateFunction> distinctCount = ImmutableList.of(
                new AggregateFunction("count", BIGINT, ImmutableList.of(new Variable("amount", BIGINT)), ImmutableList.of(), true, Optional.empty()));
        assertThat(metadata.applyAggregation(SESSION, handle, distinctCount, assignments, ImmutableList.of(ImmutableList.of()))).isEmpty();

        // Filter rejected
        List<AggregateFunction> filteredCount = ImmutableList.of(
                new AggregateFunction("count", BIGINT, ImmutableList.of(new Variable("amount", BIGINT)), ImmutableList.of(), false, Optional.of(Constant.TRUE)));
        assertThat(metadata.applyAggregation(SESSION, handle, filteredCount, assignments, ImmutableList.of(ImmutableList.of()))).isEmpty();

        // Sort items rejected
        List<AggregateFunction> sortedMin = ImmutableList.of(
                new AggregateFunction("min", BIGINT, ImmutableList.of(new Variable("amount", BIGINT)), ImmutableList.of(new SortItem("amount", SortOrder.ASC_NULLS_LAST)), false, Optional.empty()));
        assertThat(metadata.applyAggregation(SESSION, handle, sortedMin, assignments, ImmutableList.of(ImmutableList.of()))).isEmpty();

        // Unsupported function rejected
        List<AggregateFunction> approxDistinct = ImmutableList.of(
                new AggregateFunction("approx_distinct", BIGINT, ImmutableList.of(new Variable("amount", BIGINT)), ImmutableList.of(), false, Optional.empty()));
        assertThat(metadata.applyAggregation(SESSION, handle, approxDistinct, assignments, ImmutableList.of(ImmutableList.of()))).isEmpty();
    }

    @Test
    public void testApplyAggregationRejectedForUnsupportedGroupingColumnType()
    {
        SchemaTableName schemaTableName = new SchemaTableName("schema", "table");
        RemoteTableName remoteTableName = new RemoteTableName("schema", "table");
        MongoColumnHandle arrayCol = new MongoColumnHandle("arr", ImmutableList.of(), new ArrayType(BIGINT), false, false, Optional.empty());

        MongoTableHandle handle = new MongoTableHandle(
                schemaTableName,
                remoteTableName,
                Optional.empty(),
                TupleDomain.all(),
                ImmutableSet.of(arrayCol),
                OptionalInt.empty(),
                Optional.empty());

        Map<String, ColumnHandle> assignments = ImmutableMap.of("arr", arrayCol);

        List<AggregateFunction> aggregates = ImmutableList.of(
                new AggregateFunction("count", BIGINT, ImmutableList.of(), ImmutableList.of(), false, Optional.empty()));

        Optional<AggregationApplicationResult<ConnectorTableHandle>> result =
                metadata.applyAggregation(SESSION, handle, aggregates, assignments, ImmutableList.of(ImmutableList.of(arrayCol)));

        assertThat(result).isEmpty();
    }
}
