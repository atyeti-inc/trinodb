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
import io.trino.spi.expression.Variable;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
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
    private static final ConnectorSession DISABLED_SESSION = TestingConnectorSession.builder()
            .setPropertyMetadata(new MongoSessionProperties(new MongoClientConfig()).getSessionProperties())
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
        SchemaTableName schemaTableName = new SchemaTableName("schema", "table");
        RemoteTableName remoteTableName = new RemoteTableName("schema", "table");
        MongoTableHandle handle = new MongoTableHandle(schemaTableName, remoteTableName, Optional.empty());
        AggregateFunction countStar = new AggregateFunction("count", BIGINT, ImmutableList.of(), ImmutableList.of(), false, Optional.empty());

        Optional<AggregationApplicationResult<ConnectorTableHandle>> result = metadata.applyAggregation(
                DISABLED_SESSION,
                handle,
                ImmutableList.of(countStar),
                ImmutableMap.of(),
                ImmutableList.of(ImmutableList.of()));

        assertThat(result).isEmpty();
    }

    @Test
    public void testApplyAggregationRejectsExistingAggregation()
    {
        SchemaTableName schemaTableName = new SchemaTableName("schema", "table");
        RemoteTableName remoteTableName = new RemoteTableName("schema", "table");
        MongoColumnHandle countCol = new MongoColumnHandle("cnt", ImmutableList.of(), BIGINT, false, false, Optional.empty());
        MongoAccumulator accumulator = new MongoAccumulator(countCol, "count", ImmutableList.of(), false);
        MongoAggregation aggregation = MongoAggregation.singleGroupingSet(ImmutableList.of(), ImmutableList.of(accumulator));

        MongoTableHandle aggregatedHandle = new MongoTableHandle(
                schemaTableName,
                remoteTableName,
                Optional.empty(),
                TupleDomain.all(),
                ImmutableSet.of(countCol),
                OptionalInt.empty(),
                Optional.of(aggregation));

        AggregateFunction countStar = new AggregateFunction("count", BIGINT, ImmutableList.of(), ImmutableList.of(), false, Optional.empty());
        Optional<AggregationApplicationResult<ConnectorTableHandle>> result = metadata.applyAggregation(
                SESSION,
                aggregatedHandle,
                ImmutableList.of(countStar),
                ImmutableMap.of(),
                ImmutableList.of(ImmutableList.of()));

        assertThat(result).isEmpty();
    }

    @Test
    public void testApplyAggregationRejectsExistingLimit()
    {
        SchemaTableName schemaTableName = new SchemaTableName("schema", "table");
        RemoteTableName remoteTableName = new RemoteTableName("schema", "table");
        MongoTableHandle limitedHandle = new MongoTableHandle(
                schemaTableName,
                remoteTableName,
                Optional.empty(),
                TupleDomain.all(),
                ImmutableSet.of(),
                OptionalInt.of(10),
                Optional.empty());

        AggregateFunction countStar = new AggregateFunction("count", BIGINT, ImmutableList.of(), ImmutableList.of(), false, Optional.empty());
        Optional<AggregationApplicationResult<ConnectorTableHandle>> result = metadata.applyAggregation(
                SESSION,
                limitedHandle,
                ImmutableList.of(countStar),
                ImmutableMap.of(),
                ImmutableList.of(ImmutableList.of()));

        assertThat(result).isEmpty();
    }

    @Test
    public void testApplyAggregationRejectsMultipleGroupingSets()
    {
        SchemaTableName schemaTableName = new SchemaTableName("schema", "table");
        RemoteTableName remoteTableName = new RemoteTableName("schema", "table");
        MongoTableHandle handle = new MongoTableHandle(schemaTableName, remoteTableName, Optional.empty());
        MongoColumnHandle col1 = new MongoColumnHandle("col1", ImmutableList.of(), VARCHAR, false, false, Optional.empty());

        AggregateFunction countStar = new AggregateFunction("count", BIGINT, ImmutableList.of(), ImmutableList.of(), false, Optional.empty());

        // Empty grouping sets
        assertThat(metadata.applyAggregation(SESSION, handle, ImmutableList.of(countStar), ImmutableMap.of("col1", col1), ImmutableList.of())).isEmpty();

        // Multiple grouping sets
        assertThat(metadata.applyAggregation(
                SESSION,
                handle,
                ImmutableList.of(countStar),
                ImmutableMap.of("col1", col1),
                ImmutableList.of(ImmutableList.of(col1), ImmutableList.of()))).isEmpty();
    }

    @Test
    public void testApplyAggregationRejectsEmptyGroupingAndAggregations()
    {
        SchemaTableName schemaTableName = new SchemaTableName("schema", "table");
        RemoteTableName remoteTableName = new RemoteTableName("schema", "table");
        MongoTableHandle handle = new MongoTableHandle(schemaTableName, remoteTableName, Optional.empty());

        Optional<AggregationApplicationResult<ConnectorTableHandle>> result = metadata.applyAggregation(
                SESSION,
                handle,
                ImmutableList.of(),
                ImmutableMap.of(),
                ImmutableList.of(ImmutableList.of()));

        assertThat(result).isEmpty();
    }

    @Test
    public void testApplyAggregationGlobalAggregation()
    {
        SchemaTableName schemaTableName = new SchemaTableName("schema", "table");
        RemoteTableName remoteTableName = new RemoteTableName("schema", "table");
        MongoTableHandle handle = new MongoTableHandle(schemaTableName, remoteTableName, Optional.empty());

        MongoColumnHandle amountCol = new MongoColumnHandle("amount", ImmutableList.of(), DOUBLE, false, false, Optional.empty());
        Map<String, ColumnHandle> assignments = ImmutableMap.of("amount", amountCol);

        AggregateFunction countStar = new AggregateFunction("count", BIGINT, ImmutableList.of(), ImmutableList.of(), false, Optional.empty());
        AggregateFunction sumAmount = new AggregateFunction("sum", DOUBLE, ImmutableList.of(new Variable("amount", DOUBLE)), ImmutableList.of(), false, Optional.empty());
        AggregateFunction avgAmount = new AggregateFunction("avg", DOUBLE, ImmutableList.of(new Variable("amount", DOUBLE)), ImmutableList.of(), false, Optional.empty());
        AggregateFunction minAmount = new AggregateFunction("min", DOUBLE, ImmutableList.of(new Variable("amount", DOUBLE)), ImmutableList.of(), false, Optional.empty());
        AggregateFunction maxAmount = new AggregateFunction("max", DOUBLE, ImmutableList.of(new Variable("amount", DOUBLE)), ImmutableList.of(), false, Optional.empty());

        List<AggregateFunction> aggregates = ImmutableList.of(countStar, sumAmount, avgAmount, minAmount, maxAmount);

        Optional<AggregationApplicationResult<ConnectorTableHandle>> result = metadata.applyAggregation(
                SESSION,
                handle,
                aggregates,
                assignments,
                ImmutableList.of(ImmutableList.of()));

        assertThat(result).isPresent();
        AggregationApplicationResult<ConnectorTableHandle> appResult = result.get();
        MongoTableHandle updatedHandle = (MongoTableHandle) appResult.getHandle();

        assertThat(updatedHandle.aggregation()).isPresent();
        MongoAggregation aggregation = updatedHandle.aggregation().get();
        assertThat(aggregation.groupingSets()).isEqualTo(ImmutableList.of(ImmutableList.of()));
        assertThat(aggregation.accumulators()).hasSize(5);

        List<MongoAccumulator> accumulators = aggregation.accumulators();
        assertThat(accumulators.get(0).functionName()).isEqualTo("count");
        assertThat(accumulators.get(0).arguments()).isEmpty();
        assertThat(accumulators.get(0).projectedColumn().baseName()).isEqualTo("_trino_agg_0");

        assertThat(accumulators.get(1).functionName()).isEqualTo("sum");
        assertThat(accumulators.get(1).arguments()).containsExactly(amountCol);
        assertThat(accumulators.get(1).projectedColumn().baseName()).isEqualTo("_trino_agg_1");

        assertThat(accumulators.get(2).functionName()).isEqualTo("avg");
        assertThat(accumulators.get(2).arguments()).containsExactly(amountCol);
        assertThat(accumulators.get(2).projectedColumn().baseName()).isEqualTo("_trino_agg_2");

        assertThat(accumulators.get(3).functionName()).isEqualTo("min");
        assertThat(accumulators.get(3).arguments()).containsExactly(amountCol);
        assertThat(accumulators.get(3).projectedColumn().baseName()).isEqualTo("_trino_agg_3");

        assertThat(accumulators.get(4).functionName()).isEqualTo("max");
        assertThat(accumulators.get(4).arguments()).containsExactly(amountCol);
        assertThat(accumulators.get(4).projectedColumn().baseName()).isEqualTo("_trino_agg_4");

        assertThat(appResult.getProjections()).hasSize(5);
        assertThat(appResult.getAssignments()).hasSize(5);
        assertThat(updatedHandle.projectedColumns()).hasSize(5);
    }

    @Test
    public void testApplyAggregationSingleGroupingSet()
    {
        SchemaTableName schemaTableName = new SchemaTableName("schema", "table");
        RemoteTableName remoteTableName = new RemoteTableName("schema", "table");
        MongoTableHandle handle = new MongoTableHandle(schemaTableName, remoteTableName, Optional.empty());

        MongoColumnHandle regionCol = new MongoColumnHandle("region", ImmutableList.of(), VARCHAR, false, false, Optional.empty());
        MongoColumnHandle amountCol = new MongoColumnHandle("amount", ImmutableList.of(), DOUBLE, false, false, Optional.empty());
        Map<String, ColumnHandle> assignments = ImmutableMap.of("region", regionCol, "amount", amountCol);

        AggregateFunction countStar = new AggregateFunction("count", BIGINT, ImmutableList.of(), ImmutableList.of(), false, Optional.empty());
        AggregateFunction sumAmount = new AggregateFunction("sum", DOUBLE, ImmutableList.of(new Variable("amount", DOUBLE)), ImmutableList.of(), false, Optional.empty());

        Optional<AggregationApplicationResult<ConnectorTableHandle>> result = metadata.applyAggregation(
                SESSION,
                handle,
                ImmutableList.of(countStar, sumAmount),
                assignments,
                ImmutableList.of(ImmutableList.of(regionCol)));

        assertThat(result).isPresent();
        MongoTableHandle updatedHandle = (MongoTableHandle) result.get().getHandle();
        MongoAggregation aggregation = updatedHandle.aggregation().orElseThrow();
        assertThat(aggregation.groupingSets()).isEqualTo(ImmutableList.of(ImmutableList.of(regionCol)));
        assertThat(aggregation.accumulators()).hasSize(2);
        assertThat(updatedHandle.projectedColumns()).containsExactlyInAnyOrder(
                regionCol,
                aggregation.accumulators().get(0).projectedColumn(),
                aggregation.accumulators().get(1).projectedColumn());
    }

    @Test
    public void testApplyAggregationPreservesExistingFilter()
    {
        SchemaTableName schemaTableName = new SchemaTableName("schema", "table");
        RemoteTableName remoteTableName = new RemoteTableName("schema", "table");
        MongoColumnHandle regionCol = new MongoColumnHandle("region", ImmutableList.of(), VARCHAR, false, false, Optional.empty());
        MongoColumnHandle amountCol = new MongoColumnHandle("amount", ImmutableList.of(), DOUBLE, false, false, Optional.empty());

        Domain domain = Domain.singleValue(VARCHAR, utf8Slice("APAC"));
        TupleDomain<ColumnHandle> constraint = TupleDomain.withColumnDomains(ImmutableMap.of(regionCol, domain));
        Optional<String> filter = Optional.of("{\"region\": \"APAC\"}");

        MongoTableHandle handleWithFilter = new MongoTableHandle(
                schemaTableName,
                remoteTableName,
                filter,
                constraint,
                ImmutableSet.of(regionCol, amountCol),
                OptionalInt.empty(),
                Optional.empty());

        Map<String, ColumnHandle> assignments = ImmutableMap.of("region", regionCol, "amount", amountCol);
        AggregateFunction countStar = new AggregateFunction("count", BIGINT, ImmutableList.of(), ImmutableList.of(), false, Optional.empty());

        Optional<AggregationApplicationResult<ConnectorTableHandle>> result = metadata.applyAggregation(
                SESSION,
                handleWithFilter,
                ImmutableList.of(countStar),
                assignments,
                ImmutableList.of(ImmutableList.of(regionCol)));

        assertThat(result).isPresent();
        MongoTableHandle updatedHandle = (MongoTableHandle) result.get().getHandle();
        assertThat(updatedHandle.filter()).isEqualTo(filter);
        assertThat(updatedHandle.constraint()).isEqualTo(constraint);
        assertThat(updatedHandle.aggregation()).isPresent();
    }

    @Test
    public void testApplyAggregationSyntheticColumnCollision()
    {
        SchemaTableName schemaTableName = new SchemaTableName("schema", "table");
        RemoteTableName remoteTableName = new RemoteTableName("schema", "table");
        MongoTableHandle handle = new MongoTableHandle(schemaTableName, remoteTableName, Optional.empty());

        MongoColumnHandle existingCol = new MongoColumnHandle("_trino_agg_0", ImmutableList.of(), VARCHAR, false, false, Optional.empty());
        Map<String, ColumnHandle> assignments = ImmutableMap.of("_trino_agg_0", existingCol);

        AggregateFunction countStar = new AggregateFunction("count", BIGINT, ImmutableList.of(), ImmutableList.of(), false, Optional.empty());

        Optional<AggregationApplicationResult<ConnectorTableHandle>> result = metadata.applyAggregation(
                SESSION,
                handle,
                ImmutableList.of(countStar),
                assignments,
                ImmutableList.of(ImmutableList.of()));

        assertThat(result).isPresent();
        MongoTableHandle updatedHandle = (MongoTableHandle) result.get().getHandle();
        MongoAccumulator accumulator = updatedHandle.aggregation().orElseThrow().accumulators().get(0);
        assertThat(accumulator.projectedColumn().baseName()).isEqualTo("__trino_agg_0");
    }
}
