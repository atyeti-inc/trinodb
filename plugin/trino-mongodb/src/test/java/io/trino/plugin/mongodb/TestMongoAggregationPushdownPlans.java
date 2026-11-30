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
import com.google.common.io.Closer;
import com.mongodb.client.MongoClient;
import io.trino.Session;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.planner.assertions.BasePushdownPlanTest;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.testing.PlanTester;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import static io.airlift.testing.Closeables.closeAllSuppress;
import static io.trino.plugin.mongodb.MongoQueryRunner.createMongoClient;
import static io.trino.sql.planner.assertions.PlanMatchPattern.any;
import static io.trino.sql.planner.assertions.PlanMatchPattern.anyTree;
import static io.trino.sql.planner.assertions.PlanMatchPattern.node;
import static io.trino.sql.planner.assertions.PlanMatchPattern.project;
import static io.trino.sql.planner.assertions.PlanMatchPattern.tableScan;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestMongoAggregationPushdownPlans
        extends BasePushdownPlanTest
{
    private static final String CATALOG = "mongodb";
    private static final String SCHEMA = "test";

    private final Closer closer = Closer.create();

    @Override
    protected PlanTester createPlanTester()
    {
        Session session = testSessionBuilder()
                .setCatalog(CATALOG)
                .setSchema(SCHEMA)
                .build();

        PlanTester planTester = PlanTester.create(session);

        MongoServer server = closer.register(new MongoServer());
        MongoClient client = closer.register(createMongoClient(server));

        try {
            planTester.installPlugin(new MongoPlugin());
            planTester.createCatalog(
                    CATALOG,
                    "mongodb",
                    ImmutableMap.of("mongodb.connection-url", server.getConnectionString().toString()));
            // Put a dummy schema collection because MongoDB doesn't support a database without collections
            client.getDatabase(SCHEMA).createCollection("dummy");
            planTester.executeStatement("CREATE TABLE test_table (id bigint, region varchar, amount double)");
        }
        catch (Throwable e) {
            closeAllSuppress(e, planTester);
            throw e;
        }
        return planTester;
    }

    @AfterAll
    public final void destroy()
            throws Exception
    {
        closer.close();
    }

    @Test
    public void testAggregationPushdownDisabled()
    {
        Session session = Session.builder(getPlanTester().getDefaultSession())
                .setCatalogSessionProperty(CATALOG, "aggregation_pushdown_enabled", "false")
                .build();

        assertPlan(
                "SELECT count(*), sum(amount) FROM test_table",
                session,
                anyTree(
                        node(
                                AggregationNode.class,
                                anyTree(
                                        tableScan(
                                                table -> ((MongoTableHandle) table).aggregation().isEmpty(),
                                                TupleDomain.all(),
                                                ImmutableMap.of())))));
    }

    @Test
    public void testGlobalAggregationPushdown()
    {
        assertPlan(
                "SELECT count(*), sum(amount), avg(amount), min(amount), max(amount) FROM test_table",
                any(
                        project(
                                tableScan(
                                        table -> {
                                            MongoTableHandle handle = (MongoTableHandle) table;
                                            if (handle.aggregation().isEmpty()) {
                                                return false;
                                            }
                                            MongoAggregation agg = handle.aggregation().get();
                                            return agg.groupingSets().equals(ImmutableList.of(ImmutableList.of()))
                                                    && agg.accumulators().size() == 5;
                                        },
                                        TupleDomain.all(),
                                        ImmutableMap.of()))));
    }

    @Test
    public void testGroupByAggregationPushdown()
    {
        assertPlan(
                "SELECT region, count(*), sum(amount) FROM test_table GROUP BY region",
                any(
                        project(
                                tableScan(
                                        table -> {
                                            MongoTableHandle handle = (MongoTableHandle) table;
                                            if (handle.aggregation().isEmpty()) {
                                                return false;
                                            }
                                            MongoAggregation agg = handle.aggregation().get();
                                            return agg.groupingSets().size() == 1
                                                    && agg.groupingSets().get(0).stream().anyMatch(col -> col.baseName().equals("region"))
                                                    && agg.accumulators().size() == 2;
                                        },
                                        TupleDomain.all(),
                                        ImmutableMap.of()))));
    }

    @Test
    public void testAggregationPushdownWithFilter()
    {
        assertPlan(
                "SELECT region, count(*) FROM test_table WHERE amount > 10.0 GROUP BY region",
                anyTree(
                        tableScan(
                                table -> {
                                    MongoTableHandle handle = (MongoTableHandle) table;
                                    return handle.aggregation().isPresent()
                                            && !handle.constraint().isAll();
                                },
                                TupleDomain.all(),
                                ImmutableMap.of())));
    }

    @Test
    public void testUnsupportedAggregationFallback()
    {
        // DISTINCT aggregation
        assertPlan(
                "SELECT count(DISTINCT region) FROM test_table",
                anyTree(
                        node(
                                AggregationNode.class,
                                anyTree(
                                        tableScan(
                                                table -> ((MongoTableHandle) table).aggregation().isEmpty(),
                                                TupleDomain.all(),
                                                ImmutableMap.of())))));

        // FILTER aggregation
        assertPlan(
                "SELECT count(*) FILTER (WHERE amount > 10.0) FROM test_table",
                anyTree(
                        node(
                                AggregationNode.class,
                                anyTree(
                                        tableScan(
                                                table -> ((MongoTableHandle) table).aggregation().isEmpty(),
                                                TupleDomain.all(),
                                                ImmutableMap.of())))));

        // Multi grouping sets
        assertPlan(
                "SELECT region, count(*) FROM test_table GROUP BY GROUPING SETS ((region), ())",
                anyTree(
                        node(
                                AggregationNode.class,
                                anyTree(
                                        tableScan(
                                                table -> ((MongoTableHandle) table).aggregation().isEmpty(),
                                                TupleDomain.all(),
                                                ImmutableMap.of())))));
    }
}
