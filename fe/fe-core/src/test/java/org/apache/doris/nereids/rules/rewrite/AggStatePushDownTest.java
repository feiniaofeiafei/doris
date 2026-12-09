// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.doris.nereids.rules.rewrite;

import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.common.Pair;
import org.apache.doris.nereids.rules.rewrite.eageraggregation.PushDownAggregation;
import org.apache.doris.nereids.sqltest.SqlTestBase;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.trees.expressions.functions.combinator.CombineCombinator;
import org.apache.doris.nereids.trees.expressions.functions.combinator.FinalizeCombinator;
import org.apache.doris.nereids.trees.expressions.functions.combinator.MergeCombinator;
import org.apache.doris.nereids.trees.expressions.functions.combinator.StateCombinator;
import org.apache.doris.nereids.trees.expressions.functions.combinator.WeightedStateCombinator;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPartialAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.physical.PhysicalHashAggregate;
import org.apache.doris.nereids.util.LogicalPlanBuilder;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.nereids.util.PlanConstructor;
import org.apache.doris.qe.SessionVariable;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

class AggStatePushDownTest extends SqlTestBase {
    private static final String ONE_JOIN = " FROM T0 JOIN T1 ON T0.id=T1.id GROUP BY T0.id";
    private static final String TWO_JOINS = "SELECT /*+ LEADING(T0 T1 T2) */ T0.id, sum(T0.score),"
            + " sum(T2.score), count(*), max(T1.score) FROM T0 JOIN T1 ON T0.score=T1.id"
            + " JOIN T2 ON T0.id=T2.id GROUP BY T0.id";

    @Override
    protected void runBeforeAll() throws Exception {
        super.runBeforeAll();
        connectContext.getSessionVariable().setDisableNereidsRules("PRUNE_EMPTY_PARTITION");
        createTable("CREATE TABLE state_unique (id BIGINT NOT NULL, v BIGINT) UNIQUE KEY(id)"
                + " DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')");
    }

    @AfterEach
    void resetMode() {
        connectContext.getSessionVariable().setEagerAggregationMode(0);
        connectContext.getSessionVariable().enableExperimentalPartialAgg = false;
    }

    @Test
    void singleSumRequestsTheOppositeCount() {
        for (int mode : List.of(2, 3)) {
            connectContext.getSessionVariable().setEagerAggregationMode(mode);
            PlanChecker.from(connectContext).checkExplain("SELECT T0.id, sum(T0.score)" + ONE_JOIN, planner -> {
                Plan plan = planner.getRewrittenPlan();
                List<LogicalPartialAggregate<?>> partials =
                        plan.collectToList(LogicalPartialAggregate.class::isInstance);
                Assertions.assertEquals(2, partials.size(), plan.treeString());
                LogicalAggregate<?> parent = plan.<LogicalAggregate<?>>collectToList(
                        LogicalAggregate.class::isInstance).get(0);
                WeightedStateCombinator merge = parent.getAggregateFunctions().stream()
                        .filter(WeightedStateCombinator.class::isInstance).map(WeightedStateCombinator.class::cast)
                        .findFirst().orElseThrow();
                LogicalJoin<?, ?> join = plan.<LogicalJoin<?, ?>>collectToList(LogicalJoin.class::isInstance).get(0);
                Plan valueSide = join.left().getOutputSet().contains(merge.child(0)) ? join.left() : join.right();
                Plan countSide = valueSide == join.left() ? join.right() : join.left();
                Assertions.assertTrue(valueSide.getOutputSet().contains(merge.child(0)), plan.treeString());
                Assertions.assertTrue(countSide.getOutputSet().contains(merge.child(1)), plan.treeString());
                Assertions.assertEquals(1, partials.stream().flatMap(p -> p.getOutputExpressions().stream())
                        .filter(e -> e.anyMatch(f -> f instanceof CombineCombinator
                                && ((CombineCombinator) f).getNestedFunction() instanceof Count)).count());
                Assertions.assertEquals(2, stateAggregates(planner.getOptimizedPlan()));
            });
        }
    }

    @Test
    void modesChooseDifferentPlacementsForTheSameJoinTree() {
        // Exercise the public entry point with the earlier experiment also enabled.
        connectContext.getSessionVariable().enableExperimentalPartialAgg = true;
        for (int mode : List.of(2, 3)) {
            connectContext.getSessionVariable().setEagerAggregationMode(mode);
            PlanChecker.from(connectContext).checkExplain(TWO_JOINS, planner -> {
                Plan plan = planner.getRewrittenPlan();
                List<LogicalPartialAggregate<?>> partials =
                        plan.collectToList(LogicalPartialAggregate.class::isInstance);
                int expected = mode == SessionVariable.EAGER_AGG_STATE_ALL_LEVELS ? 4 : 3;
                Assertions.assertEquals(expected, partials.size(), plan.treeString());
                Assertions.assertEquals(expected, stateAggregates(planner.getOptimizedPlan()));
                Assertions.assertEquals(expected - 3, partials.stream()
                        .filter(p -> p.child().anyMatch(LogicalJoin.class::isInstance)).count());
            });
        }
    }

    @Test
    void anUncompressedOppositeInputNeedsNoWeight() throws Exception {
        connectContext.getSessionVariable().setEagerAggregationMode(3);
        connectContext.getSessionVariable().setForceEagerAggHint("sum:t1.score=nopush");
        try {
            PlanChecker.from(connectContext).checkExplain("SELECT sum(T0.score), sum(T1.score)" + ONE_JOIN, planner -> {
                Plan plan = planner.getRewrittenPlan();
                Assertions.assertEquals(1, stateAggregates(planner.getOptimizedPlan()));
                Assertions.assertTrue(plan.anyMatch(n -> ((Plan) n).getExpressions().stream()
                        .anyMatch(e -> e.anyMatch(MergeCombinator.class::isInstance))), plan.treeString());
                Assertions.assertTrue(plan.anyMatch(n -> ((Plan) n).getExpressions().stream()
                        .anyMatch(e -> e.anyMatch(StateCombinator.class::isInstance))), plan.treeString());
            });
        } finally {
            connectContext.getSessionVariable().setForceEagerAggHint("");
        }
    }

    @Test
    void countStarSharesItsStateWithTheOppositeSum() {
        connectContext.getSessionVariable().setEagerAggregationMode(SessionVariable.EAGER_AGG_STATE_ALL_LEVELS);
        LogicalPlan a = PlanConstructor.newDpHyperLogicalOlapScan(1, "a", 0);
        LogicalPlan b = PlanConstructor.newDpHyperLogicalOlapScan(2, "b", 0);
        LogicalPlan ab = new LogicalPlanBuilder(a).join(b, JoinType.INNER_JOIN, Pair.of(0, 0)).build();
        LogicalAggregate<?> original = new LogicalAggregate<>(List.of(),
                List.of(new Alias(new Count()), new Alias(new Sum(b.getOutput().get(1)))), true, Optional.empty(), ab);

        LogicalAggregate<?> root = (LogicalAggregate<?>) new PushDownAggregation().rewriteRoot(original, null);
        LogicalJoin<?, ?> join = (LogicalJoin<?, ?>) root.child();
        LogicalProject<?> left = (LogicalProject<?>) join.left();
        LogicalPartialAggregate<?> partial = (LogicalPartialAggregate<?>) left.child();
        Assertions.assertEquals(1, partial.getOutputExpressions().stream().filter(Alias.class::isInstance).count());
        NamedExpression rows = left.getProjects().stream().filter(Alias.class::isInstance).findFirst().orElseThrow();
        Assertions.assertInstanceOf(FinalizeCombinator.class, rows.child(0));
        WeightedStateCombinator count = (WeightedStateCombinator) root.getOutputExpression(0).child(0);
        WeightedStateCombinator sum = (WeightedStateCombinator) root.getOutputExpression(1).child(0);
        Assertions.assertTrue(left.getOutputSet().contains(count.child(0)));
        Assertions.assertEquals(count.child(0), rows.child(0).child(0));
        Assertions.assertEquals(rows.toSlot(), sum.child(1));
    }

    @Test
    void combineOnlyConsumesEachOppositeCountOnce() {
        connectContext.getSessionVariable().setEagerAggregationMode(SessionVariable.EAGER_AGG_STATE_COMBINE_ONLY);
        LogicalPlan a = PlanConstructor.newDpHyperLogicalOlapScan(1, "a", 0);
        LogicalPlan b = PlanConstructor.newDpHyperLogicalOlapScan(2, "b", 0);
        LogicalPlan c = PlanConstructor.newDpHyperLogicalOlapScan(3, "c", 0);
        LogicalPlan abc = new LogicalPlanBuilder(a).join(b, JoinType.INNER_JOIN, Pair.of(0, 0))
                .join(c, JoinType.INNER_JOIN, Pair.of(1, 0)).build();
        Alias sum = new Alias(new Sum(c.getOutput().get(1)), "total");
        LogicalAggregate<?> original = new LogicalAggregate<>(List.of(), List.of(sum), true, Optional.empty(), abc);

        // A and B provide counts only. SUM(C.age) must use each one exactly once.
        LogicalAggregate<?> root = (LogicalAggregate<?>) new PushDownAggregation().rewriteRoot(original, null);
        Assertions.assertInstanceOf(LogicalJoin.class, root.child());
        LogicalJoin<?, ?> join = (LogicalJoin<?, ?>) root.child();
        LogicalJoin<?, ?> ab = (LogicalJoin<?, ?>) join.left();
        WeightedStateCombinator merge = (WeightedStateCombinator) root.getOutputExpression(0).child(0);
        Assertions.assertFalse(merge.returnsState());
        Assertions.assertEquals(3, merge.arity());
        Assertions.assertTrue(join.right().getOutputSet().contains(merge.child(0)));
        Assertions.assertTrue(ab.left().getOutputSet().contains(merge.child(1)));
        Assertions.assertTrue(ab.right().getOutputSet().contains(merge.child(2)));
        Assertions.assertEquals(sum.getExprId(), root.getOutputExpression(0).getExprId());
    }

    @Test
    void partialUnionGroupsOnlyByParentKeysAndSharesTheJoinedCount() {
        connectContext.getSessionVariable().setEagerAggregationMode(SessionVariable.EAGER_AGG_STATE_ALL_LEVELS);
        LogicalPlan a = PlanConstructor.newDpHyperLogicalOlapScan(1, "a", 0);
        LogicalPlan b = PlanConstructor.newDpHyperLogicalOlapScan(2, "b", 0);
        LogicalPlan c = PlanConstructor.newDpHyperLogicalOlapScan(3, "c", 0);
        LogicalPlan abc = new LogicalPlanBuilder(a).join(b, JoinType.INNER_JOIN, Pair.of(0, 0))
                .join(c, JoinType.INNER_JOIN, Pair.of(1, 0)).build();
        Alias sx = new Alias(new Sum(a.getOutput().get(1)));
        Alias sy = new Alias(new Sum(c.getOutput().get(1)));
        for (boolean selectCount : List.of(false, true)) {
            List<NamedExpression> outputs = selectCount ? List.of(sx, sy, new Alias(new Count())) : List.of(sx, sy);
            LogicalAggregate<?> original = new LogicalAggregate<>(List.of(), outputs, true, Optional.empty(), abc);
            LogicalAggregate<?> root = (LogicalAggregate<?>) new PushDownAggregation().rewriteRoot(original, null);
            LogicalJoin<?, ?> join = (LogicalJoin<?, ?>) root.child();
            LogicalProject<?> project = (LogicalProject<?>) join.left();
            LogicalPartialAggregate<?> partial = (LogicalPartialAggregate<?>) project.child();
            Assertions.assertEquals(List.of(a.getOutput().get(1)), partial.getGroupByExpressions(), root.treeString());
            Assertions.assertEquals(3, partial.getOutputExpressions().size());
            LogicalJoin<?, ?> ab = (LogicalJoin<?, ?>) partial.child();
            NamedExpression count = partial.getOutputExpressions().stream().filter(e -> e instanceof Alias
                    && e.child(0) instanceof WeightedStateCombinator
                    && ((WeightedStateCombinator) e.child(0)).getNestedFunction() instanceof Count)
                    .findFirst().orElseThrow();
            WeightedStateCombinator union = (WeightedStateCombinator) count.child(0);
            Assertions.assertTrue(union.returnsState());
            Assertions.assertEquals(2, union.arity());
            Assertions.assertTrue(ab.left().getOutputSet().contains(union.child(0)));
            Assertions.assertTrue(ab.right().getOutputSet().contains(union.child(1)));
            Assertions.assertFalse(ab.left().anyMatch(LogicalProject.class::isInstance), root.treeString());

            NamedExpression rows = project.getProjects().stream().filter(Alias.class::isInstance)
                    .findFirst().orElseThrow();
            Assertions.assertInstanceOf(FinalizeCombinator.class, rows.child(0));
            Assertions.assertEquals(count.toSlot(), rows.child(0).child(0));
            WeightedStateCombinator merge = (WeightedStateCombinator) root.getOutputExpression(1).child(0);
            Assertions.assertEquals(2, merge.arity());
            Assertions.assertEquals(rows.toSlot(), merge.child(1));
            Assertions.assertEquals(selectCount, project.getOutputSet().contains(count.toSlot()));
            if (selectCount) {
                Assertions.assertEquals(count.toSlot(), root.getOutputExpression(2).child(0).child(0));
            }
        }
    }

    @Test
    void countHintOnlyAppliesToRequestedAggregates() throws Exception {
        connectContext.getSessionVariable().setEagerAggregationMode(SessionVariable.EAGER_AGG_STATE_ALL_LEVELS);
        connectContext.getSessionVariable().setForceEagerAggHint("count:*=nopush");
        try {
            String sql = "SELECT /*+ LEADING(T0 T1 T2) */ sum(T2.score) FROM T0 JOIN T1 ON T0.score=T1.id"
                    + " JOIN T2 ON T0.id=T2.id";
            PlanChecker.from(connectContext).checkExplain(sql, planner -> {
                Plan plan = planner.getRewrittenPlan();
                // The internal COUNT(*) on T0 is still pushed, so all three leaves can aggregate.
                Assertions.assertEquals(4, plan.collectToList(LogicalPartialAggregate.class::isInstance).size(),
                        plan.treeString());
            });
        } finally {
            connectContext.getSessionVariable().setForceEagerAggHint("");
        }
    }

    @Test
    void partialUnionConsumesAllEarlierWeightsBeforeTheLastJoin() {
        connectContext.getSessionVariable().setEagerAggregationMode(SessionVariable.EAGER_AGG_STATE_ALL_LEVELS);
        LogicalPlan a = PlanConstructor.newDpHyperLogicalOlapScan(1, "a", 0);
        LogicalPlan b = PlanConstructor.newDpHyperLogicalOlapScan(2, "b", 0);
        LogicalPlan c = PlanConstructor.newDpHyperLogicalOlapScan(3, "c", 0);
        LogicalPlan d = PlanConstructor.newDpHyperLogicalOlapScan(4, "d", 0);
        LogicalPlan abcd = new LogicalPlanBuilder(a).join(b, JoinType.INNER_JOIN, Pair.of(0, 0))
                .join(c, JoinType.INNER_JOIN, Pair.of(1, 0)).join(d, JoinType.INNER_JOIN, Pair.of(1, 0)).build();
        Alias sum = new Alias(new Sum(c.getOutput().get(1)), "total");
        LogicalAggregate<?> original = new LogicalAggregate<>(List.of(), List.of(sum), true, Optional.empty(), abcd);

        LogicalAggregate<?> root = (LogicalAggregate<?>) new PushDownAggregation().rewriteRoot(original, null);
        LogicalJoin<?, ?> join = (LogicalJoin<?, ?>) root.child();
        LogicalPartialAggregate<?> partial = (LogicalPartialAggregate<?>) join.left();
        LogicalJoin<?, ?> abc = (LogicalJoin<?, ?>) partial.child();
        NamedExpression output = partial.getOutputExpressions().stream().filter(Alias.class::isInstance)
                .findFirst().orElseThrow();
        WeightedStateCombinator union = (WeightedStateCombinator) output.child(0);
        // The A JOIN B partial aggregate folds all contributions into a single count.
        Assertions.assertTrue(union.returnsState());
        Assertions.assertEquals(2, union.arity());
        Assertions.assertTrue(abc.right().getOutputSet().contains(union.child(0)));
        Assertions.assertTrue(abc.left().getOutputSet().contains(union.child(1)));

        WeightedStateCombinator merge = (WeightedStateCombinator) root.getOutputExpression(0).child(0);
        Assertions.assertFalse(merge.returnsState());
        Assertions.assertEquals(2, merge.arity());
        Assertions.assertEquals(output.toSlot(), merge.child(0));
        Assertions.assertTrue(join.right().getOutputSet().contains(merge.child(1)));
    }

    @Test
    void uniqueOppositeKeySkipsTheCountAndTheWeight() {
        connectContext.getSessionVariable().setEagerAggregationMode(2);
        PlanChecker.from(connectContext).checkExplain("SELECT T0.id, sum(T0.score)"
                + " FROM T0 JOIN state_unique u ON T0.id=u.id GROUP BY T0.id", planner -> {
                    Plan plan = planner.getRewrittenPlan();
                    Assertions.assertEquals(1, stateAggregates(planner.getOptimizedPlan()));
                    Assertions.assertFalse(plan.anyMatch(n -> ((Plan) n).getExpressions().stream()
                            .anyMatch(e -> e.anyMatch(WeightedStateCombinator.class::isInstance))), plan.treeString());
                });
    }

    @Test
    void distinctAndOuterJoinKeepTheirOriginalAggregate() {
        connectContext.getSessionVariable().setEagerAggregationMode(2);
        for (String sql : List.of("SELECT sum(DISTINCT T0.score)" + ONE_JOIN,
                "SELECT sum(T0.score)" + ONE_JOIN.replace("JOIN", "LEFT OUTER JOIN"))) {
            PlanChecker.from(connectContext).checkExplain(sql, planner -> Assertions.assertFalse(
                    planner.getRewrittenPlan().anyMatch(LogicalPartialAggregate.class::isInstance)));
        }
    }

    @Test
    void rawJoinCanBeCombinedOnADifferentParentKey() {
        LogicalPlan a = uniqueIdScan(1, "a");
        LogicalPlan b = uniqueIdScan(2, "b");
        LogicalPlan c = PlanConstructor.newLogicalOlapScan(3, "c", 0);
        LogicalPlan ab = new LogicalPlanBuilder(a).join(b, JoinType.INNER_JOIN, Pair.of(0, 0)).build();
        LogicalPlan abc = new LogicalPlanBuilder(ab).join(c, JoinType.INNER_JOIN, Pair.of(1, 1)).build();
        LogicalAggregate<?> original = new LogicalAggregate<>(List.of(), List.of(new Alias(new Count())),
                true, Optional.empty(), ab);
        PushDownAggregation rule = new PushDownAggregation();
        Plan scanOnly = original.withChildren(c);
        for (int mode : List.of(2, 3)) {
            connectContext.getSessionVariable().setEagerAggregationMode(mode);
            Assertions.assertSame(scanOnly, rule.rewriteRoot(scanOnly, null));
            // A.id and B.id are unique, so the same join at the root needs no rewrite.
            Assertions.assertSame(original, rule.rewriteRoot(original, null));

            // A.name can repeat. The outer join needs a single combine over the original A JOIN B.
            Plan rewritten = rule.rewriteRoot(original.withChildren(abc), null);
            List<LogicalPartialAggregate<?>> partials =
                    rewritten.collectToList(LogicalPartialAggregate.class::isInstance);
            Assertions.assertEquals(2, partials.size(), rewritten.treeString());
            LogicalPartialAggregate<?> combined = partials.stream().filter(p -> p.child() == ab)
                    .findFirst().orElseThrow();
            Assertions.assertEquals(List.of(a.getOutput().get(1)), combined.getGroupByExpressions());
            Assertions.assertTrue(combined.getOutputExpressions().stream()
                    .anyMatch(e -> e instanceof Alias && e.child(0) instanceof CombineCombinator));
        }
    }

    private static LogicalOlapScan uniqueIdScan(long id, String name) {
        OlapTable table = PlanConstructor.newOlapTable(id, name, 0, KeysType.UNIQUE_KEYS);
        table.getFullSchema().get(0).setIsAllowNull(false);
        table.getFullSchema().get(1).setIsKey(false);
        return new LogicalOlapScan(PlanConstructor.getNextRelationId(), table, List.of("db"));
    }

    @Test
    void slotProjectsForwardTheJoinRequestOnlyOnce() throws Exception {
        LogicalPlan a = PlanConstructor.newLogicalOlapScan(1, "a", 0);
        LogicalPlan b = PlanConstructor.newLogicalOlapScan(2, "b", 0);
        LogicalPlan c = PlanConstructor.newLogicalOlapScan(3, "c", 0);
        LogicalPlan projected = new LogicalPlanBuilder(a).join(b, JoinType.INNER_JOIN, Pair.of(0, 0))
                .projectAll().projectAll().build();
        LogicalPlan abc = new LogicalPlanBuilder(projected).join(c, JoinType.INNER_JOIN, Pair.of(0, 0)).build();
        LogicalAggregate<?> original = new LogicalAggregate<>(List.of(), List.of(new Alias(new Count())),
                true, Optional.empty(), abc);
        PushDownAggregation rule = new PushDownAggregation();
        for (int mode : List.of(2, 3)) {
            connectContext.getSessionVariable().setEagerAggregationMode(mode);
            Plan rewritten = rule.rewriteRoot(original, null);
            List<LogicalPartialAggregate<?>> partials =
                    rewritten.collectToList(LogicalPartialAggregate.class::isInstance);
            int expected = mode == SessionVariable.EAGER_AGG_STATE_ALL_LEVELS ? 4 : 3;
            Assertions.assertEquals(expected, partials.size(), rewritten.treeString());
            Assertions.assertEquals(expected - 3, partials.stream()
                    .filter(p -> p.child() instanceof LogicalJoin).count());
        }

        // The hint must preserve the entire projected branch, while C still supplies a weight.
        connectContext.getSessionVariable().setForceEagerAggHint("count:*=nopush");
        try {
            LogicalAggregate<?> root = (LogicalAggregate<?>) rule.rewriteRoot(original, null);
            LogicalJoin<?, ?> join = (LogicalJoin<?, ?>) root.child();
            Assertions.assertSame(projected, join.left());
            WeightedStateCombinator merge = (WeightedStateCombinator) root.getOutputExpression(0).child(0);
            Assertions.assertInstanceOf(StateCombinator.class, merge.child(0));
            Assertions.assertTrue(join.right().getOutputSet().contains(merge.child(1)));
        } finally {
            connectContext.getSessionVariable().setForceEagerAggHint("");
        }
    }

    @Test
    void projectBoundariesAtTheRootAndInsideAJoin() {
        connectContext.getSessionVariable().setEagerAggregationMode(2);
        LogicalPlan a = PlanConstructor.newLogicalOlapScan(1, "a", 0);
        LogicalPlan b = PlanConstructor.newLogicalOlapScan(2, "b", 0);
        LogicalPlan c = PlanConstructor.newLogicalOlapScan(3, "c", 0);
        LogicalPlanBuilder ab = new LogicalPlanBuilder(a).join(b, JoinType.INNER_JOIN, Pair.of(0, 0));
        PushDownAggregation rule = new PushDownAggregation();
        LogicalAggregate<?> aggregate = new LogicalAggregate<>(List.of(), List.of(new Alias(new Count())),
                true, Optional.empty(), ab.projectAll().projectAll().build());
        Plan throughSlots = rule.rewriteRoot(aggregate, null);
        Assertions.assertEquals(2, throughSlots.collectToList(LogicalPartialAggregate.class::isInstance).size());

        LogicalPlan projected = ab.alias(List.of(0), List.of("join_key")).projectAll().build();
        Plan blockedRoot = aggregate.withChildren(projected);
        Assertions.assertSame(blockedRoot, rule.rewriteRoot(blockedRoot, null));

        Plan abc = new LogicalPlanBuilder(projected).join(c, JoinType.INNER_JOIN, Pair.of(0, 0)).build();
        Plan rewritten = rule.rewriteRoot(aggregate.withChildren(abc), null);
        List<LogicalPartialAggregate<?>> partials = rewritten.collectToList(LogicalPartialAggregate.class::isInstance);
        Assertions.assertEquals(2, partials.size(), rewritten.treeString());
        Assertions.assertTrue(partials.stream().anyMatch(partial -> partial.child() == projected));
        Assertions.assertTrue(partials.stream().anyMatch(partial -> partial.child() == c));
    }

    private static long stateAggregates(Plan plan) {
        return plan.collectToList(node -> node instanceof PhysicalHashAggregate
                && ((PhysicalHashAggregate<?>) node).getAggregateParam().producesAggState).size();
    }
}
