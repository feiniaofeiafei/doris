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

import org.apache.doris.nereids.sqltest.SqlTestBase;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.functions.combinator.CombineCombinator;
import org.apache.doris.nereids.trees.expressions.functions.combinator.UnionCombinator;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalPartialAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.physical.PhysicalHashAggregate;
import org.apache.doris.nereids.util.PlanChecker;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

class ExperimentalPartialAggRewriteTest extends SqlTestBase {
    private static final String Q55 = "SELECT /*+ LEADING(store_sales date_dim item) */"
            + " i_brand_id AS brand_id, i_brand AS brand, sum(ss_ext_sales_price) AS ext_price"
            + " FROM date_dim, store_sales, item"
            + " WHERE d_date_sk = ss_sold_date_sk AND ss_item_sk = i_item_sk"
            + " AND i_manager_id = 28 AND d_moy = 11 AND d_year = 1999"
            + " GROUP BY i_brand, i_brand_id ORDER BY ext_price DESC, brand_id ASC LIMIT 100";

    @Override
    protected void runBeforeAll() throws Exception {
        super.runBeforeAll();
        connectContext.getSessionVariable().setDisableNereidsRules("PRUNE_EMPTY_PARTITION");
    }

    @Test
    void buildsBothPartialAggregatesOnlyWhenEnabled() {
        PlanChecker.from(connectContext).checkExplain(Q55, planner ->
                Assertions.assertFalse(planner.getRewrittenPlan().anyMatch(LogicalPartialAggregate.class::isInstance)));

        connectContext.getSessionVariable().enableExperimentalPartialAgg = true;
        try {
            PlanChecker.from(connectContext).checkExplain(Q55, planner -> {
                Plan rewritten = planner.getRewrittenPlan();
                List<LogicalPartialAggregate<?>> partials =
                        rewritten.collectToList(LogicalPartialAggregate.class::isInstance);
                Assertions.assertEquals(2, partials.size(), rewritten.treeString());
                LogicalPartialAggregate<?> union = partials.stream()
                        .filter(plan -> plan.getOutputExpressions().stream()
                                .anyMatch(output -> output.anyMatch(UnionCombinator.class::isInstance)))
                        .findFirst().orElseThrow();
                LogicalPartialAggregate<?> combine = partials.stream()
                        .filter(plan -> plan.getOutputExpressions().stream()
                                .anyMatch(output -> output.anyMatch(CombineCombinator.class::isInstance)))
                        .findFirst().orElseThrow();
                Plan unionInput = union.child();
                while (unionInput instanceof LogicalProject) {
                    unionInput = unionInput.child(0);
                }
                LogicalJoin<?, ?> firstJoin = Assertions.assertInstanceOf(LogicalJoin.class, unionInput);
                Assertions.assertTrue(firstJoin.anyMatch(node -> node == combine));
                Assertions.assertEquals(Set.of("ss_sold_date_sk", "ss_item_sk"), groupingKeys(combine));
                Assertions.assertEquals(Set.of("ss_item_sk"), groupingKeys(union));
                Plan optimized = planner.getOptimizedPlan();
                List<PhysicalHashAggregate<?>> localStates = optimized.collectToList(
                        node -> node instanceof PhysicalHashAggregate
                                && ((PhysicalHashAggregate<?>) node).getAggregateParam().producesAggState);
                Assertions.assertEquals(2, localStates.size(), optimized.treeString());
                Assertions.assertTrue(optimized.treeString().contains("sum_merge"), optimized.treeString());
            });
            PlanChecker.from(connectContext).checkExplain(Q55.replace("sum(", "sum(DISTINCT "), planner ->
                    Assertions.assertFalse(
                            planner.getRewrittenPlan().anyMatch(LogicalPartialAggregate.class::isInstance)));
        } finally {
            connectContext.getSessionVariable().enableExperimentalPartialAgg = false;
        }
    }

    private static Set<String> groupingKeys(LogicalPartialAggregate<?> agg) {
        return agg.getGroupByExpressions().stream().map(NamedExpression.class::cast)
                .map(NamedExpression::getName).collect(Collectors.toSet());
    }
}
