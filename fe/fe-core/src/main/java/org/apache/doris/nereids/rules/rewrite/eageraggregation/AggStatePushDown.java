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

package org.apache.doris.nereids.rules.rewrite.eageraggregation;

import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.visitor.DefaultPlanRewriter;
import org.apache.doris.nereids.trees.plans.visitor.PlanVisitor;

import com.google.common.collect.ImmutableList;

import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Visits aggregates bottom-up. Each eligible aggregate starts a separate descent through
 * its join tree. At each join, the functions on one side determine whether the other side
 * must supply a row count. The same join attaches that count to the states which consume it.
 */
final class AggStatePushDown extends DefaultPlanRewriter<Void> {
    private final PushDownVisitor pushDownVisitor;

    AggStatePushDown(boolean allLevels) {
        this.pushDownVisitor = new PushDownVisitor(allLevels);
    }

    @Override
    public Plan visitLogicalAggregate(LogicalAggregate<? extends Plan> aggregate, Void context) {
        aggregate = (LogicalAggregate<?>) super.visitLogicalAggregate(aggregate, context);
        Optional<PushDownContext> request = PushDownContext.fromAggregate(aggregate);
        if (request.isEmpty()) {
            return aggregate;
        }
        PushDownResult result = aggregate.child().accept(pushDownVisitor, request.get());
        return result.hasPushedAgg
                ? AggStatePlanBuilder.buildFinalAggregate(aggregate, result)
                : aggregate;
    }

    /**
     * Each join input returns all requested states, even if it supplies them from raw rows.
     * Above the first join we only look for an opportunity to push down the original aggregate.
     */
    private static final class PushDownVisitor extends PlanVisitor<PushDownResult, PushDownContext> {
        private final boolean allLevels;

        PushDownVisitor(boolean allLevels) {
            this.allLevels = allLevels;
        }

        @Override
        public PushDownResult visit(Plan plan, PushDownContext context) {
            return buildFromRows(context);
        }

        @Override
        public PushDownResult visitLogicalProject(LogicalProject<? extends Plan> project, PushDownContext context) {
            if (project.isDistinct() || !project.isAllSlots()) {
                return buildFromRows(context);
            }
            // Retain the original input in case descent stops below a chain of slot projections.
            return project.child().accept(this, context);
        }

        @Override
        public PushDownResult visitLogicalJoin(LogicalJoin<? extends Plan, ? extends Plan> join,
                PushDownContext parent) {
            if (parent.isPushDisabledByHint()) {
                return AggStatePlanBuilder.buildSingletonStates(parent);
            }
            if (!join.getJoinType().isInnerJoin() || join.isMarkJoin() || join.getHashJoinConjuncts().isEmpty()
                    || !join.getOtherJoinConjuncts().isEmpty()
                    || !join.getHashJoinConjuncts().stream().allMatch(expr -> expr instanceof EqualTo
                            && expr.child(0) instanceof Slot && expr.child(1) instanceof Slot)) {
                return buildFromRows(parent);
            }
            Map<ExprId, AggregateFunction> leftFunctions = new LinkedHashMap<>();
            Map<ExprId, AggregateFunction> rightFunctions = new LinkedHashMap<>();
            parent.functions.forEach((id, fn) -> {
                // COUNT(*) may start on either input. The opposite input supplies its multiplicity.
                if (fn.getInputSlots().isEmpty() || join.left().getOutputSet().containsAll(fn.getInputSlots())) {
                    leftFunctions.put(id, fn);
                } else {
                    rightFunctions.put(id, fn);
                }
            });
            boolean addUnion = parent.hasPassedJoin && allLevels && !parent.hasUniqueKeys();
            // Reuse the COUNT(*) path for a grouped join. Its left count state is weighted by
            // the right row count, so neither count needs to be a grouping key.
            if (addUnion && parent.needRowCount && leftFunctions.values().stream()
                    .noneMatch(fn -> fn instanceof Count && ((Count) fn).isCountStar())) {
                leftFunctions.put(StatementScopeIdGenerator.newExprId(), new Count());
            }
            boolean forwardCounts = parent.needRowCount && !addUnion;
            Set<Slot> keys = new LinkedHashSet<>(parent.keys);
            keys.addAll(join.getConditionSlot());
            PushDownContext leftContext = parent.forJoinInput(join.left(), keys, leftFunctions,
                    forwardCounts || needsOppositeCount(rightFunctions));
            PushDownContext rightContext = parent.forJoinInput(join.right(), keys, rightFunctions,
                    forwardCounts || needsOppositeCount(leftFunctions));
            PushDownResult left = join.left().accept(this, leftContext);
            PushDownResult right = join.right().accept(this, rightContext);
            if (!left.hasPushedAgg && !right.hasPushedAgg) {
                // Both inputs stayed raw. The join may still be grouped by a parent join's keys.
                return buildFromRows(parent);
            }
            Map<ExprId, StateInput> states = new LinkedHashMap<>();
            left.states.forEach((id, state) -> states.put(id, state.withWeights(right.rowCountFactors)));
            right.states.forEach((id, state) -> states.put(id, state.withWeights(left.rowCountFactors)));
            Plan rewritten = join.withChildren(left.plan, right.plan);
            if (addUnion) {
                return AggStatePlanBuilder.buildPartialUnion(rewritten, states, parent);
            }
            List<Slot> counts = forwardCounts
                    ? ImmutableList.<Slot>builder().addAll(left.rowCountFactors).addAll(right.rowCountFactors).build()
                    : ImmutableList.of();
            return PushDownResult.pushed(rewritten, states, counts);
        }

        private static boolean needsOppositeCount(Map<ExprId, AggregateFunction> functions) {
            return functions.values().stream().anyMatch(StateInput::needsWeight);
        }

        /** No partial states were produced below this node. Only join inputs need initial states. */
        private static PushDownResult buildFromRows(PushDownContext context) {
            if (!context.hasPassedJoin) {
                return PushDownResult.unchanged(context.input);
            }
            return context.isPushDisabledByHint() || context.hasUniqueKeys()
                    ? AggStatePlanBuilder.buildSingletonStates(context)
                    : AggStatePlanBuilder.buildPartialCombine(context);
        }
    }
}
