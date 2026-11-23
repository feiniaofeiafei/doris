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

import org.apache.doris.nereids.jobs.JobContext;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.trees.expressions.functions.combinator.CombineCombinator;
import org.apache.doris.nereids.trees.expressions.functions.combinator.MergeCombinator;
import org.apache.doris.nereids.trees.expressions.functions.combinator.UnionCombinator;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalPartialAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.visitor.CustomRewriter;
import org.apache.doris.nereids.trees.plans.visitor.DefaultPlanRewriter;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Sets;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/** Force the two partial aggregation placements used in the Q55 experiment. */
public class ExperimentalPartialAggRewrite extends DefaultPlanRewriter<JobContext> implements CustomRewriter {
    @Override
    public Plan rewriteRoot(Plan plan, JobContext context) {
        return plan.accept(this, context);
    }

    @Override
    public Plan visitLogicalAggregate(LogicalAggregate<? extends Plan> agg, JobContext context) {
        agg = (LogicalAggregate<? extends Plan>) super.visitLogicalAggregate(agg, context);
        if (!agg.isNormalized() || agg.getSourceRepeat().isPresent() || agg.getPartitionExpressions().isPresent()
                || agg.getGroupByExpressions().isEmpty()
                || !agg.getGroupByExpressions().stream().allMatch(Slot.class::isInstance)) {
            return agg;
        }

        Alias sumOutput = null;
        for (NamedExpression output : agg.getOutputExpressions()) {
            if (agg.getGroupByExpressions().contains(output)) {
                continue;
            }
            if (sumOutput != null || !(output instanceof Alias) || !(output.child(0) instanceof Sum)) {
                return agg;
            }
            sumOutput = (Alias) output;
        }
        if (sumOutput == null || !(sumOutput.child(0).child(0) instanceof Slot)) {
            return agg;
        }
        Sum sum = (Sum) sumOutput.child(0);
        if (sum.isDistinct() || !(sum.child(0).getDataType().isDecimalLikeType()
                || sum.child(0).getDataType().isIntegralType())) {
            return agg;
        }
        Slot value = (Slot) sum.child(0);

        LogicalJoin<?, ?> upperJoin = innerEquiJoin(agg.child());
        if (upperJoin == null) {
            return agg;
        }
        int upperSide = upperJoin.left().getOutputSet().contains(value) ? 0 : 1;
        LogicalJoin<?, ?> lowerJoin = innerEquiJoin(upperJoin.child(upperSide));
        if (lowerJoin == null) {
            return agg;
        }
        int lowerSide = lowerJoin.left().getOutputSet().contains(value) ? 0 : 1;
        Plan factInput = lowerJoin.child(lowerSide);
        if (!factInput.getOutputSet().contains(value)) {
            return agg;
        }

        // Carry keys needed by ancestors, including any final grouping keys from the first dimension.
        List<Slot> groupingKeys = agg.getGroupByExpressions().stream()
                .map(Slot.class::cast).collect(ImmutableList.toImmutableList());
        Set<Slot> upperRequired = requiredSlots(upperJoin, groupingKeys);
        List<Slot> upperKeys = slotsIn(upperRequired, upperJoin.child(upperSide));
        List<Slot> lowerKeys = slotsIn(requiredSlots(lowerJoin, upperKeys), factInput);
        if (lowerKeys.isEmpty() || upperKeys.isEmpty()) {
            return agg;
        }

        Alias combined = new Alias(new CombineCombinator(sum.children(), sum), "partial_sum");
        LogicalPartialAggregate<Plan> combine = partialAgg(lowerKeys, combined, factInput);
        LogicalJoin<Plan, Plan> firstJoin = replaceChild(lowerJoin, lowerSide, combine);

        Alias united = new Alias(new UnionCombinator(ImmutableList.of(combined.toSlot()), sum), "union_sum");
        LogicalPartialAggregate<Plan> union = partialAgg(upperKeys, united, firstJoin);
        LogicalJoin<Plan, Plan> secondJoin = replaceChild(upperJoin, upperSide, union);

        // Keep the original aggregate output ExprId for the projections and sort above it.
        List<NamedExpression> outputs = new ArrayList<>(agg.getOutputExpressions());
        outputs.set(outputs.indexOf(sumOutput), sumOutput.withChildren(
                ImmutableList.of(new MergeCombinator(ImmutableList.of(united.toSlot()), sum))));
        return agg.withGroupByAndOutput(agg.getGroupByExpressions(), outputs)
                .withChildren(ImmutableList.of(secondJoin));
    }

    private static LogicalJoin<?, ?> innerEquiJoin(Plan plan) {
        // Normalizing aggregates and pruning columns can leave slot-only projections above a join.
        while (plan instanceof LogicalProject && ((LogicalProject<?>) plan).isAllSlots()) {
            plan = plan.child(0);
        }
        if (!(plan instanceof LogicalJoin)) {
            return null;
        }
        LogicalJoin<?, ?> join = (LogicalJoin<?, ?>) plan;
        return join.getJoinType().isInnerJoin() && !join.getHashJoinConjuncts().isEmpty()
                && join.getOtherJoinConjuncts().isEmpty() && !join.isMarkJoin()
                && join.getHashJoinConjuncts().stream().allMatch(predicate -> predicate instanceof EqualTo
                        && predicate.child(0) instanceof Slot && predicate.child(1) instanceof Slot) ? join : null;
    }

    private static Set<Slot> requiredSlots(LogicalJoin<?, ?> join, Iterable<Slot> parentSlots) {
        Set<Slot> slots = Sets.newLinkedHashSet(parentSlots);
        for (Expression conjunct : join.getHashJoinConjuncts()) {
            slots.addAll(conjunct.getInputSlots());
        }
        return slots;
    }

    private static List<Slot> slotsIn(Set<Slot> required, Plan input) {
        return input.getOutput().stream().filter(required::contains).collect(ImmutableList.toImmutableList());
    }

    private static LogicalPartialAggregate<Plan> partialAgg(List<Slot> keys, Alias state, Plan child) {
        return new LogicalPartialAggregate<>(ImmutableList.copyOf(keys),
                ImmutableList.<NamedExpression>builder().addAll(keys).add(state).build(), child);
    }

    private static LogicalJoin<Plan, Plan> replaceChild(LogicalJoin<?, ?> join, int index, Plan child) {
        return join.withChildren(index == 0
                ? ImmutableList.of(child, join.right()) : ImmutableList.of(join.left(), child));
    }
}
