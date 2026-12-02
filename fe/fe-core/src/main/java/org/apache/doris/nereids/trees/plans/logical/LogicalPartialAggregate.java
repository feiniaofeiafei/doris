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

package org.apache.doris.nereids.trees.plans.logical;

import org.apache.doris.nereids.memo.GroupExpression;
import org.apache.doris.nereids.properties.LogicalProperties;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.functions.combinator.CombineCombinator;
import org.apache.doris.nereids.trees.expressions.functions.combinator.UnionCombinator;
import org.apache.doris.nereids.trees.expressions.functions.combinator.WeightedStateCombinator;
import org.apache.doris.nereids.trees.plans.AbstractPlan;
import org.apache.doris.nereids.trees.plans.BlockFuncDepsPropagation;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.PlanType;
import org.apache.doris.nereids.trees.plans.visitor.PlanVisitor;
import org.apache.doris.nereids.util.Utils;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** Grouped local aggregation that can emit multiple states for the same grouping key. */
public class LogicalPartialAggregate<CHILD_TYPE extends Plan> extends LogicalUnary<CHILD_TYPE>
        implements BlockFuncDepsPropagation {
    private final List<Expression> groupByExpressions;
    private final List<NamedExpression> outputExpressions;

    public LogicalPartialAggregate(List<Expression> groupByExpressions,
            List<NamedExpression> outputExpressions, CHILD_TYPE child) {
        this(groupByExpressions, outputExpressions, Optional.empty(), Optional.empty(), child);
    }

    private LogicalPartialAggregate(List<Expression> groupByExpressions, List<NamedExpression> outputExpressions,
            Optional<GroupExpression> groupExpression, Optional<LogicalProperties> logicalProperties,
            CHILD_TYPE child) {
        super(PlanType.LOGICAL_PARTIAL_AGGREGATE, groupExpression, logicalProperties, child);
        this.groupByExpressions = ImmutableList.copyOf(groupByExpressions);
        this.outputExpressions = ImmutableList.copyOf(outputExpressions);
        Preconditions.checkArgument(!groupByExpressions.isEmpty()
                && groupByExpressions.stream().allMatch(Slot.class::isInstance),
                "Partial aggregation requires normalized grouping keys");
        boolean hasState = false;
        for (NamedExpression output : outputExpressions) {
            if (output instanceof Slot) {
                Preconditions.checkArgument(groupByExpressions.contains(output),
                        "Partial aggregation can only pass through grouping keys");
            } else {
                Preconditions.checkArgument(output instanceof Alias
                        && (output.child(0) instanceof CombineCombinator
                                || output.child(0) instanceof UnionCombinator
                                || (output.child(0) instanceof WeightedStateCombinator
                                        && ((WeightedStateCombinator) output.child(0)).returnsState())),
                        "Partial aggregation requires an aliased state-producing aggregate");
                hasState = true;
            }
        }
        Preconditions.checkArgument(hasState, "Partial aggregation requires at least one aggregate state");
    }

    public List<Expression> getGroupByExpressions() {
        return groupByExpressions;
    }

    public List<NamedExpression> getOutputExpressions() {
        return outputExpressions;
    }

    @Override
    public List<? extends Expression> getExpressions() {
        return ImmutableList.<Expression>builder().addAll(groupByExpressions).addAll(outputExpressions).build();
    }

    @Override
    public List<Slot> computeOutput() {
        return outputExpressions.stream().map(NamedExpression::toSlot).collect(ImmutableList.toImmutableList());
    }

    @Override
    public <R, C> R accept(PlanVisitor<R, C> visitor, C context) {
        return visitor.visitLogicalPartialAggregate(this, context);
    }

    public LogicalPartialAggregate<CHILD_TYPE> withGroupByAndOutput(
            List<Expression> groupBy, List<NamedExpression> outputs) {
        return AbstractPlan.copyWithSameId(this, () -> new LogicalPartialAggregate<>(groupBy, outputs, child()));
    }

    @Override
    public LogicalPartialAggregate<Plan> withChildren(List<Plan> children) {
        return withGroupExprLogicalPropChildren(Optional.empty(), Optional.empty(), children);
    }

    @Override
    public LogicalPartialAggregate<CHILD_TYPE> withGroupExpression(Optional<GroupExpression> groupExpression) {
        return AbstractPlan.copyWithSameId(this, () -> new LogicalPartialAggregate<>(groupByExpressions,
                outputExpressions, groupExpression, Optional.of(getLogicalProperties()), child()));
    }

    @Override
    public LogicalPartialAggregate<Plan> withGroupExprLogicalPropChildren(Optional<GroupExpression> groupExpression,
            Optional<LogicalProperties> logicalProperties, List<Plan> children) {
        Preconditions.checkArgument(children.size() == 1);
        return AbstractPlan.copyWithSameId(this, () -> new LogicalPartialAggregate<>(groupByExpressions,
                outputExpressions, groupExpression, logicalProperties, children.get(0)));
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (other == null || getClass() != other.getClass()) {
            return false;
        }
        LogicalPartialAggregate<?> that = (LogicalPartialAggregate<?>) other;
        return groupByExpressions.equals(that.groupByExpressions) && outputExpressions.equals(that.outputExpressions);
    }

    @Override
    public int hashCode() {
        return Objects.hash(groupByExpressions, outputExpressions);
    }

    @Override
    public String toString() {
        return Utils.toSqlString("LogicalPartialAggregate[" + id.asInt() + "]",
                "groupByExpr", groupByExpressions, "outputExpr", outputExpressions);
    }
}
