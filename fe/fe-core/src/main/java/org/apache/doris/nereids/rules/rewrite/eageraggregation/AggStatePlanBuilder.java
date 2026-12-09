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

import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.combinator.CombineCombinator;
import org.apache.doris.nereids.trees.expressions.functions.combinator.FinalizeCombinator;
import org.apache.doris.nereids.trees.expressions.functions.combinator.StateCombinator;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Nullable;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalPartialAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;

import com.google.common.collect.ImmutableList;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/** Builds a single grouping boundary. The visitor decides where the boundary belongs. */
final class AggStatePlanBuilder {
    private final Plan child;
    private final Set<Slot> keys;
    private final Map<ExprId, StateInput> states = new LinkedHashMap<>();
    // Each requested function has one source in the join tree. COUNT(*) may also supply a weight.
    private final Map<AggregateFunction, Alias> stateOutputs = new LinkedHashMap<>();

    private AggStatePlanBuilder(Plan child, Set<Slot> keys) {
        this.child = child;
        this.keys = keys;
    }

    static PushDownResult buildSingletonStates(PushDownContext request) {
        Map<ExprId, StateInput> states = new LinkedHashMap<>();
        buildInitialAggStates(request, states, StateCombinator::create);
        return PushDownResult.raw(request.input, states);
    }

    static PushDownResult buildPartialCombine(PushDownContext request) {
        AggStatePlanBuilder builder = new AggStatePlanBuilder(request.input, request.keys);
        buildInitialAggStates(request, builder.states, builder::combine);
        if (request.needRowCount) {
            builder.combine(countRows());
        }
        return builder.buildPartial(request.needRowCount);
    }

    private Slot combine(AggregateFunction function) {
        return stateOutputs.computeIfAbsent(function,
                fn -> new Alias(new CombineCombinator(fn.children(), fn))).toSlot();
    }

    private static void buildInitialAggStates(PushDownContext request, Map<ExprId, StateInput> states,
            Function<AggregateFunction, Expression> buildState) {
        request.functions.forEach((id, fn) -> {
            AggregateFunction nested = stateFunction(fn);
            states.put(id, new StateInput(nested, buildState.apply(nested)));
        });
    }

    static PushDownResult buildPartialUnion(Plan join, Map<ExprId, StateInput> inputs, PushDownContext request) {
        AggStatePlanBuilder builder = new AggStatePlanBuilder(join, request.keys);
        inputs.forEach((id, state) -> {
            Alias output = builder.stateOutputs.computeIfAbsent(state.function, fn -> new Alias(state.union()));
            // A local COUNT(*) is finalized here. Only requested states continue past this boundary.
            if (request.functions.containsKey(id)) {
                builder.states.put(id, new StateInput(state.function, output.toSlot()));
            }
        });
        return builder.buildPartial(request.needRowCount);
    }

    static Plan buildFinalAggregate(LogicalAggregate<?> original, PushDownResult result) {
        List<NamedExpression> outputs = new ArrayList<>();
        for (NamedExpression output : original.getOutputExpressions()) {
            StateInput state = result.states.get(output.getExprId());
            outputs.add(state == null ? output : ((Alias) output).withChildren(ImmutableList.of(state.merge())));
        }
        return original.withAggOutputChild(outputs, result.plan);
    }

    private PushDownResult buildPartial(boolean needRowCount) {
        // A keys-only input (e.g. opposite MAX) needs a state even when no weight is requested.
        if (stateOutputs.isEmpty()) {
            combine(countRows());
        }
        List<NamedExpression> expressions = ImmutableList.<NamedExpression>builder()
                .addAll(keys).addAll(stateOutputs.values()).build();
        Plan plan = new LogicalPartialAggregate<>(ImmutableList.copyOf(keys), expressions, child);
        return needRowCount ? exposeCount(plan, stateOutputs.get(countRows()))
                : PushDownResult.pushed(plan, states, ImmutableList.of());
    }

    private PushDownResult exposeCount(Plan plan, Alias countState) {
        Slot countSlot = countState.toSlot();
        Alias count = new Alias(new FinalizeCombinator(ImmutableList.of(countSlot), countRows()), "rows");
        List<NamedExpression> projects = new ArrayList<>(plan.getOutput());
        if (states.values().stream().noneMatch(input -> input.state.equals(countSlot))) {
            projects.remove(countSlot);
        }
        projects.add(count);
        return PushDownResult.pushed(new LogicalProject<>(projects, plan), states, ImmutableList.of(count.toSlot()));
    }

    private static Count countRows() {
        return new Count(new IntegerLiteral(1));
    }

    /** Bind the state producer and its consumers to the result type of the original aggregate. */
    private static AggregateFunction stateFunction(AggregateFunction fn) {
        if (fn instanceof Count && ((Count) fn).isCountStar()) {
            return countRows();
        }
        Expression argument = fn.child(0);
        if (fn.nullable() && !argument.nullable()) {
            // A scalar SUM/MIN/MAX over a NOT NULL column must still return NULL on empty input.
            return fn.withChildren(ImmutableList.of(new Nullable(argument)));
        }
        return fn;
    }
}
