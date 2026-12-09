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

import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.agg.DuplicateInsensitive;
import org.apache.doris.nereids.trees.expressions.functions.combinator.MergeCombinator;
import org.apache.doris.nereids.trees.expressions.functions.combinator.UnionCombinator;
import org.apache.doris.nereids.trees.expressions.functions.combinator.WeightedStateCombinator;

import com.google.common.collect.ImmutableList;

import java.util.List;

/**
 * Tracks one aggregate function's state after pushdown and how the next aggregation should
 * combine it. A {@link PushDownResult} can carry several such states with different weights.
 */
final class StateInput {
    /** A state slot produced by COMBINE or UNION, or a per-row expression such as {@code sum_state(x)}. */
    final Expression state;

    /** Aggregate function used to build the combinators, with input types and nullability already adjusted. */
    final AggregateFunction function;

    /** Counts from opposite join inputs whose repetitions have yet to be applied to this state. */
    private final List<Slot> weights;

    StateInput(AggregateFunction function, Expression state) {
        this(function, state, ImmutableList.of());
    }

    private StateInput(AggregateFunction function, Expression state, List<Slot> weights) {
        this.function = function;
        this.state = state;
        this.weights = weights;
    }

    static boolean needsWeight(AggregateFunction function) {
        return !(function instanceof DuplicateInsensitive);
    }

    StateInput withWeights(List<Slot> additional) {
        if (additional.isEmpty() || !needsWeight(function)) {
            return this;
        }
        return new StateInput(function, state,
                ImmutableList.<Slot>builder().addAll(weights).addAll(additional).build());
    }

    AggregateFunction merge() {
        return weights.isEmpty() ? new MergeCombinator(ImmutableList.of(state), function) : weighted(false);
    }

    AggregateFunction union() {
        return weights.isEmpty() ? new UnionCombinator(ImmutableList.of(state), function) : weighted(true);
    }

    private WeightedStateCombinator weighted(boolean returnsState) {
        // Pass independent counts as separate arguments. Their product can overflow BIGINT even for SUM(0).
        List<Expression> arguments = ImmutableList.<Expression>builder().add(state).addAll(weights).build();
        return new WeightedStateCombinator(arguments, function, returnsState);
    }
}
