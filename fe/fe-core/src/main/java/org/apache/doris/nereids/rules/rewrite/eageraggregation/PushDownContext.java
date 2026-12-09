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
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.agg.Max;
import org.apache.doris.nereids.trees.expressions.functions.agg.Min;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Requirements for a subtree. Keys must survive grouping and join predicates. */
final class PushDownContext {
    /** Original input of the aggregate or join, including any slot projections we traverse. */
    final Plan input;
    final Set<Slot> keys;
    final Map<ExprId, AggregateFunction> functions;
    /** Whether the parent needs this input's multiplicity as a numeric weight. */
    final boolean needRowCount;
    /** True after descending into either input of a join during this pushdown. */
    final boolean hasPassedJoin;
    private final Set<ExprId> noPushFunctions;

    private PushDownContext(Plan input, Set<Slot> keys, Map<ExprId, AggregateFunction> functions,
            boolean needRowCount, boolean hasPassedJoin, Set<ExprId> noPushFunctions) {
        this.input = input;
        this.keys = keys;
        this.functions = functions;
        this.needRowCount = needRowCount;
        this.hasPassedJoin = hasPassedJoin;
        this.noPushFunctions = noPushFunctions;
    }

    static Optional<PushDownContext> fromAggregate(LogicalAggregate<? extends Plan> aggregate) {
        if (!aggregate.isNormalized() || aggregate.getSourceRepeat().isPresent()
                || aggregate.getPartitionExpressions().isPresent()
                || !aggregate.getGroupByExpressions().stream().allMatch(Slot.class::isInstance)) {
            return Optional.empty();
        }
        Set<Slot> keys = new LinkedHashSet<>();
        aggregate.getGroupByExpressions().forEach(key -> keys.add((Slot) key));
        Map<ExprId, AggregateFunction> functions = new LinkedHashMap<>();
        // Hints apply to SQL outputs only, never to an internal COUNT(*) added for a parent join.
        Set<ExprId> noPushFunctions = new LinkedHashSet<>();
        for (NamedExpression output : aggregate.getOutputExpressions()) {
            if (keys.contains(output)) {
                continue;
            }
            if (!(output instanceof Alias) || !(output.child(0) instanceof AggregateFunction)) {
                return Optional.empty();
            }
            AggregateFunction fn = (AggregateFunction) output.child(0);
            if (!supported(fn) || !aggregate.child().getOutputSet().containsAll(fn.getInputSlots())) {
                return Optional.empty();
            }
            functions.put(output.getExprId(), fn);
            if (EagerAggHints.decide(fn).orElse(null) == EagerAggHints.Action.NOPUSH) {
                noPushFunctions.add(output.getExprId());
            }
        }
        if (functions.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(new PushDownContext(aggregate.child(), keys, functions, false, false, noPushFunctions));
    }

    PushDownContext forJoinInput(Plan input, Set<Slot> keys, Map<ExprId, AggregateFunction> functions,
            boolean needRowCount) {
        Set<Slot> inputKeys = new LinkedHashSet<>(keys);
        inputKeys.retainAll(input.getOutputSet());
        return new PushDownContext(input, inputKeys, functions, needRowCount, true, noPushFunctions);
    }

    boolean hasUniqueKeys() {
        return input.getLogicalProperties().getTrait().isUniqueAndNotNull(keys);
    }

    boolean isPushDisabledByHint() {
        return hasPassedJoin && !Collections.disjoint(functions.keySet(), noPushFunctions);
    }

    private static boolean supported(AggregateFunction fn) {
        if (fn.isDistinct()) {
            return false;
        }
        if (fn instanceof Count && ((Count) fn).isCountStar()) {
            return true;
        }
        if (fn.arity() != 1 || !(fn.child(0) instanceof Slot)) {
            return false;
        }
        return fn instanceof Min || fn instanceof Max || fn instanceof Count
                || (fn instanceof Sum && (fn.child(0).getDataType().isIntegralType()
                        || fn.child(0).getDataType().isDecimalLikeType()));
    }
}
