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

import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.plans.Plan;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;

import java.util.List;
import java.util.Map;

/**
 * Result of pushing aggregation into one plan subtree.
 * A subtree can supply several {@link StateInput} instances, one per requested aggregate output.
 */
final class PushDownResult {
    /** The rewritten subtree, or the original plan if no partial aggregate was added. */
    final Plan plan;

    /** Maps each original aggregate output's {@link ExprId} to its current state and pending weights. */
    final Map<ExprId, StateInput> states;

    /**
     * Count slots supplied to a parent join. When requested, their product gives the number of rows
     * in the original subtree represented by each output row. A raw row contributes a factor of one.
     * A JOIN B without an intermediate aggregate forwards [nA, nB]. A partial union groups by
     * the requested keys and replaces those factors with [nAB], the finalized joined count.
     */
    final List<Slot> rowCountFactors;

    /** True if this pushdown added a partial aggregate anywhere in the subtree, even just to count rows. */
    final boolean hasPushedAgg;

    private PushDownResult(Plan plan, Map<ExprId, StateInput> states, List<Slot> rowCountFactors,
            boolean hasPushedAgg) {
        this.plan = plan;
        this.states = states;
        this.rowCountFactors = rowCountFactors;
        this.hasPushedAgg = hasPushedAgg;
    }

    /** No join input was aggregated. Keep the original aggregate and its child. */
    static PushDownResult unchanged(Plan plan) {
        return new PushDownResult(plan, ImmutableMap.of(), ImmutableList.of(), false);
    }

    /** Each original row contributes one singleton state per requested function. */
    static PushDownResult raw(Plan plan, Map<ExprId, StateInput> states) {
        return new PushDownResult(plan, states, ImmutableList.of(), false);
    }

    /** At least one partial aggregate was added, possibly only to count rows. */
    static PushDownResult pushed(Plan plan, Map<ExprId, StateInput> states, List<Slot> rowCountFactors) {
        return new PushDownResult(plan, states, rowCountFactors, true);
    }
}
