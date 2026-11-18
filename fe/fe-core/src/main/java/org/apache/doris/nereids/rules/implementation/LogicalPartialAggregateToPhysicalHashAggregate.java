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

package org.apache.doris.nereids.rules.implementation;

import org.apache.doris.nereids.rules.Rule;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.nereids.trees.expressions.AggregateExpression;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateParam;
import org.apache.doris.nereids.trees.plans.physical.PhysicalHashAggregate;

import com.google.common.collect.ImmutableList;

import java.util.List;

/** Implements a partial aggregate with one local streaming hash aggregate. */
public class LogicalPartialAggregateToPhysicalHashAggregate extends OneImplementationRuleFactory {
    @Override
    public Rule build() {
        return logicalPartialAggregate().then(aggregate -> {
            AggregateParam param = AggregateParam.LOCAL_STATE;
            List<NamedExpression> outputs = aggregate.getOutputExpressions().stream()
                    .map(output -> output instanceof Alias
                            ? ((Alias) output).withChildren(ImmutableList.of(
                                    new AggregateExpression((AggregateFunction) output.child(0), param)))
                            : output)
                    .collect(ImmutableList.toImmutableList());
            return new PhysicalHashAggregate<>(aggregate.getGroupByExpressions(), outputs, param,
                    true, aggregate.getLogicalProperties(), false, aggregate.child());
        }).toRule(RuleType.LOGICAL_PARTIAL_AGGREGATE_TO_PHYSICAL_HASH_AGGREGATE);
    }
}
