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

import org.apache.doris.nereids.glue.translator.PhysicalPlanTranslator;
import org.apache.doris.nereids.glue.translator.PlanTranslatorContext;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.trees.expressions.AggregateExpression;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateParam;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.trees.expressions.functions.combinator.CombineCombinator;
import org.apache.doris.nereids.trees.expressions.functions.combinator.StateCombinator;
import org.apache.doris.nereids.trees.expressions.functions.combinator.UnionCombinator;
import org.apache.doris.nereids.trees.expressions.literal.DecimalV3Literal;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.plans.AggMode;
import org.apache.doris.nereids.trees.plans.AggPhase;
import org.apache.doris.nereids.trees.plans.logical.LogicalOneRowRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalPartialAggregate;
import org.apache.doris.nereids.trees.plans.physical.PhysicalHashAggregate;
import org.apache.doris.nereids.trees.plans.physical.PhysicalOneRowRelation;
import org.apache.doris.nereids.types.AggStateType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.planner.AggregationNode;
import org.apache.doris.planner.PlanFragment;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.thrift.TAggregationNode;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

class LogicalPartialAggregateTest {
    @Test
    void implementsOneStreamingAggregateWithTypedStates() {
        ConnectContext context = MemoTestUtils.createConnectContext();
        LogicalOneRowRelation input = new LogicalOneRowRelation(StatementScopeIdGenerator.newRelationId(),
                ImmutableList.of(new Alias(new IntegerLiteral(1), "id"),
                        new Alias(new DecimalV3Literal(new BigDecimal("12.34")), "amount")));
        Slot key = input.getOutput().get(0);
        Slot value = input.getOutput().get(1);
        Sum sum = new Sum(value);
        CombineCombinator combine = new CombineCombinator(ImmutableList.of(value), sum);
        Alias output = new Alias(combine, "state");
        LogicalPartialAggregate<LogicalOneRowRelation> logical = new LogicalPartialAggregate<>(
                ImmutableList.of(key), ImmutableList.of(key, output), input);

        PlanChecker checker = PlanChecker.from(context, logical).deriveStats().implement();
        PhysicalHashAggregate<?> physical = Assertions.assertInstanceOf(
                PhysicalHashAggregate.class, checker.getPhysicalPlan());
        PhysicalOneRowRelation physicalInput = Assertions.assertInstanceOf(
                PhysicalOneRowRelation.class, physical.child());
        Assertions.assertEquals(AggPhase.LOCAL, physical.getAggPhase());
        Assertions.assertEquals(AggMode.INPUT_TO_BUFFER, physical.getAggMode());
        Assertions.assertTrue(physical.isMaybeUsingStream());
        Assertions.assertEquals(logical.getOutputExprIds(), physical.getOutputExprIds());
        AggregateExpression state = Assertions.assertInstanceOf(AggregateExpression.class,
                physical.getOutputExpressions().get(1).child(0));
        Assertions.assertEquals(AggregateParam.LOCAL_STATE, state.getAggregateParam());
        AggStateType stateType = Assertions.assertInstanceOf(AggStateType.class, state.getDataType());
        Assertions.assertEquals(combine.getDataType(), stateType);
        Assertions.assertEquals(ImmutableList.of(value.getDataType()), stateType.getSubTypes());
        Assertions.assertEquals(VarcharType.SYSTEM_DEFAULT,
                new AggregateExpression(combine, AggregateParam.LOCAL_BUFFER).getDataType());
        Assertions.assertFalse(logical.getLogicalProperties().getTrait().isUnique(key));
        Assertions.assertFalse(physical.getLogicalProperties().getTrait().isUnique(key));
        Assertions.assertFalse(physical.computeDataTrait().isUnique(key));

        PlanFragment fragment = new PhysicalPlanTranslator(
                new PlanTranslatorContext(checker.getCascadesContext())).translatePlan(physical.withChildren(
                        ImmutableList.of(physicalInput.withPhysicalPropertiesAndStats(PhysicalProperties.GATHER,
                                input.getStats()))));
        AggregationNode aggregation = Assertions.assertInstanceOf(AggregationNode.class, fragment.getPlanRoot());
        Assertions.assertFalse(aggregation.isNeedsFinalize());
        TAggregationNode thrift = aggregation.treeToThrift().getNodes().get(0).agg_node;
        Assertions.assertTrue(thrift.use_streaming_preaggregation);
        Assertions.assertTrue(thrift.isSetOutputAggState());
        Assertions.assertTrue(thrift.isOutputAggState());
        Assertions.assertEquals(stateType.toCatalogDataType(), fragment.getOutputExprs().get(1).getType());
    }

    @Test
    void implementsUnionWithTypedStateOutput() {
        ConnectContext context = MemoTestUtils.createConnectContext();
        IntegerLiteral value = new IntegerLiteral(10);
        Sum sum = new Sum(value);
        StateCombinator state = new StateCombinator(ImmutableList.of(value), sum);
        LogicalOneRowRelation input = new LogicalOneRowRelation(StatementScopeIdGenerator.newRelationId(),
                ImmutableList.of(new Alias(new IntegerLiteral(1), "id"), new Alias(state, "input_state")));
        Slot key = input.getOutput().get(0);
        Slot inputState = input.getOutput().get(1);
        UnionCombinator union = new UnionCombinator(ImmutableList.of(inputState), sum);
        Alias output = new Alias(union, "merged_state");
        LogicalPartialAggregate<LogicalOneRowRelation> logical = new LogicalPartialAggregate<>(
                ImmutableList.of(key), ImmutableList.of(key, output), input);

        PlanChecker checker = PlanChecker.from(context, logical).implement();
        PhysicalHashAggregate<?> physical = Assertions.assertInstanceOf(
                PhysicalHashAggregate.class, checker.getPhysicalPlan());
        PhysicalOneRowRelation physicalInput = Assertions.assertInstanceOf(
                PhysicalOneRowRelation.class, physical.child());
        PlanFragment fragment = new PhysicalPlanTranslator(
                new PlanTranslatorContext(checker.getCascadesContext())).translatePlan(physical.withChildren(
                        ImmutableList.of(physicalInput.withPhysicalPropertiesAndStats(PhysicalProperties.GATHER,
                                input.getStats()))));
        AggregationNode aggregation = Assertions.assertInstanceOf(AggregationNode.class, fragment.getPlanRoot());
        Assertions.assertFalse(aggregation.isNeedsFinalize());
        TAggregationNode thrift = aggregation.treeToThrift().getNodes().get(0).getAggNode();
        Assertions.assertTrue(thrift.isUseStreamingPreaggregation());
        Assertions.assertTrue(thrift.isSetOutputAggState());
        Assertions.assertTrue(thrift.isOutputAggState());
        Assertions.assertEquals(inputState.getDataType().toCatalogDataType(),
                fragment.getOutputExprs().get(1).getType());
    }
}
