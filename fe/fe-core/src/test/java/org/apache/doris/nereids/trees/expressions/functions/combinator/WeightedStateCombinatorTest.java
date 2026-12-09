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

package org.apache.doris.nereids.trees.expressions.functions.combinator;

import org.apache.doris.analysis.FunctionCallExpr;
import org.apache.doris.catalog.Function;
import org.apache.doris.catalog.FunctionRegistry;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.glue.translator.ExpressionTranslator;
import org.apache.doris.nereids.glue.translator.PlanTranslatorContext;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.agg.Avg;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.types.AggStateType;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

class WeightedStateCombinatorTest {
    @Test
    void testWeightedSumPreservesProducerPrecision() {
        ConnectContext context = MemoTestUtils.createConnectContext();
        SlotReference value = new SlotReference("v", DecimalV3Type.createDecimalV3Type(18, 2), true);
        SlotReference weight = new SlotReference("weight", BigIntType.INSTANCE, false);
        for (boolean enabled : new boolean[] {false, true}) {
            context.getSessionVariable().enableDecimal256 = enabled;
            Sum producer = new Sum(value);
            AggStateType type = (AggStateType) new CombineCombinator(producer.children(), producer).getDataType();
            DecimalV3Type expected = DecimalV3Type.createDecimalV3Type(enabled ? 76 : 38, 2);
            Assertions.assertEquals(expected, type.getResultType());

            context.getSessionVariable().enableDecimal256 = !enabled;
            SlotReference state = new SlotReference("s", type, false);
            WeightedStateCombinator union = new WeightedStateCombinator(
                    ImmutableList.of(state, weight), new Sum(value), true);
            Assertions.assertEquals(type, union.getDataType());
            WeightedStateCombinator merge = new WeightedStateCombinator(
                    ImmutableList.of(new SlotReference("u", union.getDataType(), false), weight), new Sum(value), false);
            Assertions.assertEquals(expected, merge.getDataType());
            FunctionCallExpr call = (FunctionCallExpr) ExpressionTranslator.translate(merge, new PlanTranslatorContext());
            Assertions.assertEquals(expected.toCatalogDataType(), call.getFn().getReturnType());
        }
    }

    @Test
    void testBindingAndTranslation() {
        SlotReference value = new SlotReference("value", IntegerType.INSTANCE, true);
        StateCombinator state = StateCombinator.create(new Avg(value));
        SlotReference nullableState = new SlotReference("state", state.getDataType(), true);
        SlotReference weight = new SlotReference("weight", BigIntType.INSTANCE, true);
        SlotReference second = new SlotReference("second", BigIntType.INSTANCE, false);
        List<Expression> arguments = ImmutableList.of(nullableState, weight, second);
        FunctionRegistry registry = new FunctionRegistry();

        for (String name : ImmutableList.of("avg_weighted_union", "avg_weighted_merge")) {
            Assertions.assertTrue(registry.isAggregateFunction(null, name));
            WeightedStateCombinator function = (WeightedStateCombinator) registry
                    .findFunctionBuilder(name, arguments).build(name, arguments).first;
            boolean union = name.endsWith("_union");
            Assertions.assertEquals(union ? state.getDataType() : DoubleType.INSTANCE, function.getDataType());
            Assertions.assertEquals(!union, function.nullable());
            FunctionCallExpr call = (FunctionCallExpr) ExpressionTranslator.translate(
                    function, new PlanTranslatorContext());
            Assertions.assertEquals(name, call.getFn().getFunctionName().getFunction());
            Assertions.assertEquals(Function.BinaryType.AGG_STATE, call.getFn().getBinaryType());
            Assertions.assertEquals(3, call.getFn().getArgs().length);
            Assertions.assertEquals(state.getDataType().toCatalogDataType(), call.getFn().getArgs()[0]);
            Assertions.assertEquals(BigIntType.INSTANCE.toCatalogDataType(), call.getFn().getArgs()[1]);
            Assertions.assertEquals(BigIntType.INSTANCE.toCatalogDataType(), call.getFn().getArgs()[2]);
            Assertions.assertEquals(function.getDataType().toCatalogDataType(), call.getFn().getReturnType());
        }
    }

    @Test
    void testMultipleWeights() {
        PlanChecker.from(MemoTestUtils.createConnectContext()).analyze(
                "select sum_weighted_merge(s, 1, 2, 3) from "
                        + "(select sum_weighted_union(sum_state(10), 3, cast(null as bigint)) s) t");
        PlanChecker.from(MemoTestUtils.createConnectContext()).analyze(
                "select avg_weighted_merge(avg_weighted_state(2.0, 3.0)), "
                        + "avg_weighted_merge(avg_state(1), 2, 3)");
    }

    @Test
    void testSqlBinding() {
        PlanChecker.from(MemoTestUtils.createConnectContext()).analyze(
                "select sum_merge(s) from (select sum_weighted_union(sum_state(10), 3) s) t");
        PlanChecker.from(MemoTestUtils.createConnectContext()).analyze(
                "select count_weighted_merge(count_state(1), cast(null as bigint))");
        PlanChecker.from(MemoTestUtils.createConnectContext()).analyze(
                "select avg_weighted_merge(avg_weighted_state(2.0, 3.0)),"
                        + " avg_weighted_merge(avg_state(2), 3)");
        for (String sql : ImmutableList.of("select sum_weighted_merge(avg_state(1), 2)",
                "select sum_weighted_union(sum_state(1))",
                "select sum_weighted_merge(sum_state(1), 0.5)",
                "select sum_weighted_merge(sum_state(1), 1, 0.5)",
                "select sum_weighted_union(sum_state(1), 2, 3, 'bad')",
                "select sum_weighted_union(distinct sum_state(1), 2)")) {
            Assertions.assertThrows(AnalysisException.class,
                    () -> PlanChecker.from(MemoTestUtils.createConnectContext()).analyze(sql));
        }
    }
}
