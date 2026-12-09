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

import org.apache.doris.catalog.FunctionSignature;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.functions.AggCombinerFunctionBuilder;
import org.apache.doris.nereids.trees.expressions.functions.ComputeNullable;
import org.apache.doris.nereids.trees.expressions.functions.ExplicitlyCastableSignature;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;
import org.apache.doris.nereids.types.AggStateType;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.DataType;

import com.google.common.collect.ImmutableList;

import java.util.List;

/** Merges the input state with one or more integer multiplicities and optionally returns a state. */
public class WeightedStateCombinator extends AggregateFunction
        implements ExplicitlyCastableSignature, ComputeNullable, Combinator {
    private final AggregateFunction nested;
    private final AggStateType stateType;
    private final boolean returnsState;

    /** Bind a state and its weights to the aggregate that produced the state. */
    public WeightedStateCombinator(List<Expression> arguments, AggregateFunction nested, boolean returnsState) {
        super(nested.getName() + (returnsState ? AggCombinerFunctionBuilder.WEIGHTED_UNION_SUFFIX
                : AggCombinerFunctionBuilder.WEIGHTED_MERGE_SUFFIX), arguments);
        this.nested = nested;
        this.stateType = (AggStateType) arguments.get(0).getDataType();
        this.returnsState = returnsState;
        AggStateType expected = new AggStateType(nested.getName(), stateType.getSubTypes(),
                stateType.getSubTypeNullables(), nested.nullable());
        if (!stateType.getFunctionName().equals(expected.getFunctionName())) {
            throw new AnalysisException(getName() + " requires a state of " + expected.getFunctionName()
                    + ", but got " + stateType.toSql());
        }
    }

    public boolean returnsState() {
        return returnsState;
    }

    @Override
    public AggregateFunction getNestedFunction() {
        return nested;
    }

    @Override
    public List<FunctionSignature> getSignatures() {
        return ImmutableList.of(FunctionSignature.ret(getDataType()).varArgs(stateType, BigIntType.INSTANCE));
    }

    @Override
    public DataType getDataType() {
        return returnsState ? stateType : stateType.getResultType(nested);
    }

    @Override
    public boolean nullable() {
        return !returnsState && nested.nullable();
    }

    @Override
    public WeightedStateCombinator withChildren(List<Expression> children) {
        return new WeightedStateCombinator(children, nested, returnsState);
    }

    @Override
    public WeightedStateCombinator withDistinctAndChildren(boolean distinct, List<Expression> children) {
        if (distinct) {
            throw new AnalysisException(getName() + " does not support DISTINCT");
        }
        return withChildren(children);
    }

    @Override
    public void checkLegalityBeforeTypeCoercion() {
        for (int i = 1; i < arity(); i++) {
            DataType weightType = getArgument(i).getDataType();
            if (!weightType.isIntegralType() && !weightType.isNullType()) {
                throw new AnalysisException(getName() + " requires an integer weight, but got " + weightType.toSql());
            }
        }
        if (getArgument(0) instanceof StateCombinator || getArgument(0) instanceof CombineCombinator) {
            nested.checkLegalityBeforeTypeCoercion();
        }
    }

    @Override
    public <R, C> R accept(ExpressionVisitor<R, C> visitor, C context) {
        return visitor.visitWeightedStateCombinator(this, context);
    }
}
