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

#pragma once

#include <memory>
#include <string_view>
#include <utility>

#include "core/column/column_nullable.h"
#include "core/data_type/data_type_nullable.h"
#include "exprs/aggregate/aggregate_function_state_union.h"

namespace doris {
inline constexpr std::string_view AGG_WEIGHTED_UNION_SUFFIX = "_weighted_union";
inline constexpr std::string_view AGG_WEIGHTED_MERGE_SUFFIX = "_weighted_merge";

class AggregateStateWeighted final : public AggregateStateUnion {
    using BatchHelper = IAggregateFunctionHelper<AggregateStateUnion>;

public:
    AggregateStateWeighted(AggregateFunctionPtr function, const DataTypes& argument_types_,
                           const DataTypePtr& result_type, const DataTypePtr& serialized_type,
                           bool returns_state)
            : AggregateStateUnion(std::move(function), argument_types_, result_type),
              _input_column_types(_column_types(argument_types_, serialized_type)),
              _unwrap_state(argument_types_[0]->is_nullable() && !serialized_type->is_nullable()),
              _returns_state(returns_state) {}

    String get_name() const override {
        return fmt::format("{}{}", _function->get_name(),
                           _returns_state ? AGG_WEIGHTED_UNION_SUFFIX : AGG_WEIGHTED_MERGE_SUFFIX);
    }

    void check_input_columns_type(const IColumn** columns) const override {
        // A nullable SQL state and a nullable native state use one physical null map when combined.
        check_columns_type(_input_column_types, columns);
    }

    void add(AggregateDataPtr __restrict place, const IColumn** columns, ssize_t row,
             Arena& arena) const override {
        // Check every factor before touching the state. A later zero cancels even a
        // very large first factor, and a negative weight is invalid in any position.
        bool skip = columns[0]->is_null_at(row);
        size_t last = 0;
        Int64 last_weight = 1;
        for (size_t i = 1; i < _input_column_types.size(); ++i) {
            const auto weight = _weight_at(*columns[i], row);
            if (weight < 0) {
                throw Exception(ErrorCode::INVALID_ARGUMENT,
                                "{} requires a nonnegative weight, got {}", get_name(), weight);
            }
            skip |= weight == 0;
            if (weight > 1) {
                last = i;
                last_weight = weight;
            }
        }
        if (skip) {
            return;
        }
        const auto& states =
                _unwrap_state ? assert_cast<const ColumnNullable&>(*columns[0]).get_nested_column()
                              : *columns[0];
        if (last == 0) {
            _function->deserialize_and_merge_from_column_range(place, states, row, row, arena);
            return;
        }

        _merge_weighted(place, states, columns, row, last, last_weight, arena);
    }

    void add_batch(size_t batch_size, AggregateDataPtr* places, size_t place_offset,
                   const IColumn** columns, Arena& arena, bool agg_many) const override {
        BatchHelper::add_batch(batch_size, places, place_offset, columns, arena, agg_many);
    }

    void add_batch_selected(size_t batch_size, AggregateDataPtr* places, size_t place_offset,
                            const IColumn** columns, Arena& arena) const override {
        BatchHelper::add_batch_selected(batch_size, places, place_offset, columns, arena);
    }

    void add_batch_single_place(size_t batch_size, AggregateDataPtr place, const IColumn** columns,
                                Arena& arena) const override {
        BatchHelper::add_batch_single_place(batch_size, place, columns, arena);
    }

    void insert_result_into(ConstAggregateDataPtr __restrict place, IColumn& to) const override {
        if (_returns_state) {
            AggregateStateUnion::insert_result_into(place, to);
        } else {
            _function->insert_result_into(place, to);
        }
    }

    void streaming_agg_to_state_column(const IColumn** columns, MutableColumnPtr& dst,
                                       size_t num_rows, Arena& arena) const override {
        Arena scratch;
        auto place = scratch.aligned_alloc(size_of_data(), align_of_data());
        for (size_t row = 0; row < num_rows; ++row) {
            _function->create(place);
            DEFER(_function->destroy(place));
            add(place, columns, row, arena);
            _function->serialize_without_key_to_column(place, *dst);
        }
    }

private:
    static DataTypes _column_types(DataTypes types, const DataTypePtr& serialized_type) {
        types[0] = types[0]->is_nullable() ? make_nullable(serialized_type) : serialized_type;
        return types;
    }

    static Int64 _weight_at(const IColumn& column, ssize_t row) {
        if (const auto* nullable = check_and_get_column<ColumnNullable>(column)) {
            return nullable->is_null_at(row) ? 0 : nullable->get_nested_column().get_int(row);
        }
        return column.get_int(row);
    }

    void _merge_weighted(AggregateDataPtr place, const IColumn& states, const IColumn** columns,
                         ssize_t row, size_t last, Int64 last_weight, Arena& arena) const {
        // For factors 3 and 5, build a state with three copies, then merge five copies
        // of it into the destination. The product of valid BIGINT factors need not fit
        // in BIGINT, even when the state represents SUM(0).
        Arena scratch;
        auto destroy_state = [this](AggregateDataPtr state) { _function->destroy(state); };
        using State = std::unique_ptr<char, decltype(destroy_state)>;
        auto prepare = [&](State& state) {
            auto* storage =
                    state ? state.get() : scratch.aligned_alloc(size_of_data(), align_of_data());
            state.reset();
            _function->create(storage);
            state.reset(storage);
            return storage;
        };
        State first(nullptr, destroy_state);
        State second(nullptr, destroy_state);
        State third(nullptr, destroy_state);
        auto* power = &first;
        auto* next = &second;
        auto* scaled = &third;
        _function->deserialize_from_column_row(prepare(*power), states, row, arena);

        for (size_t i = 1; i <= last; ++i) {
            auto weight = i == last ? last_weight : _weight_at(*columns[i], row);
            if (weight == 1) {
                continue;
            }
            auto* target = i == last ? place : prepare(*scaled);
            // Binary doubling uses distinct source and destination states. Nested
            // aggregates can retain allocations, so all merges use the caller's arena.
            for (;;) {
                if (weight & 1) {
                    _function->merge(target, power->get(), arena);
                }
                weight >>= 1;
                if (weight == 0) {
                    break;
                }
                prepare(*next);
                _function->merge(next->get(), power->get(), arena);
                _function->merge(next->get(), power->get(), arena);
                std::swap(power, next);
            }
            std::swap(power, scaled);
        }
    }

    const DataTypes _input_column_types;
    const bool _unwrap_state;
    const bool _returns_state;
};

} // namespace doris
