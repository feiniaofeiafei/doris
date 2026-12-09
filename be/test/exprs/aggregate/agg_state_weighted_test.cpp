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

#include <gtest/gtest.h>

#include <array>

#include "agent/be_exec_version_manager.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "exprs/aggregate/aggregate_function_state_merge.h"
#include "exprs/aggregate/aggregate_function_state_weighted.h"
#include "testutil/column_helper.h"

namespace doris {

TEST(AggregateStateWeightedTest, FixedLengthStateInEveryExecutionPath) {
    auto bigint = std::make_shared<DataTypeInt64>();
    auto type = std::make_shared<DataTypeAggState>(
            DataTypes {bigint}, false, "sum", BeExecVersionManager::get_newest_version(), bigint);
    auto nested = type->get_nested_function();
    auto values = ColumnHelper::create_column<DataTypeInt64>({2, 5, 11, 17});
    auto weights = ColumnHelper::create_nullable_column<DataTypeInt64>({3, 1, 0, 9}, {0, 0, 0, 1});
    Arena arena;
    auto states = type->create_column();
    const IColumn* input[] = {values.get()};
    nested->streaming_agg_serialize_to_column(input, states, values->size(), arena);
    const IColumn* columns[] = {states.get(), weights.get()};
    DataTypes arguments {type, make_nullable(bigint)};
    AggregateStateWeighted merge(nested, arguments, nested->get_return_type(),
                                 type->get_serialized_type(), false);
    AggregateStateWeighted state_union(nested, arguments, type, type->get_serialized_type(), true);
    AggregateStateMerge ordinary_merge(nested, {type}, nested->get_return_type());
    auto place = arena.aligned_alloc(merge.size_of_data(), merge.align_of_data());
    merge.create(place);
    DEFER(merge.destroy(place));
    auto result = merge.get_return_type()->create_column();

    merge.check_input_columns_type(columns);
    merge.add_batch_single_place(values->size(), place, columns, arena);
    merge.insert_result_into(place, *result);
    EXPECT_EQ(result->get_int(0), 11);

    merge.reset(place);
    std::array<AggregateDataPtr, 2> places {place, place};
    merge.add_batch(places.size(), places.data(), 0, columns, arena, false);
    merge.insert_result_into(place, *result);
    EXPECT_EQ(result->get_int(1), 11);
    merge.reset(place);
    places[0] = nullptr;
    merge.add_batch_selected(places.size(), places.data(), 0, columns, arena);
    merge.insert_result_into(place, *result);
    EXPECT_EQ(result->get_int(2), 5);

    auto partial = type->create_column();
    state_union.streaming_agg_to_state_column(columns, partial, values->size(), arena);
    ASSERT_EQ(partial->size(), values->size());
    const IColumn* partial_column[] = {partial.get()};
    merge.reset(place);
    ordinary_merge.add_batch_single_place(partial->size(), place, partial_column, arena);
    ordinary_merge.insert_result_into(place, *result);
    EXPECT_EQ(result->get_int(3), 11);

    auto local_buffer = merge.create_serialize_column();
    merge.streaming_agg_serialize_to_column(columns, local_buffer, values->size(), arena);
    merge.reset(place);
    merge.deserialize_and_merge_from_column(place, *local_buffer, arena);
    merge.insert_result_into(place, *result);
    EXPECT_EQ(result->get_int(4), 11);

    auto negative = ColumnHelper::create_column<DataTypeInt64>({-1});
    const IColumn* negative_input[] = {states.get(), negative.get()};
    EXPECT_THROW(merge.add(place, negative_input, 0, arena), Exception);
}

TEST(AggregateStateWeightedTest, MultipleFactorsForMergeAndUnion) {
    auto bigint = std::make_shared<DataTypeInt64>();
    auto type = std::make_shared<DataTypeAggState>(
            DataTypes {bigint}, false, "sum", BeExecVersionManager::get_newest_version(), bigint);
    auto nested = type->get_nested_function();
    auto values = ColumnHelper::create_column<DataTypeInt64>({2, 3, 7, 13, 17, 0});
    constexpr Int64 large = Int64 {1} << 40;
    auto a = ColumnHelper::create_column<DataTypeInt64>({3, 1, 1, large, 2, large});
    auto b = ColumnHelper::create_column<DataTypeInt64>({5, 1, 2, large, 1, large});
    auto c = ColumnHelper::create_nullable_column<DataTypeInt64>({7, 1, 1, 0, 4, 1},
                                                                 {0, 0, 0, 0, 1, 0});
    Arena arena;
    auto states = type->create_column();
    const IColumn* input[] = {values.get()};
    nested->streaming_agg_serialize_to_column(input, states, values->size(), arena);
    const IColumn* columns[] = {states.get(), a.get(), b.get(), c.get()};
    DataTypes arguments {type, bigint, bigint, make_nullable(bigint)};
    AggregateStateWeighted merge(nested, arguments, nested->get_return_type(),
                                 type->get_serialized_type(), false);
    AggregateStateWeighted state_union(nested, arguments, type, type->get_serialized_type(), true);
    AggregateStateMerge ordinary_merge(nested, {type}, nested->get_return_type());
    auto* place = arena.aligned_alloc(merge.size_of_data(), merge.align_of_data());
    merge.create(place);
    DEFER(merge.destroy(place));
    merge.check_input_columns_type(columns);
    merge.add_batch_single_place(values->size(), place, columns, arena);
    auto results = merge.get_return_type()->create_column();
    merge.insert_result_into(place, *results);
    // 2 * 3 * 5 * 7 + 3 + 7 * 2. The last three rows have zero, NULL or a zero state.
    EXPECT_EQ(results->get_int(0), 227);

    auto partial = type->create_column();
    state_union.streaming_agg_to_state_column(columns, partial, values->size(), arena);
    const IColumn* partial_column[] = {partial.get()};
    merge.reset(place);
    ordinary_merge.add_batch_single_place(partial->size(), place, partial_column, arena);
    ordinary_merge.insert_result_into(place, *results);
    EXPECT_EQ(results->get_int(1), 227);

    auto negative = ColumnHelper::create_nullable_column<DataTypeInt64>({-1}, {0});
    const IColumn* invalid[] = {states.get(), a.get(), b.get(), negative.get()};
    EXPECT_THROW(merge.add(place, invalid, 0, arena), Exception);
}

TEST(AggregateStateWeightedTest, VariableLengthStateMatchesRepeatedInput) {
    auto string = std::make_shared<DataTypeString>();
    auto bigint = std::make_shared<DataTypeInt64>();
    auto type = std::make_shared<DataTypeAggState>(
            DataTypes {string}, false, "array_agg", BeExecVersionManager::get_newest_version(),
            std::make_shared<DataTypeArray>(make_nullable(string)));
    auto nested = type->get_nested_function();
    auto values = ColumnHelper::create_column<DataTypeString>({std::string(4096, 'a'), "b"});
    auto weights = ColumnHelper::create_column<DataTypeInt64>({5, 2});
    auto factors = ColumnHelper::create_column<DataTypeInt64>({3, 4});
    Arena arena;
    auto states = type->create_column();
    const IColumn* input[] = {values.get()};
    nested->streaming_agg_serialize_to_column(input, states, values->size(), arena);
    const IColumn* columns[] = {states.get(), weights.get(), factors.get()};

    AggregateStateWeighted merge(nested, {type, bigint, bigint}, nested->get_return_type(),
                                 type->get_serialized_type(), false);
    auto place = arena.aligned_alloc(merge.size_of_data(), merge.align_of_data());
    auto expected = arena.aligned_alloc(merge.size_of_data(), merge.align_of_data());
    merge.create(place);
    DEFER(merge.destroy(place));
    nested->create(expected);
    DEFER(nested->destroy(expected));
    merge.add_batch_single_place(values->size(), place, columns, arena);
    for (size_t row = 0; row < values->size(); ++row) {
        for (Int64 copy = 0; copy < weights->get_int(row) * factors->get_int(row); ++copy) {
            nested->add(expected, input, row, arena);
        }
    }
    auto results = merge.get_return_type()->create_column();
    merge.insert_result_into(place, *results);
    nested->insert_result_into(expected, *results);
    EXPECT_EQ(results->compare_at(0, 1, *results, 1), 0);
}

TEST(AggregateStateWeightedTest, OuterNullAndLargeMultiplicity) {
    auto bigint = std::make_shared<DataTypeInt64>();
    auto type = std::make_shared<DataTypeAggState>(
            DataTypes {bigint}, false, "count", BeExecVersionManager::get_newest_version(), bigint);
    auto nested = type->get_nested_function();
    auto values = ColumnHelper::create_column<DataTypeInt64>({1, 2});
    constexpr Int64 weight = Int64 {1} << 40;
    auto weights = ColumnHelper::create_column<DataTypeInt64>({weight, 7});
    Arena arena;
    auto states = type->create_column();
    const IColumn* input[] = {values.get()};
    nested->streaming_agg_serialize_to_column(input, states, values->size(), arena);
    auto null_map = ColumnUInt8::create();
    null_map->insert_value(0);
    null_map->insert_value(1);
    auto nullable_states = ColumnNullable::create(std::move(states), std::move(null_map));
    const IColumn* columns[] = {nullable_states.get(), weights.get()};

    AggregateStateWeighted merge(nested, {make_nullable(type), bigint}, nested->get_return_type(),
                                 type->get_serialized_type(), false);
    auto place = arena.aligned_alloc(merge.size_of_data(), merge.align_of_data());
    merge.create(place);
    DEFER(merge.destroy(place));
    merge.check_input_columns_type(columns);
    merge.add_batch_single_place(values->size(), place, columns, arena);
    auto result = merge.get_return_type()->create_column();
    merge.insert_result_into(place, *result);
    EXPECT_EQ(result->get_int(0), weight);
}

} // namespace doris
