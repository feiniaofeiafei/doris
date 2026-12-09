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

suite("agg_state_placement") {
    sql "drop table if exists eager_state_a"
    sql "drop table if exists eager_state_b"
    sql "drop table if exists eager_state_c"
    sql """create table eager_state_a (p int, q int, x int)
           duplicate key(p) distributed by hash(p) buckets 1 properties("replication_num"="1")"""
    sql """create table eager_state_b (p int, v int)
           duplicate key(p) distributed by hash(p) buckets 1 properties("replication_num"="1")"""
    sql """create table eager_state_c (q int, y int)
           duplicate key(q) distributed by hash(q) buckets 1 properties("replication_num"="1")"""
    sql "insert into eager_state_a values (1,9,10),(1,9,20),(2,9,5),(3,8,null),(null,9,42)"
    sql "insert into eager_state_b values (1,1),(1,2),(1,null),(2,5),(3,3),(null,7)"
    sql "insert into eager_state_c values (9,4),(9,6),(8,null),(7,99)"

    // Weights are separate BIGINT arguments. A NULL or zero anywhere skips the row.
    check_sqls_result_equal(
            "select sum(cast(x as bigint) * p * q) from eager_state_a",
            "select sum_weighted_merge(sum_state(x), p, q) from eager_state_a")
    check_sqls_result_equal(
            "select sum(cast(x as bigint) * p * q * 3) from eager_state_a",
            """select sum_merge(s) from (
               select sum_weighted_union(sum_state(x), p, q, 3) s from eager_state_a group by p) t""")
    check_sqls_result_equal(
            "select count(*) from eager_state_a where p = 2",
            """select count_weighted_merge(count_state(1), 1, if(p = 1, 0, 1), if(p = 2, 1, null))
               from eager_state_a""")
    // 2^40 * 2^40 cannot be represented by BIGINT. Every non-null SUM input is still zero.
    check_sqls_result_equal(
            "select sum(x - x) from eager_state_a",
            "select sum_weighted_merge(sum_state(x - x), 1099511627776, 1099511627776) from eager_state_a")
    test {
        sql "select sum_weighted_merge(sum_state(x), 1, -1) from eager_state_a"
        exception "requires a nonnegative weight"
    }

    // Compare against the uncompressed join with the same join order, grouping, types and NULLs.
    def compare = { String joinOrder, String query, boolean expectWeighted = false ->
        def reference = "select /*+ leading(${joinOrder}) set_var(eager_aggregation_mode=-1) */ " + query
        for (int mode : [2, 3]) {
            def eager = "select /*+ leading(${joinOrder}) set_var(eager_aggregation_mode=${mode}) */ " + query
            if (expectWeighted) {
                explain {
                    sql eager
                    contains "sum_weighted_merge"
                }
            }
            check_sqls_result_equal(reference, eager)
        }
    }
    def ab = " from eager_state_a a join eager_state_b b on a.p=b.p"
    def abc = ab + " join eager_state_c c on a.q=c.q"
    compare("a b", "a.q, sum(a.x), sum(a.p)" + ab + " group by a.q order by a.q")
    compare("a b", "a.q, count(*), sum(a.x), sum(b.v), count(b.v), max(b.v), min(a.x)"
            + ab + " group by a.q order by a.q")
    compare("a b c", "a.q, sum(a.x), sum(c.y), count(*), count(c.y), max(b.v)"
            + abc + " group by a.q order by a.q")
    compare("a b c", "sum(a.x), sum(c.y), count(*)" + abc + " where a.p < 0")

    // For q=9 the two values of p contribute 2*3 and 1*1 rows. No user COUNT(*) supplies the state.
    def sums = "a.q, sum(a.x), sum(c.y)" + abc + " group by a.q order by a.q"
    explain {
        sql "select /*+ leading(a b c) set_var(eager_aggregation_mode=2) */ " + sums
        contains "count_weighted_union"
    }
    explain {
        sql "select /*+ leading(a b c) set_var(eager_aggregation_mode=3) */ " + sums
        notContains "count_weighted_union"
    }
    compare("a b c", sums, true)
    // COUNT(b.v) skips NULLs. SUM(c.y) still needs all A JOIN B rows, including the NULL v.
    compare("a b c", "a.q, count(b.v), sum(b.v), sum(c.y)" + abc + " group by a.q order by a.q", true)

    // A deeper join consumes the folded count in mode 2 and separate factors in mode 3.
    compare("a b c d", "a.q, sum(a.x), sum(c.y), sum(d.v), count(*), min(a.x)"
            + abc + " join eager_state_b d on a.p=d.p group by a.q order by a.q", true)

    sql "drop table if exists eager_state_amount"
    sql """create table eager_state_amount (k int not null, v int not null, amount decimal(18,2) not null)
           duplicate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")"""
    sql """insert into eager_state_amount values
           (1,11,1000000000000000.13),(1,-7,-999999999999999.99),(2,5,4.75),(4,99,8.34)"""
    def amounts = " from eager_state_amount d join eager_state_b b on d.k=b.p"
    // The selected source row exists, but key 4 has no matching row in b.
    def unmatched = " where d.v>50"
    def intAggs = "sum(d.v), max(d.v), min(d.v)"
    compare("d b", intAggs + amounts, true)
    compare("d b", intAggs + amounts + unmatched, true)

    for (def decimal256 : [false, true]) {
        sql "set enable_decimal256=${decimal256}"
        def decimalAggs = "sum(d.amount), max(d.amount), min(d.amount)"
        compare("d b", "d.k, " + decimalAggs + amounts + " group by d.k order by d.k", true)
        compare("d b", decimalAggs + amounts, true)
        compare("d b", decimalAggs + amounts + unmatched, true)
    }
}
