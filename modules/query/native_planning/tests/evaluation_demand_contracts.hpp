#include "../../../../tests/native_fragment_binding_fixture.hpp"
#pragma once
#include "../src/query/evaluation_demand.hpp"
#include <duckdb.hpp>
#include "lemo/native_planning/fragment_compilation.hpp"
#include <duckdb/parser/parser.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/main/client_context.hpp>
#include <stdexcept>

namespace lemo::test {
inline void verify_evaluation_demand_contracts() {
    namespace n = native_query_detail;
    namespace d = duckdb;
    using K = n::DemandKind;
    const auto check = [](bool value, const char *message) { if (!value) throw std::runtime_error(message); };
    check(n::merge_demand({K::Prefix, 2}, {K::Prefix, 7}).rows == 7, "shared prefixes were truncated to first reader");
    check(n::merge_demand({K::Unknown, 0}, {K::Prefix, 2}).kind == K::Unknown, "unknown demand became a row limit");
    check(n::merge_demand({K::Prefix, 2}, {K::Complete, 0}).kind == K::Complete, "finite reader truncated complete reader");
    check(n::merge_demand({K::Complete, 0}, {K::Prefix, 2}).kind == K::Complete, "shared demand depends on read order");
    check(n::merge_demand({K::Complete, 0, true}, {K::Prefix, 2}).finite_origin &&
        n::merge_demand({K::Complete, 0, true}, {K::Complete, 0, true}).finite_origin &&
        !n::merge_demand({K::Complete, 0}, {K::Complete, 0, true}).finite_origin &&
        !n::merge_demand({K::Complete, 0, true}, {K::Complete, 0}).finite_origin,
        "shared demand did not preserve its independently complete readers");
    d::DuckDB database(nullptr); d::Connection connection(database);
    NativeFragmentSource source{1, "demand-contract", {"i"}, {d::LogicalType::BIGINT}};
    register_native_fragment_source(connection, source);
    const auto inspect = [&](const std::string &sql, bool optimize = true) {
        auto query = sql;
        const std::string range = "range(10000000)";
        for (size_t position = 0; (position = query.find(range, position)) != std::string::npos;)
            query.replace(position, range.size(), native_source_function(1) + "()");
        d::Parser parser(*connection.context); parser.ParseQuery(query);
        n::EvaluationDemands result;
        if (optimize) {
            auto plan = lemo::test::bind_fragment(connection, std::move(parser.statements[0]));
            result = n::evaluation_demands(*plan.root);
        } else connection.context->RunFunctionInTransaction([&] {
            // Keep the literal Limit-over-Project shape for this contract even
            // when DuckDB's projection pushdown would make it safe beforehand.
            d::Planner planner(*connection.context);
            planner.CreatePlan(std::move(parser.statements[0]));
            planner.plan->ResolveOperatorTypes();
            result = n::evaluation_demands(*planner.plan);
        });
        return result;
    };
    const std::string producer = "WITH s AS MATERIALIZED (SELECT i,CAST(CASE WHEN i>5000000 THEN 'bad' ELSE '1' END AS BIGINT) AS v FROM range(10000000) t(i)) ";
    auto finite = inspect(producer + "SELECT v FROM s LIMIT 1");
    check(finite.shared.size() == 1 && finite.shared.begin()->second.kind == K::Prefix &&
        finite.shared.begin()->second.rows == 1 && !finite.closures.empty(), "finite CTE needs an owner evaluation domain");
    auto complete = inspect(producer + "SELECT SUM(v) FROM s");
    check(complete.shared.size() == 1 && complete.shared.begin()->second.kind == K::Complete &&
        complete.closures.empty(), "complete read lost normal shared materialization");
    auto mixed = inspect(producer + "SELECT v FROM (SELECT v FROM s LIMIT 1) a UNION ALL SELECT SUM(v) FROM s");
    check(mixed.shared.size() == 1 && mixed.shared.begin()->second.kind == K::Complete,
        "mixed shared readers lost complete input");
    const std::string self_join = "SELECT l.v,r.v FROM s l JOIN (SELECT * FROM s WHERE i>0) r ON l.i=r.i";
    auto complete_build = inspect(producer + self_join, false);
    check(complete_build.shared.size() == 1 && complete_build.shared.begin()->second.kind == K::Complete,
        "reached hash self-join lost its complete shared input");
    auto partial_build = inspect(producer + self_join + " LIMIT 0", false);
    check(partial_build.shared.size() == 1 && partial_build.shared.begin()->second.kind != K::Complete,
        "unreached self-join forced complete shared input");
    auto sliced_build = inspect(producer +
        "SELECT l.v,r.v FROM s l JOIN (SELECT * FROM s LIMIT 1) r ON l.i=r.i", false);
    check(sliced_build.shared.size() == 1 && sliced_build.shared.begin()->second.kind != K::Complete,
        "a sliced reader incorrectly proved complete shared input");
    auto filtered = inspect(producer + "SELECT v FROM s WHERE i%2=0 LIMIT 2");
    check(filtered.shared.size() == 1 && filtered.shared.begin()->second.kind == K::Unknown &&
        !filtered.closures.empty(), "Filter incorrectly propagated a finite input row count");
    auto inner = inspect("WITH s AS MATERIALIZED (SELECT CAST(CASE WHEN i>5000000 THEN 'bad' ELSE '1' END AS BIGINT) AS v FROM range(10000000) t(i) LIMIT 1) SELECT SUM(v) FROM s", false);
    check(inner.shared.size() == 1 && inner.shared.begin()->second.kind == K::Complete &&
        !inner.closures.empty(), "complete CTE demand crossed an inner finite boundary");
    auto ordinary = inspect("SELECT CAST(CASE WHEN i>5000000 THEN 'bad' ELSE '1' END AS BIGINT) FROM range(10000000) t(i) LIMIT 1", false);
    check(!ordinary.closures.empty(), "ordinary finite Project was materialized independently");
    auto zero = inspect(producer + "SELECT v FROM s LIMIT 0 OFFSET 7", false);
    check(zero.shared.size() == 1 && zero.shared.begin()->second.kind == K::Prefix &&
        zero.shared.begin()->second.rows == 0, "zero demand consumed an offset prefix");
    auto unreached = inspect(producer + "SELECT v FROM (SELECT v FROM (SELECT v FROM s LIMIT 1) a UNION ALL SELECT SUM(v) FROM s) u LIMIT 1", false);
    check(unreached.shared.size() == 1 && unreached.shared.begin()->second.kind != K::Complete,
        "unreached blocking consumer forced complete production");
    auto nested = inspect(producer + ", b AS MATERIALIZED (SELECT v FROM s LIMIT 1) SELECT v FROM b", false);
    check(nested.shared.size()==2 && !nested.closures.empty(), "nested producer lost external finite shared demand");
    auto nested_full = inspect(producer + ", b AS MATERIALIZED (SELECT v FROM s LIMIT 1) SELECT v FROM b UNION ALL SELECT SUM(v) FROM s", false);
    size_t full=0;
    for (const auto &entry:nested_full.shared) full += entry.second.kind==K::Complete;
    check(nested_full.shared.size()==2 && full==2,"nested finite reader truncated its complete sibling");
    auto prefixes = inspect(producer + "SELECT v FROM (SELECT v FROM s LIMIT 1) a UNION ALL SELECT v FROM (SELECT v FROM s LIMIT 3 OFFSET 2) b", false);
    check(prefixes.shared.size()==1 && prefixes.shared.begin()->second.kind==K::Prefix &&
        prefixes.shared.begin()->second.rows==5,"multiple prefixes lost their maximum offset plus count");
    auto blocking = inspect(producer + "SELECT SUM(v) FROM s LIMIT 1", false);
    check(blocking.shared.size()==1 && blocking.shared.begin()->second.kind==K::Complete,
        "guaranteed blocking reader lost its complete input requirement");
    const std::string scalar_product =
        "SELECT * FROM (SELECT AVG(v), COUNT(v), COUNT(DISTINCT v) FROM s) a "
        "CROSS JOIN (SELECT COUNT(*) FROM s) b CROSS JOIN (SELECT MAX(v) FROM s) c";
    auto scalar_limit = inspect("SELECT * FROM (" + producer +
        "SELECT AVG(v), COUNT(v), COUNT(DISTINCT v) FROM s) a CROSS JOIN (" + producer +
        "SELECT COUNT(*) FROM s) b LIMIT 100", false);
    check(scalar_limit.shared.size() == 2 && std::all_of(scalar_limit.shared.begin(), scalar_limit.shared.end(),
        [](const auto &branch) { return branch.second.kind == K::Complete; }) &&
        scalar_limit.closures.empty(), "reached single-row aggregate product lost complete branch demand");
    auto scalar_zero = inspect(producer + scalar_product + " LIMIT 0", false);
    check(scalar_zero.shared.size() == 1 && scalar_zero.shared.begin()->second.kind != K::Complete,
        "zero limit forced evaluation of an aggregate product");
    auto possibly_empty_product = inspect(producer +
        "SELECT * FROM (SELECT SUM(v) FROM s) a CROSS JOIN "
        "(SELECT COUNT(*) FROM s HAVING COUNT(*)=0) b LIMIT 1", false);
    check(possibly_empty_product.shared.size() == 1 &&
        possibly_empty_product.shared.begin()->second.kind != K::Complete,
        "possibly empty aggregate branch forced complete sibling demand");
    const std::string guarded_probe_input =
        "SELECT SUM(p.v) AS total FROM (SELECT i, "
        "CAST(CASE WHEN i>5000000 THEN 'bad' ELSE '1' END AS BIGINT) AS v "
        "FROM range(10000000) t(i)) p JOIN range(10000000) b(i) ON p.i=b.i WHERE b.i<0";
    const std::string product_tail = "CROSS JOIN (SELECT COUNT(*) FROM range(10000000)) c LIMIT 1";
    auto guarded_probe = inspect("SELECT * FROM (" + guarded_probe_input + ") a " + product_tail, false);
    check(!guarded_probe.closures.empty(), "aggregate product lost finite control of a skippable JOIN probe");
    auto sliced_probe = inspect("WITH x AS MATERIALIZED (" + guarded_probe_input +
        " LIMIT 1) SELECT * FROM (SELECT SUM(total) FROM x) a " + product_tail, false);
    check(!sliced_probe.closures.empty(), "aggregate product lost finite control below a shared inner limit");
    auto sorted = inspect(producer + "SELECT v FROM s ORDER BY v LIMIT 1", false);
    check(sorted.shared.size()==1 && sorted.shared.begin()->second.kind==K::Complete,
        "finite sorted output was mistaken for a finite candidate input");
}
} // namespace lemo::test
