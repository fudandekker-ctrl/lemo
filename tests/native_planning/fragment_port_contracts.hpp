#pragma once
#include "cspark/native_planning/fragment.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/relation.hpp>
#include <duckdb/parser/parser.hpp>
#include <stdexcept>

namespace cspark::test {
inline void verify_fragment_port_contracts() {
    namespace d = duckdb;
    const auto check = [](bool valid, const char *message) {
        if (!valid) throw std::runtime_error(message);
    };
    d::DuckDB database(nullptr);
    // Distinct connections may reuse wire port 1 for different contracts.
    for (const auto &type : {d::LogicalType::BIGINT, d::LogicalType::VARCHAR}) {
        d::Connection original(database), encoding(database);
        NativeFragmentSource a{201, "old-a", {"k"}, {type}};
        NativeFragmentSource b{202, "old-b", {"k"}, {type}};
        register_native_fragment_source(original, a);
        register_native_fragment_source(original, b);
        d::Parser parser(*original.context);
        parser.ParseQuery("SELECT a.k AS x,b.k AS y FROM " + native_source_function(201) +
            "() a CROSS JOIN " + native_source_function(202) + "() b");
        auto plan = plan_native_query(original, std::move(parser.statements[0]));
        auto local_a = a; local_a.port = 1; local_a.identity = "local-a";
        auto local_b = b; local_b.port = 2; local_b.identity = "local-b";
        register_native_fragment_source(encoding, local_a);
        register_native_fragment_source(encoding, local_b);
        const auto copy = [&] {
            NativeLogicalPlan result; result.names = plan.names; result.types = plan.types;
            original.context->RunFunctionInTransaction([&] { result.root = plan.root->Copy(*original.context); result.root->ResolveOperatorTypes(); });
            return result;
        };
        const auto inputs = [&] {
            std::vector<NativeFragmentInput> result;
            result.push_back({a, encoding.TableFunction(native_source_function(1))->GetQueryNode()});
            result.push_back({b, encoding.TableFunction(native_source_function(2))->GetQueryNode()});
            return result;
        };
        auto owned = copy(); auto bindings = inputs();
        rebind_native_fragment_inputs(encoding, owned, bindings);
        const auto sources = native_fragment_sources(*owned.root);
        check(sources.size() == 2 && sources[0].port == 1 && sources[1].port == 2,
            "owned proxy remap leaked session source IDs");
        check(owned.names == plan.names && owned.types == plan.types, "owned proxy remap changed result signature");
        const auto rejects = [&](std::vector<NativeFragmentInput> invalid) {
            auto fresh = copy(); bool rejected = false;
            try { rebind_native_fragment_inputs(encoding, fresh, invalid); }
            catch (const std::invalid_argument &) { rejected = true; }
            check(rejected, "owned proxy remap accepted invalid input contract");
        };
        auto missing = inputs(); missing.pop_back(); rejects(std::move(missing));
        auto extra = inputs(); auto unused = a; unused.port = 203;
        extra.push_back({unused, encoding.TableFunction(native_source_function(1))->GetQueryNode()});
        rejects(std::move(extra));
        auto duplicate = inputs(); duplicate.push_back({a, encoding.TableFunction(native_source_function(1))->GetQueryNode()});
        rejects(std::move(duplicate));
        auto identity = inputs(); identity[0].source.identity = "forged"; rejects(std::move(identity));
        auto schema = inputs(); schema[0].source.names[0] = "forged"; rejects(std::move(schema));
    }
}
} // namespace cspark::test
