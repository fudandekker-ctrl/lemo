#include "../native_query_fixture.hpp"
#include "../registered_cluster_fixture.hpp"
#include "cspark/cli/sql_execution.hpp"
#include "cspark/native_planning/physical.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/worker/server.hpp"
#include <duckdb/common/types/data_chunk.hpp>
#include <algorithm>
#include <filesystem>
#include <iostream>
#include <map>
#include <optional>
#include <type_traits>
#include <unistd.h>

namespace {
using namespace cspark;
namespace fs = std::filesystem;
using Rows = std::vector<std::vector<std::optional<std::string>>>;
void check(bool value, const std::string &message) {
    if (!value) throw std::runtime_error(message);
}
Rows rows(DuckDBExecutor &db, const std::string &sql) {
    Rows result;
    db.query(sql, [&](duckdb_data_chunk chunk) {
        auto &data = *reinterpret_cast<duckdb::DataChunk *>(chunk);
        for (duckdb::idx_t row = 0; row < data.size(); ++row) {
            std::vector<std::optional<std::string>> values;
            for (duckdb::idx_t col = 0; col < data.ColumnCount(); ++col) {
                const auto value = data.GetValue(col, row);
                values.push_back(value.IsNull() ? std::nullopt : std::optional<std::string>(value.ToString()));
            }
            result.push_back(std::move(values));
        }
        return true;
    });
    return result;
}
NativeQuery aggregate_query(const TableDefinition &source, bool grouped, bool integer_sum = false) {
    auto query = test::scan_query_fixture("l", source);
    auto &block = query.native_blocks.front();
    block.aggregation = true;
    const auto k = test::query_column(query, 1, "k");
    const auto v = test::query_column(query, 1, "v");
    const DataType output = integer_sum ? DataType{TypeKind::Decimal, 38, 0} : DataType{TypeKind::Double};
    const auto argument = integer_sum ? v : cast_expression(v, {TypeKind::Double});
    block.aggregates = {{"sum", output, {argument}}};
    const auto sum = test::aggregate_reference(output, 1);
    if (grouped) {
        block.groups = {k};
        test::query_outputs(query, {{"k", k}, {"total", sum}});
    } else test::query_outputs(query, {{"total", sum}});
    return query;
}
struct Scenario {
    std::string name;
    NativeQuery query;
    std::string expected;
    bool ordered = false;
    NativePlanningOptions options;
};
void reject_public_result_tampering(const TableCatalog &tables) {
    namespace p = cspark::physical;
    auto query = test::scan_query_fixture("l",tables.at("l"));
    query.native_blocks.front().aggregation = true;
    query.native_blocks.front().aggregates = {{"count_star",{TypeKind::BigInt},{}}};
    test::query_outputs(query,{{"n",test::aggregate_reference({TypeKind::BigInt},1)}});
    auto build = build_native_physical_query(query,tables,{});
    auto prepared = p::prepare_physical_plan(std::move(build.plan));
    auto partitioned = p::lower_physical_partitions(prepared);
    bool checked_public = false, checked_narrowing = false;
    const auto reject = [&](const p::FragmentRequest &request) {
        try { encode_native_region(*build.session,request); }
        catch (const p::InvalidPhysicalPlan &error) {
            if (std::string(error.what()) != "invalid_physical_plan: fragment output slot/type/nullability differs") throw;
            return;
        }
        throw std::runtime_error("invalid public result encoding accepted");
    };
    p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
        if (request.public_result) {
            check(request.output_schema[0].nullable && !request.node.outputs[0].columns[0].nullable,
                "COUNT public metadata lost its distinct internal proof");
            auto forged = request; forged.public_result = false; reject(forged);
            forged = request; forged.output_schema[0].type={TypeKind::Double}; reject(forged);
            forged = request; forged.output_schema[0].id=99; reject(forged);
            checked_public = true;
        } else if (!request.output_schema.empty() && request.output_schema[0].nullable) {
            auto forged = request; forged.public_result = true; forged.output_schema[0].nullable=false;
            reject(forged); checked_narrowing = true;
        }
        return encode_native_region(*build.session,request);
    });
    check(checked_public && checked_narrowing,"public result encoding guards were not exercised");
}
void reject_state_codec_tampering(const NativeQuery &query, const TableCatalog &tables) {
    namespace p = cspark::physical;
    for (const auto kind : {p::PhysicalNodeKind::PartialAggregate,
                           p::PhysicalNodeKind::MergeAggregate, p::PhysicalNodeKind::FinalAggregate}) {
        PhysicalBuildOptions options; options.state_aggregates = true;
        auto build = build_native_physical_query(query,tables,options);
        const auto found = std::find_if(build.plan.plan().nodes().begin(),build.plan.plan().nodes().end(),
            [&](const auto &entry) { return entry.second->kind() == kind; });
        check(found != build.plan.plan().nodes().end(), "state fixture has no selected aggregate phase");
        p::PhysicalNodePtr replacement;
        const auto mutate = [&](const auto &node) -> p::PhysicalNodePtr {
            auto spec = node.parameters();
            check(!spec.states.empty(), "state phase has no declared signature");
            spec.states.front().codec += ":forged";
            using Node = std::decay_t<decltype(node)>;
            return std::make_unique<Node>(node.description(),std::move(spec));
        };
        if (kind == p::PhysicalNodeKind::PartialAggregate)
            replacement = mutate(dynamic_cast<const p::PartialAggregateNode &>(*found->second));
        else if (kind == p::PhysicalNodeKind::MergeAggregate)
            replacement = mutate(dynamic_cast<const p::MergeAggregateNode &>(*found->second));
        else replacement = mutate(dynamic_cast<const p::FinalAggregateNode &>(*found->second));
        std::vector<p::PhysicalNodePtr> replacements; replacements.push_back(std::move(replacement));
        build.plan.replace_nodes(std::move(replacements));
        auto prepared = p::prepare_physical_plan(std::move(build.plan));
        auto partitioned = p::lower_physical_partitions(prepared);
        bool rejected = false;
        try {
            p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
                return encode_native_region(*build.session,request);
            });
        } catch (const p::InvalidPhysicalPlan &error) {
            if (std::string(error.what()) != "invalid_physical_plan: aggregate state signature differs from native region") throw;
            rejected = true;
        }
        check(rejected, "forged aggregate state codec accepted by native region encoding");
    }
    PhysicalBuildOptions options; options.state_aggregates = true;
    auto build = build_native_physical_query(query,tables,options);
    const auto found = std::find_if(build.plan.plan().nodes().begin(),build.plan.plan().nodes().end(),
        [](const auto &entry) { return entry.second->kind() == p::PhysicalNodeKind::MergeAggregate; });
    check(found != build.plan.plan().nodes().end(), "state fixture has no Merge phase");
    const auto &merge = dynamic_cast<const p::MergeAggregateNode &>(*found->second);
    std::vector<p::PhysicalNodePtr> replacements;
    replacements.push_back(std::make_unique<p::PartialAggregateNode>(merge.description(),merge.parameters()));
    build.plan.replace_nodes(std::move(replacements));
    auto prepared = p::prepare_physical_plan(std::move(build.plan));
    auto partitioned = p::lower_physical_partitions(prepared);
    bool rejected = false;
    try {
        p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
            return encode_native_region(*build.session,request);
        });
    } catch (const p::InvalidPhysicalPlan &error) {
        if (std::string(error.what()) != "invalid_physical_plan: aggregate phase differs from native region") throw;
        rejected = true;
    }
    check(rejected, "Merge template accepted a forged Partial phase");
}
void reject_grouping_sets_tampering(NativeQuery query, const TableCatalog &tables) {
    namespace p = cspark::physical;
    query.native_blocks.front().grouping_sets = {{0},{}};
    auto build = build_native_physical_query(query,tables);
    const auto found = std::find_if(build.plan.plan().nodes().begin(),build.plan.plan().nodes().end(),
        [](const auto &entry) { return entry.second->kind() == p::PhysicalNodeKind::GroupingSetsAggregate; });
    check(found != build.plan.plan().nodes().end(), "GroupingSets fixture has no physical aggregate");
    const auto &node = dynamic_cast<const p::GroupingSetsAggregateNode &>(*found->second);
    auto spec = node.parameters();
    check(!spec.sets.empty(), "GroupingSets fixture has no declared occurrences");
    spec.sets.push_back(spec.sets.front()); // Legal bag semantics, but not this bound region's query.
    std::vector<p::PhysicalNodePtr> replacements;
    replacements.push_back(std::make_unique<p::GroupingSetsAggregateNode>(node.description(),std::move(spec)));
    build.plan.replace_nodes(std::move(replacements));
    auto prepared = p::prepare_physical_plan(std::move(build.plan));
    auto partitioned = p::lower_physical_partitions(prepared);
    bool rejected = false;
    try {
        p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
            return encode_native_region(*build.session,request);
        });
    } catch (const p::InvalidPhysicalPlan &error) {
        if (std::string(error.what()) != "invalid_physical_plan: GroupingSets contract differs from native region") throw;
        rejected = true;
    }
    check(rejected, "changed GroupingSets occurrences accepted by native region encoding");
}
// Exercise the encoding boundary after prepare has established executable contracts.
// Changed selected parameters must not silently reuse the frozen native computation.
template <class Node, class Mutate>
void reject_changed_computation(const NativeQuery &query, const TableCatalog &tables,
                                physical::PhysicalNodeKind kind, Mutate mutate,
                                const std::string &label, bool structural_rejection = false) {
    namespace p = cspark::physical;
    auto build = build_native_physical_query(query,tables);
    auto prepared = p::prepare_physical_plan(std::move(build.plan));
    auto partitioned = p::lower_physical_partitions(prepared);
    bool rejected = false;
    p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
        if (request.kind != kind) return encode_native_region(*build.session,request);
        check(bool(request.selected_node),label + ": fixture has no selected snapshot");
        const auto &node = dynamic_cast<const Node &>(*request.selected_node);
        auto spec = node.parameters();
        if constexpr (std::is_invocable_v<Mutate,decltype(spec) &,const p::NodeDescription &>)
            mutate(spec,node.description());
        else mutate(spec);
        auto forged = request;
        try { forged.selected_node = std::make_shared<const Node>(node.description(),std::move(spec)); }
        catch (const p::InvalidPhysicalPlan &error) {
            if (!structural_rejection || std::string(error.what()) !=
                "invalid_physical_plan: typed parameter region is not declared by node") throw;
            rejected = true;
            return encode_native_region(*build.session,request);
        }
        check(!structural_rejection,label + ": undeclared region survived typed-node validation");
        try { encode_native_region(*build.session,forged); }
        catch (const p::InvalidPhysicalPlan &error) {
            if (std::string(error.what()) !=
                "invalid_physical_plan: physical computation differs from frozen native region") throw;
            rejected = true;
        }
        check(rejected,label + ": changed physical computation reused frozen region");
        return encode_native_region(*build.session,request);
    });
    check(rejected,label + ": fixture did not exercise selected operator");
}
void verify_frozen_computation_contracts(const TableCatalog &tables) {
    namespace p = cspark::physical;
    auto sort = test::scan_query_fixture("l",tables.at("l"));
    sort.native_blocks[0].order = {{test::query_column(sort,1,"v"),false,false}};
    reject_changed_computation<p::SortNode>(sort,tables,p::PhysicalNodeKind::Sort,
        [](auto &spec) { spec.keys[0].descending = !spec.keys[0].descending; },"Sort direction");
    reject_changed_computation<p::SortNode>(sort,tables,p::PhysicalNodeKind::Sort,
        [](auto &spec) { spec.keys[0].nulls_first = !spec.keys[0].nulls_first; },"Sort null order");
    reject_changed_computation<p::SortNode>(sort,tables,p::PhysicalNodeKind::Sort,
        [](auto &spec) { spec.scope = spec.scope == p::OrderScope::Global ?
            p::OrderScope::PartitionLocal : p::OrderScope::Global; },"Sort scope");
    reject_changed_computation<p::SortNode>(sort,tables,p::PhysicalNodeKind::Sort,
        [](auto &spec, const p::NodeDescription &description) {
            const auto &input = description.inputs.front();
            for (uint32_t i = 0; i < input.columns.size(); ++i) {
                const auto &column = input.columns[i];
                if (column.value == spec.keys[0].value.value) continue;
                spec.keys[0].value = {input.producer,i,column.value};
                spec.keys[0].comparison = column.comparison;
                return;
            }
            throw std::runtime_error("Sort fixture has no alternate key");
        },"Sort key");
    auto limit = test::scan_query_fixture("l",tables.at("l"));
    limit.native_blocks[0].has_slice = true;
    limit.native_blocks[0].limit = 2;
    limit.native_blocks[0].offset = 1;
    reject_changed_computation<p::LimitNode>(limit,tables,p::PhysicalNodeKind::Limit,
        [](auto &spec) { spec.limit = 3; },"Limit count");
    reject_changed_computation<p::LimitNode>(limit,tables,p::PhysicalNodeKind::Limit,
        [](auto &spec) { ++spec.offset; },"Limit offset");
    reject_changed_computation<p::LimitNode>(limit,tables,p::PhysicalNodeKind::Limit,
        [](auto &spec) { spec.role = p::SliceRole::LocalCandidate; },"Limit role");
    reject_changed_computation<p::LimitNode>(limit,tables,p::PhysicalNodeKind::Limit,
        [](auto &spec, const p::NodeDescription &description) {
            const auto &input = description.inputs.front();
            const auto &column = input.columns.front();
            spec.required_order = {{{input.producer,0,column.value},false,false,column.comparison}};
        },"Limit required ordering");
    auto window = test::scan_query_fixture("l",tables.at("l"));
    NativeQueryWindow call;
    call.function = "count_star";
    call.type = {TypeKind::BigInt};
    call.partitions = {test::query_column(window,1,"k")};
    call.order = {{test::query_column(window,1,"v"),false,false}};
    call.start = NativeWindowBoundary::Preceding;
    call.start_offset = 1;
    window.native_blocks[0].windows = {call};
    BoundExpression reference{ExpressionKind::Scalar,call.type,true};
    reference.name = "__cspark_native_window"; reference.integer = 1;
    test::query_outputs(window,{{"k",test::query_column(window,1,"k")},
        {"n",std::make_shared<const BoundExpression>(reference)}});
    reject_changed_computation<p::WindowNode>(window,tables,p::PhysicalNodeKind::Window,
        [](auto &spec) { spec.order[0].descending = true; },"Window ordering");
    reject_changed_computation<p::WindowNode>(window,tables,p::PhysicalNodeKind::Window,
        [](auto &spec) { spec.partition_keys.clear(); },"Window partition keys");
    reject_changed_computation<p::WindowNode>(window,tables,p::PhysicalNodeKind::Window,
        [](auto &spec) { spec.exclusion = p::FrameExclusion::CurrentRow; },"Window exclusion");
    reject_changed_computation<p::WindowNode>(window,tables,p::PhysicalNodeKind::Window,
        [](auto &spec) { spec.mode = p::WindowFrameMode::Groups; },"Window frame mode");
    reject_changed_computation<p::WindowNode>(window,tables,p::PhysicalNodeKind::Window,
        [](auto &spec) { spec.end.kind = p::FrameBoundary::UnboundedFollowing; },"Window frame bound");
    reject_changed_computation<p::WindowNode>(window,tables,p::PhysicalNodeKind::Window,
        [](auto &spec) { ++spec.functions.region.value; },"Window function region",true);
    reject_changed_computation<p::WindowNode>(window,tables,p::PhysicalNodeKind::Window,
        [](auto &spec) { ++spec.start.offset->region.value; },"Window offset region",true);

    for (const auto &query : {sort,limit,window}) {
        auto build = build_native_physical_query(query,tables);
        std::map<p::NodeId,p::OutputRef> original_inputs;
        for (const auto &entry : build.plan.plan().nodes())
            if (entry.second->kind() == p::PhysicalNodeKind::Sort ||
                entry.second->kind() == p::PhysicalNodeKind::Limit ||
                entry.second->kind() == p::PhysicalNodeKind::Window)
                original_inputs.emplace(entry.first,entry.second->inputs().front().producer);
        auto prepared = p::prepare_physical_plan(std::move(build.plan));
        auto partitioned = p::lower_physical_partitions(prepared);
        bool rebound = false, checked = false;
        p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
            const auto found = original_inputs.find(request.node.id);
            if (found != original_inputs.end()) {
                check(bool(request.selected_node),"prepared region has no immutable Spec snapshot");
                rebound = rebound || !(found->second == request.selected_node->inputs().front().producer);
                auto forged = request; forged.selected_node.reset();
                bool rejected = false;
                try { encode_native_region(*build.session,forged); }
                catch (const p::InvalidPhysicalPlan &error) {
                    if (std::string(error.what()) !=
                        "invalid_physical_plan: physical computation differs from frozen native region") throw;
                    rejected = true;
                }
                check(rejected,"native region accepted a missing selected Spec snapshot");
                checked = true;
            }
            return encode_native_region(*build.session,request);
        });
        check(checked && rebound,"prepare producer rebinding was not accepted by frozen Spec contract");
    }
}
} // namespace
int main() {
    const auto root = fs::temp_directory_path() / ("cspark-physical-pipeline-" + std::to_string(getpid()));
    try {
        check(fs::create_directory(root), "fixture directory already exists");
        DuckDBExecutor db((root / "oracle").string());
        Schema schema{{1, "k", {}, true}, {2, "v", {}, true}};
        const auto a = root / "left a.parquet", b = root / "left b.parquet", r = root / "right.parquet";
        const auto write = [&](const fs::path &file, const std::string &values) {
            db.query("COPY (SELECT k::BIGINT k, v::BIGINT v FROM (VALUES " + values +
                ") t(k,v)) TO " + sql_string(file.string()) + " (FORMAT PARQUET)");
        };
        write(a, "(1,10),(2,20),(NULL,30),(1,10)");
        write(b, "(1,5),(3,NULL),(4,40)");
        write(r, "(1,100),(1,101),(2,200),(NULL,300)");
        TableCatalog tables{{"l", TableDefinition({a,b}, schema)}, {"r", TableDefinition({r}, schema)}};
        auto empty = TableDefinition({}, schema);
        empty.empty_source = true;
        tables.emplace("empty", empty);
        const auto nonnull_file = root / "nonnull.parquet";
        write(nonnull_file, "(1,100),(9,900)");
        auto nonnull_schema = schema;
        for (auto &field : nonnull_schema) field.nullable = false;
        tables.emplace("nn", TableDefinition({nonnull_file}, nonnull_schema));
        const auto left = "read_parquet([" + sql_string(a.string()) + "," + sql_string(b.string()) + "])";
        const auto right = "read_parquet(" + sql_string(r.string()) + ")";
        std::vector<Scenario> scenarios;
        auto scan = test::scan_query_fixture("l", tables.at("l"));
        scenarios.push_back({"read", scan, "SELECT * FROM " + left});
        auto filter = scan;
        filter.native_blocks[0].filter = comparison_expression(">", test::query_column(filter,1,"v"), integer_expression(9));
        scenarios.push_back({"filter", filter, "SELECT * FROM " + left + " WHERE v>9"});
        auto project = filter;
        test::query_outputs(project, {{"value", test::query_column(project,1,"v")}});
        scenarios.push_back({"project", project, "SELECT v AS value FROM " + left + " WHERE v>9"});
        auto join = test::join_query_fixture(tables,"l","r");
        test::query_outputs(join, {{"k", test::query_column(join,1,"k")},
            {"lv", test::query_column(join,1,"v")}, {"rv", test::query_column(join,2,"v")}});
        scenarios.push_back({"inner_join", join, "SELECT l.k,l.v AS lv,r.v AS rv FROM " + left +
            " l JOIN " + right + " r ON l.k=r.k"});
        scenarios.push_back({"grouped_aggregate", aggregate_query(tables.at("l"),true),
            "SELECT k,sum(CAST(v AS DOUBLE)) AS total FROM " + left + " GROUP BY k"});
        scenarios.push_back({"global_aggregate", aggregate_query(tables.at("l"),false),
            "SELECT sum(CAST(v AS DOUBLE)) AS total FROM " + left});
        scenarios.push_back({"empty_read", test::scan_query_fixture("empty", empty),
            "SELECT * FROM " + left + " WHERE false"});
        auto empty_aggregate = aggregate_query(empty,false);
        empty_aggregate.relational->relations[0].table = "empty";
        scenarios.push_back({"empty_global_aggregate", empty_aggregate,
            "SELECT sum(CAST(v AS DOUBLE)) AS total FROM " + left + " WHERE false"});
        NativePlanningOptions broadcast; broadcast.join_strategy = JoinStrategy::BroadcastRight;
        scenarios.push_back({"broadcast_inner", join, "SELECT l.k,l.v AS lv,r.v AS rv FROM " + left +
            " l JOIN " + right + " r ON l.k=r.k", false, broadcast});
        for (const auto &kind : {NativeJoinKind::Left, NativeJoinKind::Right, NativeJoinKind::Full}) {
            auto outer = test::join_query_fixture(tables,"l","r",kind);
            test::query_outputs(outer, {{"k", test::query_column(outer,1,"k")},
                {"lv", test::query_column(outer,1,"v")}, {"rv", test::query_column(outer,2,"v")}});
            const std::string label = kind == NativeJoinKind::Left ? "left" : kind == NativeJoinKind::Right ? "right" : "full";
            scenarios.push_back({label + "_join", outer, "SELECT l.k,l.v AS lv,r.v AS rv FROM " + left +
                " l " + label + " JOIN " + right + " r ON l.k=r.k"});
            if (kind == NativeJoinKind::Left) scenarios.push_back({"broadcast_left", outer,
                "SELECT l.k,l.v AS lv,r.v AS rv FROM " + left + " l LEFT JOIN " + right + " r ON l.k=r.k", false, broadcast});
        }
        auto null_extended = test::join_query_fixture(tables,"l","nn",NativeJoinKind::Left);
        auto right_key = *test::query_column(null_extended,2,"k"); right_key.nullable = true;
        null_extended.native_blocks[0].joins.back().condition = comparison_expression("=",
            test::query_column(null_extended,1,"k"),std::make_shared<const BoundExpression>(right_key));
        auto right_value = *test::query_column(null_extended,2,"v"); right_value.nullable = true;
        test::query_outputs(null_extended, {{"k",test::query_column(null_extended,1,"k")},
            {"rv",std::make_shared<const BoundExpression>(right_value)}});
        scenarios.push_back({"nonnull_null_extension",null_extended,"SELECT l.k,r.v AS rv FROM " + left +
            " l LEFT JOIN read_parquet(" + sql_string(nonnull_file.string()) + ") r ON l.k=r.k"});
        auto preserved = test::join_query_fixture(tables,"nn","l",NativeJoinKind::Left);
        test::query_outputs(preserved, {{"k",test::query_column(preserved,1,"k")},
            {"lv",test::query_column(preserved,1,"v")},{"rv",test::query_column(preserved,2,"v")}});
        scenarios.push_back({"nonnull_preserved",preserved,"SELECT l.k,l.v AS lv,r.v AS rv FROM read_parquet(" +
            sql_string(nonnull_file.string()) + ") l LEFT JOIN " + left + " r ON l.k=r.k"});
        NativePlanningOptions states; states.state_aggregates = true;
        scenarios.push_back({"state_grouped", aggregate_query(tables.at("l"),true),
            "SELECT k,sum(CAST(v AS DOUBLE)) AS total FROM " + left + " GROUP BY k", false, states});
        scenarios.push_back({"state_global", aggregate_query(tables.at("l"),false),
            "SELECT sum(CAST(v AS DOUBLE)) AS total FROM " + left, false, states});
        scenarios.push_back({"state_empty", empty_aggregate,
            "SELECT sum(CAST(v AS DOUBLE)) AS total FROM " + left + " WHERE false", false, states});
        auto sort = scan;
        sort.native_blocks[0].order = {{test::query_column(sort,1,"v"),true,true},
            {test::query_column(sort,1,"k"),false,false}};
        scenarios.push_back({"sort", sort, "SELECT * FROM " + left + " ORDER BY v DESC NULLS FIRST,k", true});
        NativePlanningOptions ranged; ranged.range_sort = true;
        auto range_query = scan;
        range_query.native_blocks[0].order = {{test::query_column(range_query,1,"v"),false,true}};
        scenarios.push_back({"range_sort", range_query, "SELECT * FROM " + left + " ORDER BY v NULLS FIRST", true, ranged});
        auto range_empty = test::scan_query_fixture("empty", empty);
        range_empty.native_blocks[0].order = {{test::query_column(range_empty,1,"v"),false,true}};
        scenarios.push_back({"range_empty", range_empty, "SELECT * FROM " + left + " WHERE false ORDER BY v NULLS FIRST", true, ranged});
        auto limit = sort;
        limit.native_blocks[0].has_slice = true;
        limit.native_blocks[0].limit = 3;
        limit.native_blocks[0].offset = 1;
        scenarios.push_back({"ordered_limit", limit, "SELECT * FROM " + left +
            " ORDER BY v DESC NULLS FIRST,k LIMIT 3 OFFSET 1", true});
        auto unordered = scan;
        unordered.native_blocks[0].has_slice = true;
        unordered.native_blocks[0].limit = 2;
        unordered.native_blocks[0].offset = 1;
        scenarios.push_back({"unordered_limit", unordered, "SELECT * FROM " + left});
        auto zero = scan;
        zero.native_blocks[0].has_slice = true;
        zero.native_blocks[0].limit = 0;
        scenarios.push_back({"zero_limit", zero, "SELECT * FROM " + left + " LIMIT 0"});
        verify_frozen_computation_contracts(tables);
        reject_public_result_tampering(tables);
        reject_state_codec_tampering(aggregate_query(tables.at("l"),true),tables);
        reject_grouping_sets_tampering(aggregate_query(tables.at("l"),true),tables);
        // Keep the unconnected wide-integer intermediate visible as a gap;
        // do not silently normalize it into a narrower public decimal.
        bool hugeint_rejected = false;
        try {
            compile_native_query(aggregate_query(tables.at("l"),true,true), tables, 3);
        } catch (const std::invalid_argument &error) {
            if (std::string(error.what()) != "unsupported native intermediate type: HUGEINT") throw;
            hugeint_rejected = true;
        }
        check(hugeint_rejected, "SUM(BIGINT) intermediate capability changed; review this explicit gap");
        std::cout << "GAP SUM(BIGINT): unsupported native intermediate type: HUGEINT" << std::endl;
        {
            WorkerServer first({"127.0.0.1",0},"127.0.0.1",root/"worker-a");
            WorkerServer second({"127.0.0.1",0},"127.0.0.1",root/"worker-b");
            first.start(); second.start();
            namespace p = cspark::physical;
            for (int mode=0; mode<5; ++mode) {
                auto query = test::scan_query_fixture("l",tables.at("l"));
                if (mode==2) test::query_outputs(query,{{"value",cast_expression(test::query_column(query,1,"v"),{TypeKind::Double})},
                    {"key",test::query_column(query,1,"k")}});
                if (mode==4) {
                    query.native_blocks[0].order={{test::query_column(query,1,"v"),true,true},
                        {test::query_column(query,1,"k"),false,false}};
                    query.native_blocks[0].has_slice=true;query.native_blocks[0].limit=3;
                }
                auto build = build_native_physical_query(query,tables,{});
                auto contract = build.plan.plan().result();
                std::string expected_sql;
                if (mode<2) {
                    const auto original = contract.columns;
                    check(original.size()==2,"mapping fixture width");
                    contract.columns = mode==0 ? p::Columns{original[1],original[0]} : p::Columns{original[1]};
                    contract.bindings.clear();
                    for (size_t i=0;i<contract.columns.size();++i) {
                        contract.columns[i].name="mapped_"+std::to_string(i);
                        contract.bindings.push_back({static_cast<uint32_t>(i==0?1:0),static_cast<uint32_t>(i),contract.columns[i].value});
                    }
                    build.plan.set_result(contract);
                    expected_sql=mode==0?"SELECT v,k FROM "+left:"SELECT v FROM "+left;
                } else if (mode==2) {
                    const auto &node=dynamic_cast<const p::PartitionLocalNode &>(build.plan.plan().node(contract.root.node));
                    auto description=node.description();auto &input=description.inputs.front();
                    check(input.columns.size()==2,"permuted projection fixture width");
                    auto missing = build.plan.clone();
                    auto bad_description = description;
                    bad_description.inputs[0].columns={input.columns[1]};
                    bad_description.inputs[0].bindings={{1,0,input.columns[1].value}};
                    std::vector<p::PhysicalNodePtr> bad_nodes;
                    bad_nodes.push_back(std::make_unique<p::PartitionLocalNode>(bad_description,node.parameters()));
                    missing.replace_nodes(std::move(bad_nodes));
                    auto bad_prepared=p::prepare_physical_plan(std::move(missing));
                    auto bad_partitioned=p::lower_physical_partitions(bad_prepared);
                    bool rejected=false;
                    try {
                        p::lower_physical_stages(bad_prepared,bad_partitioned,[&](const p::FragmentRequest &request) {
                            return encode_native_region(*build.session,request);
                        });
                    } catch (const p::InvalidPhysicalPlan &error) {
                        if (std::string(error.what()) != "invalid_physical_plan: fragment input mapping omits a required column") throw;
                        rejected=true;
                    }
                    check(rejected,"mapped input silently omitted a referenced value");
                    std::swap(input.columns[0],input.columns[1]);
                    input.bindings={{0,1,input.columns[1].value},{1,0,input.columns[0].value}};
                    std::vector<p::PhysicalNodePtr> changed;
                    changed.push_back(std::make_unique<p::PartitionLocalNode>(description,node.parameters()));
                    build.plan.replace_nodes(std::move(changed));
                    expected_sql="SELECT CAST(v AS DOUBLE),k FROM "+left;
                } else if (mode==4) {
                    const auto &node=dynamic_cast<const p::TopNNode &>(build.plan.plan().node(contract.root.node));
                    auto description=node.description();auto &input=description.inputs.front();
                    check(input.columns.size()==2,"TopN mapping fixture width");
                    std::swap(input.columns[0],input.columns[1]);
                    input.bindings={{0,1,input.columns[1].value},{1,0,input.columns[0].value}};
                    std::vector<p::PhysicalNodePtr> changed;
                    changed.push_back(std::make_unique<p::TopNNode>(description,node.parameters()));
                    build.plan.replace_nodes(std::move(changed));
                    contract.columns={contract.columns[0]};contract.bindings={{0,0,contract.columns[0].value}};
                    build.plan.set_result(contract);
                    expected_sql="SELECT k FROM "+left+" ORDER BY v DESC NULLS FIRST,k NULLS LAST LIMIT 3";
                } else {
                    const auto producer=contract.root;
                    const auto original=build.plan.plan().output(producer).columns;
                    check(original.size()==2,"subset exchange fixture width");
                    p::InputPort input;input.port=0;input.producer=producer;input.columns={original[1]};
                    input.bindings={{1,0,original[1].value}};
                    p::NodeDescription exchange{p::NodeId(100),{input},{{0,p::DatasetId(100),{original[1]}}},{},{}};
                    p::ExchangeSpec exchange_spec;exchange_spec.mode=p::ExchangeMode::Gather;
                    build.plan.add_node(std::make_unique<p::ExchangeNode>(exchange,exchange_spec));
                    p::InputPort branch;branch.port=0;branch.producer={p::NodeId(100),0};branch.columns={original[1]};
                    branch.bindings={{0,0,original[1].value}};
                    auto repeated=branch;repeated.port=1;
                    auto output=original[1];output.value=p::ValueId(10000);output.name="mapped_value";
                    p::NodeDescription union_node{p::NodeId(101),{branch,repeated},{{0,p::DatasetId(101),{output}}},{},{}};
                    build.plan.add_node(std::make_unique<p::UnionAllNode>(union_node,p::UnionAllSpec{}));
                    contract.root={p::NodeId(101),0};contract.columns={output};contract.bindings={{0,0,output.value}};
                    build.plan.set_result(contract);
                    expected_sql="SELECT v FROM "+left+" UNION ALL SELECT v FROM "+left;
                }
                auto prepared=p::prepare_physical_plan(std::move(build.plan));
                auto partitioned=p::lower_physical_partitions(prepared);
                auto lowered=p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
                    return encode_native_region(*build.session,request);
                });
                test::RegisteredCoordinator coordinator(root/("mapping-"+std::to_string(mode)),{first.endpoint(),second.endpoint()});
                const auto result=coordinator.execute(lowered.execution);
                auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(result.string())+")");
                auto expected=rows(db,expected_sql);
                if (mode!=4) {std::sort(actual.begin(),actual.end());std::sort(expected.begin(),expected.end());}
                if (actual!=expected) {
                    for (const auto &row : actual) {std::cerr<<"actual "<<mode;for(const auto &cell:row)std::cerr<<" "<<(cell?*cell:"NULL");std::cerr<<'\n';}
                    for (const auto &row : expected) {std::cerr<<"expected "<<mode;for(const auto &cell:row)std::cerr<<" "<<(cell?*cell:"NULL");std::cerr<<'\n';}
                }
                check(actual==expected,"mapped physical execution differs from oracle");
                std::cout<<"PASS physical mapping "<<mode<<std::endl;
            }
            for (const auto &scenario : scenarios) {
                std::cout << "RUN " << scenario.name << std::endl;
                const auto plan = compile_native_query(scenario.query, tables, 3, scenario.options);
                check(!plan.stages.empty(), scenario.name + ": no stages");
                for (const auto &stage : plan.stages)
                    check(stage.native_fragment.has_value() && !stage.local_plan,
                        scenario.name + ": computation bypassed native physical lowering");
                test::RegisteredCoordinator coordinator(root/scenario.name, {first.endpoint(),second.endpoint()});
                const auto result = coordinator.execute(plan);
                auto actual = rows(db, "SELECT * FROM read_parquet(" + sql_string(result.string()) + ")");
                auto expected = rows(db, scenario.expected);
                if (scenario.name == "unordered_limit") {
                    check(actual.size() == 2, "unordered Limit did not consume one global slice");
                    for (const auto &row : actual) {
                        const auto found = std::find(expected.begin(), expected.end(), row);
                        check(found != expected.end(), "unordered Limit invented a row or duplicate");
                        expected.erase(found);
                    }
                } else {
                    if (!scenario.ordered) { std::sort(actual.begin(),actual.end()); std::sort(expected.begin(),expected.end()); }
                    check(actual == expected, scenario.name + ": result differs from DuckDB oracle");
                }
                std::cout << "PASS " << scenario.name << std::endl;
            }
        }
        fs::remove_all(root);
        return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what() << "\nretained " << root << '\n';
        return 1;
    }
}
