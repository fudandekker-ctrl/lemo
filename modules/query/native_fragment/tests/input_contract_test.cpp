#include "gtest_runner.hpp"
#include "../../../../tests/native_fragment_binding_fixture.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/native_planning/offset.hpp"
#include "lemo/native_planning/rank.hpp"
#include "lemo/native_planning/range.hpp"
#include "lemo/native_planning/state.hpp"
#include "lemo/native_planning/full_outer_join.hpp"
#include "lemo/native_planning/merge_row_id.hpp"
#include "lemo/duckdb/semantic.hpp"
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/planner/operator/logical_filter.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/operator/logical_unnest.hpp>
#include <duckdb/planner/expression/bound_unnest_expression.hpp>
#include <duckdb/planner/expression/bound_case_expression.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/planner/expression/bound_conjunction_expression.hpp>
#include <duckdb/function/aggregate_function.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/parser/parsed_data/create_table_function_info.hpp>
#include <duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb.hpp>
#include <duckdb/parser/parser.hpp>
#include <duckdb/planner/logical_operator.hpp>
#include <duckdb/planner/logical_operator_visitor.hpp>
#include <functional>
#include <limits>

namespace {
namespace d = duckdb;
class NativeFragmentInputs : public ::testing::Test {
protected:
    d::DuckDB database_{nullptr};
    d::Connection connection_{database_};
    lemo::NativeFragmentSource source_{1,"fixed-source@7",{"k"},{d::LogicalType::BIGINT}};

    NativeFragmentInputs() { lemo::register_native_fragment_source(connection_,source_); }
    lemo::NativeLogicalPlan plan(bool repeated=false) {
        d::Parser parser(*connection_.context);
        parser.ParseQuery(repeated ?
            "SELECT k FROM lemo_fragment_input_1() UNION ALL SELECT k FROM lemo_fragment_input_1()" :
            "SELECT k FROM lemo_fragment_input_1()");
        return lemo::test::bind_fragment(connection_,std::move(parser.statements.at(0)));
    }
    void rejects(const std::function<void()> &action,const std::string &message) {
        try { action(); FAIL() << "expected refusal: " << message; }
        catch (const std::invalid_argument &error) {
            EXPECT_NE(std::string(error.what()).find(message),std::string::npos) << error.what();
        }
    }
    lemo::NativeTaskSource task_source() const {
        return {source_.port, source_.identity, {{41, "k", {lemo::StorageTypeId::BigInt}, true}}};
    }
    lemo::StorageSchema output_schema() const { return {{901, "k", {lemo::StorageTypeId::BigInt}, true}}; }
    lemo::NativeFragment fragment() {
        auto owned = plan();
        return lemo::serialize_native_fragment(connection_, owned);
    }
};

TEST_F(NativeFragmentInputs, RepeatedSourceUsesOneExactBindingWithoutReplacingOwnedTree) {
    auto owned=plan(true);
    const auto *root=owned.root.get();
    const auto names=owned.names;
    ASSERT_EQ(lemo::native_fragment_sources(*owned.root).size(),1u);
    for (unsigned repeat=0;repeat<2;++repeat) {
        EXPECT_NO_THROW(lemo::validate_native_fragment_inputs(connection_,owned,{source_}));
        EXPECT_EQ(owned.root.get(),root);
        EXPECT_EQ(owned.names,names);
        ASSERT_EQ(owned.types.size(),1u);
        EXPECT_EQ(owned.types.front(),d::LogicalType::BIGINT);
    }
}

TEST_F(NativeFragmentInputs, RejectsMissingDuplicateAndUnusedBindings) {
    auto owned=plan();
    rejects([&] { lemo::validate_native_fragment_inputs(connection_,owned,{}); },
        "missing native fragment input");
    rejects([&] { lemo::validate_native_fragment_inputs(connection_,owned,{source_,source_}); },
        "duplicate native fragment input");
    auto unused=source_; unused.port=2; unused.identity="unused-source@8";
    rejects([&] { lemo::validate_native_fragment_inputs(connection_,owned,{source_,unused}); },
        "unused native fragment input");
    EXPECT_NO_THROW(lemo::validate_native_fragment_inputs(connection_,owned,{source_}));
}

TEST_F(NativeFragmentInputs, RejectsStaleIdentityAndChangedNamesOrTypes) {
    for (unsigned mutation=0;mutation<3;++mutation) {
        auto owned=plan();
        auto wrong=source_;
        if (mutation==0) wrong.identity="fixed-source@8";
        if (mutation==1) wrong.names[0]="renamed";
        if (mutation==2) wrong.types[0]=d::LogicalType::VARCHAR;
        rejects([&] { lemo::validate_native_fragment_inputs(connection_,owned,{wrong}); },
            mutation==0 ? "source identity mismatch" : "source schema mismatch");
        EXPECT_NO_THROW(lemo::validate_native_fragment_inputs(connection_,owned,{source_}));
    }
}

TEST_F(NativeFragmentInputs, RejectsMissingRootAndInconsistentOwnedSignature) {
    lemo::NativeLogicalPlan missing;
    rejects([&] { lemo::validate_native_fragment_inputs(connection_,missing,{source_}); },
        "missing owned native fragment plan");
    for (bool names : {false,true}) {
        auto owned=plan();
        if (names) owned.names.clear();
        else owned.types[0]=d::LogicalType::VARCHAR;
        rejects([&] { lemo::validate_native_fragment_inputs(connection_,owned,{source_}); },
            "native fragment result signature mismatch");
    }
}

TEST_F(NativeFragmentInputs, RestoreRejectsUnsupportedCapabilityClaimsBeforeRebinding) {
    d::Parser parser(*connection_.context);
    parser.ParseQuery("SELECT 42::BIGINT AS k");
    auto owned = lemo::test::bind_fragment(connection_, std::move(parser.statements.at(0)));
    const auto original = lemo::serialize_native_fragment(connection_, owned);
    ASSERT_FALSE(original.composition);
    ASSERT_FALSE(original.window);
    ASSERT_FALSE(original.generators);
    ASSERT_FALSE(original.subqueries);
    for (unsigned mutation = 0; mutation != 7; ++mutation) {
        auto wrong = original;
        std::string diagnostic;
        switch (mutation) {
        case 0:
            wrong.general_window_candidates = true;
            diagnostic = "general window candidate lost its ordered proof";
            break;
        case 1:
            wrong.ordered_window_candidates = true;
            diagnostic = "ordered window candidate missing its dedicated domain";
            break;
        case 2:
            wrong.topn_codec_candidate = true;
            diagnostic = "invalid codec TopN capability";
            break;
        case 3:
            wrong.composition = true;
            diagnostic = "native composition graph capability mismatch";
            break;
        case 4:
            wrong.window = true;
            diagnostic = "native window graph capability mismatch";
            break;
        case 5:
            wrong.generators = true;
            diagnostic = "native generator graph capability mismatch";
            break;
        default:
            wrong.subqueries = true;
            diagnostic = "native subquery graph capability mismatch";
        }
        rejects([&] { (void)lemo::restore_native_fragment(connection_, wrong, {}); }, diagnostic);
        auto restored = lemo::restore_native_fragment(connection_, original, {});
        ASSERT_TRUE(restored);
        ASSERT_EQ(restored->types.size(), 1U);
        EXPECT_EQ(restored->types.front(), d::LogicalType::BIGINT);
    }
}

TEST_F(NativeFragmentInputs, TaskFinalizationRetainsCompiledSignatureAndStableFieldIds) {
    const auto compiled = fragment();
    const auto source = task_source();
    const auto output = output_schema();
    const auto task = lemo::native_task_fragment(compiled, {source}, output);
    const auto finalized = lemo::finalize_native_task_fragment(compiled, {source}, output);
    ASSERT_TRUE(finalized);
    EXPECT_TRUE(lemo::same_native_task_fragment(finalized->fragment(), task));
    ASSERT_EQ(task.sources.size(), 1U);
    ASSERT_EQ(task.sources[0].schema.size(), 1U);
    EXPECT_EQ(task.sources[0].schema[0].id, 41U);
    EXPECT_EQ(task.sources[0].identity, source_.identity);
    ASSERT_EQ(task.output_schema.size(), 1U);
    EXPECT_EQ(task.output_schema[0].id, 901U);
    EXPECT_EQ(task.output_schema[0].name, "k");
    EXPECT_EQ(task.payload, compiled.payload);
    EXPECT_EQ(task.engine_version, compiled.engine_version);
    auto restored = lemo::restore_native_task_plan(connection_, finalized->fragment());
    ASSERT_TRUE(restored.root);
    ASSERT_EQ(restored.types.size(), 1U);
    EXPECT_EQ(restored.types[0], d::LogicalType::BIGINT);
    ASSERT_EQ(restored.names.size(), 1U);
    EXPECT_EQ(restored.names[0].GetIdentifierName(), "k");
}

TEST_F(NativeFragmentInputs, TaskFinalizationRejectsChangedOutputBeforePublication) {
    const auto compiled = fragment();
    for (unsigned mutation = 0; mutation != 3; ++mutation) {
        auto output = output_schema();
        if (mutation == 0) output.push_back({902, "extra", {lemo::StorageTypeId::BigInt}, true});
        if (mutation == 1) output[0].name = "renamed";
        if (mutation == 2) output[0].type = {lemo::StorageTypeId::Varchar};
        EXPECT_THROW(lemo::native_task_fragment(compiled, {task_source()}, output), std::invalid_argument);
        EXPECT_THROW(lemo::finalize_native_task_fragment(compiled, {task_source()}, output), std::invalid_argument);
    }
    EXPECT_NO_THROW(lemo::finalize_native_task_fragment(compiled, {task_source()}, output_schema()));
}

TEST_F(NativeFragmentInputs, TaskRestoreRefusesStaleCompiledInputLayout) {
    const auto compiled = fragment();
    const auto original = lemo::native_task_fragment(compiled, {task_source()}, output_schema());
    for (unsigned mutation = 0; mutation != 4; ++mutation) {
        auto wrong = original;
        if (mutation == 0) wrong.sources[0].identity = "fixed-source@8";
        if (mutation == 1) wrong.sources[0].schema[0].name = "renamed";
        if (mutation == 2) wrong.sources[0].schema[0].type = {lemo::StorageTypeId::Varchar};
        if (mutation == 3) wrong.sources.clear();
        rejects([&] { (void)lemo::restore_native_task_plan(connection_, wrong); },
            mutation == 0 ? "native I/O source identity/width mismatch" :
            mutation == 3 ? "native I/O source count mismatch" : "native I/O source schema mismatch");
    }
    // Every failed restore leaves the caller's connection reusable. No Task
    // execution, external file input or native source scan is performed here.
    EXPECT_NO_THROW(lemo::restore_native_task_plan(connection_, original));
}

TEST_F(NativeFragmentInputs, TaskRestoreRechecksPayloadAndOutputOnEveryAttempt) {
    auto task = lemo::native_task_fragment(fragment(), {task_source()}, output_schema());
    lemo::NativeFileInput input;
    input.port = source_.port;
    input.empty = true;
    const auto restore = [&] { return lemo::restore_native_task(connection_, task, {input}); };
    ASSERT_TRUE(restore());
    task.payload.push_back('x');
    rejects([&] { (void)restore(); }, "trailing native fragment payload");
    rejects([&] { (void)lemo::restore_native_task_plan(connection_, task); }, "trailing native fragment payload");
    task.payload.pop_back();
    task.output_schema.front().type = {lemo::StorageTypeId::Varchar};
    rejects([&] { (void)restore(); }, "native I/O output schema mismatch");
    rejects([&] { (void)lemo::restore_native_task_plan(connection_, task); }, "native I/O output schema mismatch");
    task.output_schema = output_schema();
    auto retried = restore();
    ASSERT_TRUE(retried);
    ASSERT_EQ(retried->types.size(), 1U);
    EXPECT_EQ(retried->types.front(), d::LogicalType::BIGINT);
}

std::vector<lemo::NativeTaskSource> offset_sources(const lemo::NativeTaskSource &data, lemo::NativeOffsetRole role) {
    const lemo::NativeTaskSource counts{2, "offset-counts", {
        {21, "pid", {lemo::StorageTypeId::BigInt}, false}, {22, "rows", {lemo::StorageTypeId::BigInt}, false}}};
    const lemo::NativeTaskSource prefix{3, "offset-prefix", {
        {31, "pid", {lemo::StorageTypeId::BigInt}, false}, {32, "skip", {lemo::StorageTypeId::BigInt}, false}}};
    if (role == lemo::NativeOffsetRole::Prefix) return {counts};
    if (role == lemo::NativeOffsetRole::Apply) return {data, prefix};
    return {data};
}
std::vector<lemo::NativeFragmentSource> register_offset_sources(d::Connection &connection,
        const std::vector<lemo::NativeTaskSource> &sources) {
    std::vector<lemo::NativeFragmentSource> definitions;
    for (const auto &source : sources) {
        definitions.push_back(lemo::native_source_definition(source));
        lemo::register_native_fragment_source(connection, definitions.back());
    }
    return definitions;
}
lemo::NativeOffsetContract offset_contract(lemo::NativeOffsetRole role) {
    lemo::NativeOffsetContract contract;
    contract.role = role; contract.offset = 4;
    contract.data_port = role == lemo::NativeOffsetRole::Prefix ? 2 : 1;
    if (role == lemo::NativeOffsetRole::Apply) {
        contract.metadata_port = 3;
        contract.keys = {{0, false, false}};
        contract.key_types = {"duckdb-v2.0.0:BIGINT"};
    }
    return contract;
}
lemo::StorageSchema offset_output(const lemo::NativeLogicalPlan &plan, const lemo::NativeFragment &fragment) {
    auto output = lemo::native_intermediate_schema(plan.types);
    for (size_t i = 0; i < output.size(); ++i) { output[i].name = fragment.names[i]; output[i].nullable = false; }
    return output;
}
class PartitionCallbacks final : public d::LogicalOperatorVisitor {
public:
    size_t count = 0;
    d::unique_ptr<d::Expression> VisitReplace(d::BoundFunctionExpression &call, d::unique_ptr<d::Expression> *) override {
        count += lemo::native_task_partition_identity(call);
        return nullptr;
    }
};

TEST_F(NativeFragmentInputs, OffsetRolesRetainTypedContractsAndBindPartitionCallbacks) {
    for (const auto role : {lemo::NativeOffsetRole::Count, lemo::NativeOffsetRole::Prefix, lemo::NativeOffsetRole::Apply}) {
        const auto sources = offset_sources(task_source(), role);
        const auto definitions = register_offset_sources(connection_, sources);
        const auto contract = offset_contract(role);
        auto owned = lemo::native_offset_plan(connection_, contract, definitions);
        const auto compiled = lemo::serialize_native_offset_fragment(connection_, owned, contract);
        const auto finalized = lemo::finalize_native_task_fragment(compiled, sources, offset_output(owned, compiled));
        ASSERT_TRUE(finalized);
        const auto &task = finalized->fragment();
        ASSERT_TRUE(task.offset);
        EXPECT_TRUE(*task.offset == contract);
        EXPECT_EQ(task.partitioning.scope, role == lemo::NativeOffsetRole::Count ? lemo::NativePartitionScope::RowLocal :
            role == lemo::NativeOffsetRole::Prefix ? lemo::NativePartitionScope::Single : lemo::NativePartitionScope::MapPipeline);
        auto restored = lemo::restore_native_task_plan(connection_, task);
        ASSERT_TRUE(restored.root);
        PartitionCallbacks before; before.VisitOperator(*restored.root);
        EXPECT_EQ(before.count, role == lemo::NativeOffsetRole::Prefix ? 0U : 1U);
        lemo::bind_native_task_partition(*restored.root, 37);
        PartitionCallbacks after; after.VisitOperator(*restored.root);
        EXPECT_EQ(after.count, 0U);
        EXPECT_EQ(restored.types, owned.types);
    }
}

TEST_F(NativeFragmentInputs, OffsetSerializerRejectsChangedFormulaAndSortContract) {
    for (const auto role : {lemo::NativeOffsetRole::Prefix, lemo::NativeOffsetRole::Apply}) {
        const auto sources = offset_sources(task_source(), role);
        const auto definitions = register_offset_sources(connection_, sources);
        const auto original = offset_contract(role);
        auto owned = lemo::native_offset_plan(connection_, original, definitions);
        auto wrong = original;
        if (role == lemo::NativeOffsetRole::Prefix) ++wrong.offset;
        else wrong.keys[0].descending = true;
        rejects([&] { (void)lemo::serialize_native_offset_fragment(connection_, owned, wrong); },
            role == lemo::NativeOffsetRole::Prefix ? "fixed formula" : "sort differs");
        EXPECT_NO_THROW(lemo::serialize_native_offset_fragment(connection_, owned, original));
    }
    const auto definition = lemo::native_source_definition(task_source());
    auto missing = offset_contract(lemo::NativeOffsetRole::Count); missing.data_port = 9;
    rejects([&] { (void)lemo::native_offset_plan(connection_, missing, {definition}); }, "native offset source missing");
    const auto prefix = offset_contract(lemo::NativeOffsetRole::Prefix);
    auto too_narrow = definition; too_narrow.port = 2;
    rejects([&] { (void)lemo::native_offset_plan(connection_, prefix, {too_narrow}); }, "offset count schema width");
}

TEST(NativeRangeInputBounds, RetainsStepGridAndAllowsEmptyAssignedPartitions) {
    const lemo::NativeRangeInputContract ascending{0, 10, 3, 3}, descending{10, 0, -3, 3};
    const std::array<std::array<int64_t, 3>, 3> forward{{{0, 3, 3}, {3, 6, 3}, {6, 12, 3}}};
    const std::array<std::array<int64_t, 3>, 3> reverse{{{10, 7, -3}, {7, 4, -3}, {4, -2, -3}}};
    for (uint32_t partition = 0; partition < 3; ++partition) {
        EXPECT_EQ(lemo::native_range_input_bounds(ascending, partition), forward[partition]);
        EXPECT_EQ(lemo::native_range_input_bounds(descending, partition), reverse[partition]);
    }
    const lemo::NativeRangeInputContract sparse{0, 2, 1, 5};
    const std::array<std::array<int64_t, 3>, 5> sparse_bounds{{{0, 0, 1}, {0, 0, 1}, {0, 1, 1}, {1, 1, 1}, {1, 2, 1}}};
    for (uint32_t partition = 0; partition < 5; ++partition)
        EXPECT_EQ(lemo::native_range_input_bounds(sparse, partition), sparse_bounds[partition]);
    EXPECT_EQ(lemo::native_range_input_bounds({0, 1, 1, 10000}, 9999), (std::array<int64_t, 3>{0, 1, 1}));
}

TEST(NativeRangeInputBounds, ExtremeEndpointsUseWideCountsAndPartitionLocalCapacity) {
    const auto low = std::numeric_limits<int64_t>::min(), high = std::numeric_limits<int64_t>::max();
    EXPECT_EQ(lemo::native_range_input_bounds({low, high, high, 2}, 0), (std::array<int64_t, 3>{low, -1, high}));
    EXPECT_EQ(lemo::native_range_input_bounds({low, high, high, 2}, 1), (std::array<int64_t, 3>{-1, high, high}));
    EXPECT_EQ(lemo::native_range_input_bounds({high, low, low, 2}, 0), (std::array<int64_t, 3>{high, -1, low}));
    EXPECT_EQ(lemo::native_range_input_bounds({high, low, low, 2}, 1), (std::array<int64_t, 3>{-1, low, low}));
    const lemo::NativeRangeInputContract wide{low, high, 1, 3};
    EXPECT_EQ(lemo::native_range_input_bounds(wide, 0), (std::array<int64_t, 3>{low, -3074457345618258603LL, 1}));
    EXPECT_EQ(lemo::native_range_input_bounds(wide, 1), (std::array<int64_t, 3>{-3074457345618258603LL, 3074457345618258602LL, 1}));
    EXPECT_EQ(lemo::native_range_input_bounds(wide, 2), (std::array<int64_t, 3>{3074457345618258602LL, high, 1}));
    // The first of two partitions fits; its peer has one more ordinal than
    // DuckDB's signed capacity. Admission is per assigned partition.
    EXPECT_EQ(lemo::native_range_input_bounds({low, high, 1, 2}, 0), (std::array<int64_t, 3>{low, -1, 1}));
    EXPECT_THROW(lemo::native_range_input_bounds({low, high, 1, 2}, 1), std::invalid_argument);
    EXPECT_THROW(lemo::native_range_input_bounds({low, high, 1, 1}, 0), std::invalid_argument);
}

TEST(NativeRangeInputBounds, RejectsInvalidOriginalPartitionDomains) {
    const std::vector<lemo::NativeRangeInputContract> invalid{
        {0, 10, 1, 0}, {0, 10, 1, 10001}, {0, 10, 0, 1},
        {1, 1, 1, 1}, {0, 10, -1, 1}, {10, 0, 1, 1}};
    for (const auto &range : invalid) EXPECT_THROW(lemo::native_range_input_bounds(range, 0), std::invalid_argument);
    EXPECT_THROW(lemo::native_range_input_bounds({0, 10, 1, 2}, 2), std::invalid_argument);
}

std::vector<lemo::NativeTaskSource> rank_sources(const lemo::NativeTaskSource &data, lemo::NativeRankRole role) {
    const lemo::NativeTaskSource local{4, "rank-local", {
        {41, "k", {lemo::StorageTypeId::BigInt}, true}, {42, "local_row", {lemo::StorageTypeId::BigInt}, false},
        {43, "local_rank", {lemo::StorageTypeId::BigInt}, false}, {44, "local_dense", {lemo::StorageTypeId::BigInt}, false},
        {45, "peer_end", {lemo::StorageTypeId::BigInt}, false}}};
    const lemo::NativeTaskSource counts{5, "rank-counts", {
        {51, "pid", {lemo::StorageTypeId::BigInt}, false}, {52, "rows", {lemo::StorageTypeId::BigInt}, false},
        {53, "groups", {lemo::StorageTypeId::BigInt}, false}}};
    const lemo::NativeTaskSource prefix{6, "rank-prefix", {
        {61, "pid", {lemo::StorageTypeId::BigInt}, false}, {62, "before_rows", {lemo::StorageTypeId::BigInt}, false},
        {63, "before_groups", {lemo::StorageTypeId::BigInt}, false}, {64, "total", {lemo::StorageTypeId::BigInt}, false}}};
    if (role == lemo::NativeRankRole::Local) return {data};
    if (role == lemo::NativeRankRole::Count) return {local};
    if (role == lemo::NativeRankRole::Prefix) return {counts};
    return {local, prefix};
}
lemo::NativeRankContract rank_contract(lemo::NativeRankRole role) {
    lemo::NativeRankContract contract;
    contract.role = role; contract.data_columns = 1;
    contract.data_port = role == lemo::NativeRankRole::Local ? 1 : role == lemo::NativeRankRole::Prefix ? 5 : 4;
    contract.functions = {{lemo::NativeRankKind::RowNumber, 0}, {lemo::NativeRankKind::Rank, 0},
        {lemo::NativeRankKind::DenseRank, 0}, {lemo::NativeRankKind::PercentRank, 0},
        {lemo::NativeRankKind::CumeDist, 0}, {lemo::NativeRankKind::Ntile, 3}};
    if (role != lemo::NativeRankRole::Prefix) {
        contract.keys = {{0, false, true}};
        contract.key_types = {"duckdb-v2.0.0:BIGINT"};
    }
    if (role == lemo::NativeRankRole::Apply) contract.metadata_port = 6;
    return contract;
}

TEST_F(NativeFragmentInputs, RankRolesRetainTypedFunctionsAndPartitionCallbacks) {
    for (const auto role : {lemo::NativeRankRole::Local, lemo::NativeRankRole::Count,
            lemo::NativeRankRole::Prefix, lemo::NativeRankRole::Apply}) {
        const auto sources = rank_sources(task_source(), role);
        const auto definitions = register_offset_sources(connection_, sources);
        const auto contract = rank_contract(role);
        auto owned = lemo::native_rank_plan(connection_, contract, definitions);
        const auto compiled = lemo::serialize_native_rank_fragment(connection_, owned, contract);
        auto output = offset_output(owned, compiled);
        if (role == lemo::NativeRankRole::Local || role == lemo::NativeRankRole::Apply) output[0].nullable = true;
        const auto finalized = lemo::finalize_native_task_fragment(compiled, sources, output);
        ASSERT_TRUE(finalized);
        const auto &task = finalized->fragment();
        ASSERT_TRUE(task.rank);
        EXPECT_TRUE(*task.rank == contract);
        EXPECT_EQ(task.partitioning.scope, role == lemo::NativeRankRole::Apply ? lemo::NativePartitionScope::MapPipeline :
            role == lemo::NativeRankRole::Prefix ? lemo::NativePartitionScope::Single : lemo::NativePartitionScope::RowLocal);
        auto restored = lemo::restore_native_task_plan(connection_, task);
        ASSERT_TRUE(restored.root);
        EXPECT_EQ(restored.types, owned.types);
        PartitionCallbacks before; before.VisitOperator(*restored.root);
        EXPECT_EQ(before.count, role == lemo::NativeRankRole::Count || role == lemo::NativeRankRole::Apply ? 1U : 0U);
        lemo::bind_native_task_partition(*restored.root, 19);
        PartitionCallbacks after; after.VisitOperator(*restored.root);
        EXPECT_EQ(after.count, 0U);
        if (role == lemo::NativeRankRole::Apply) {
            ASSERT_EQ(task.output_schema.size(), 7U);
            EXPECT_EQ(task.output_schema[4].type, lemo::StorageType{lemo::StorageTypeId::Double});
            EXPECT_EQ(task.output_schema[5].type, lemo::StorageType{lemo::StorageTypeId::Double});
            EXPECT_EQ(task.output_schema[6].type, lemo::StorageType{lemo::StorageTypeId::BigInt});
        }
    }
}

TEST_F(NativeFragmentInputs, RankSerializerRejectsChangedOrderAndFunctionFormula) {
    for (const auto role : {lemo::NativeRankRole::Local, lemo::NativeRankRole::Apply}) {
        const auto definitions = register_offset_sources(connection_, rank_sources(task_source(), role));
        const auto original = rank_contract(role);
        auto owned = lemo::native_rank_plan(connection_, original, definitions);
        auto wrong = original;
        if (role == lemo::NativeRankRole::Local) wrong.keys[0].descending = true;
        else wrong.functions[0].kind = lemo::NativeRankKind::DenseRank;
        rejects([&] { (void)lemo::serialize_native_rank_fragment(connection_, owned, wrong); }, "formula/function/frame differs");
        EXPECT_NO_THROW(lemo::serialize_native_rank_fragment(connection_, owned, original));
    }
    const auto sources = rank_sources(task_source(), lemo::NativeRankRole::Apply);
    const auto definitions = register_offset_sources(connection_, sources);
    auto keyless = rank_contract(lemo::NativeRankRole::Apply);
    keyless.keys.clear(); keyless.key_types.clear();
    auto owned = lemo::native_rank_plan(connection_, keyless, definitions);
    EXPECT_NO_THROW(lemo::serialize_native_rank_fragment(connection_, owned, keyless));
}

TEST_F(NativeFragmentInputs, RankFactoryRefusesMissingSourcesWidthsAndInvalidNtile) {
    const auto sources = rank_sources(task_source(), lemo::NativeRankRole::Apply);
    const auto definitions = register_offset_sources(connection_, sources);
    for (const auto tiles : {uint64_t(0), uint64_t(std::numeric_limits<int64_t>::max()) + 1}) {
        auto invalid = rank_contract(lemo::NativeRankRole::Apply);
        invalid.functions = {{lemo::NativeRankKind::Ntile, tiles}};
        rejects([&] { (void)lemo::native_rank_plan(connection_, invalid, definitions); }, "global rank NTILE constant");
    }
    auto missing = rank_contract(lemo::NativeRankRole::Apply); missing.metadata_port = 9;
    rejects([&] { (void)lemo::native_rank_plan(connection_, missing, definitions); }, "global rank source missing");
    auto narrow = rank_contract(lemo::NativeRankRole::Apply);
    auto wrong_width = definitions; wrong_width[1].types.pop_back(); wrong_width[1].names.pop_back();
    rejects([&] { (void)lemo::native_rank_plan(connection_, narrow, wrong_width); }, "global rank apply widths");
    const auto data = lemo::native_source_definition(task_source());
    auto local = rank_contract(lemo::NativeRankRole::Local); local.data_columns = 2;
    rejects([&] { (void)lemo::native_rank_plan(connection_, local, {data}); }, "global rank local data width");
}

lemo::NativeLogicalPlan bind_contract(d::Connection &connection, const std::string &sql, bool optimize = true) {
    d::Parser parser(*connection.context); parser.ParseQuery(sql);
    return lemo::test::bind_fragment(connection, std::move(parser.statements.at(0)), optimize);
}
lemo::StorageSchema contract_output(const lemo::NativeLogicalPlan &owned, const lemo::NativeFragment &compiled) {
    auto output = lemo::native_intermediate_schema(owned.types);
    for (size_t i = 0; i < output.size(); ++i) output[i].name = compiled.names[i];
    return output;
}
lemo::NativeRangeContract range_contract(lemo::NativeRangeRole role) {
    lemo::NativeRangeContract contract;
    contract.role = role; contract.buckets = 3; contract.data_port = 1;
    contract.keys = {{0, false, false}}; contract.key_type_identity = "duckdb-v2.0.0:BIGINT";
    return contract;
}
lemo::NativeTaskSource range_bounds_source() {
    return {7, "range-bounds", {{71, "lo", {lemo::StorageTypeId::BigInt}, true}, {72, "hi", {lemo::StorageTypeId::BigInt}, true}}};
}

TEST_F(NativeFragmentInputs, SharedFunctionKeepsBindingsAndStatisticsLocalToEachConnection) {
    d::Connection sibling(database_);
    const lemo::NativeFragmentSource other{source_.port, "orders@3", {"label"}, {d::LogicalType::VARCHAR}};
    lemo::register_native_fragment_source(connection_, source_, 8);
    lemo::register_native_fragment_source(sibling, other, 19);
    auto bound = bind_contract(sibling, "SELECT label FROM lemo_fragment_input_1()");
    ASSERT_EQ(bound.types.size(), 1u);
    EXPECT_EQ(bound.types.front(), d::LogicalType::VARCHAR);
    rejects([&] { lemo::register_native_fragment_source(sibling, source_); }, "source identity mismatch");
    rejects([&] { lemo::register_native_fragment_source(sibling, other, 8); }, "row estimate changed");
    EXPECT_NO_THROW(lemo::register_native_fragment_source(sibling, other, 19));
    EXPECT_NO_THROW(lemo::register_native_fragment_source(connection_, source_, 8));
    const auto original = plan();
    ASSERT_EQ(original.types.size(), 1u);
    EXPECT_EQ(original.types.front(), d::LogicalType::BIGINT);
}

TEST_F(NativeFragmentInputs, ExistingForeignSourceFunctionIsRejectedOnEveryRegistration) {
    auto foreign = source_;
    foreign.port = 2;
    connection_.context->RunFunctionInTransaction([&] {
        auto &context = *connection_.context;
        auto &builtin = d::Catalog::GetEntry<d::TableFunctionCatalogEntry>(
            context, d::QualifiedName("system", "main", "duckdb_settings"));
        auto function = *builtin.functions.GetFunctionByArguments(context, {});
        function.SetQualifiedName(d::QualifiedName(d::Identifier(lemo::native_source_function(foreign.port))));
        d::CreateTableFunctionInfo info(function);
        d::Catalog::GetSystemCatalog(context).CreateTableFunction(context, info);
    });
    for (int i = 0; i < 2; ++i)
        rejects([&] { lemo::register_native_fragment_source(connection_, foreign); },
                "native source function registration conflict");
    EXPECT_NO_THROW(lemo::register_native_fragment_source(connection_, source_));
}

TEST_F(NativeFragmentInputs, MinMaxRangeBoundsRolesKeepTypedDomainsAndRejectDifferentAggregates) {
    const auto bounds = range_bounds_source();
    register_offset_sources(connection_, {bounds});
    for (const auto role : {lemo::NativeRangeRole::Bounds, lemo::NativeRangeRole::PartialBounds, lemo::NativeRangeRole::FinalBounds}) {
        auto contract = range_contract(role);
        const bool final = role == lemo::NativeRangeRole::FinalBounds;
        if (final) contract.data_port = 7;
        auto owned = bind_contract(connection_, final ?
            "SELECT min(lo) AS lo,max(hi) AS hi FROM lemo_fragment_input_7()" :
            "SELECT min(k) AS lo,max(k) AS hi FROM lemo_fragment_input_1()");
        const auto compiled = lemo::serialize_native_range_fragment(connection_, owned, contract);
        const auto finalized = lemo::finalize_native_task_fragment(compiled,
            {final ? bounds : task_source()}, contract_output(owned, compiled));
        ASSERT_TRUE(finalized);
        ASSERT_TRUE(finalized->fragment().range);
        EXPECT_TRUE(*finalized->fragment().range == contract);
        EXPECT_EQ(finalized->fragment().partitioning.scope, role == lemo::NativeRangeRole::PartialBounds ?
            lemo::NativePartitionScope::RangePartialBounds : lemo::NativePartitionScope::Single);
        EXPECT_NO_THROW(lemo::restore_native_task_plan(connection_, finalized->fragment()));
    }
    auto swapped = bind_contract(connection_, "SELECT max(k) AS lo,min(k) AS hi FROM lemo_fragment_input_1()");
    const auto contract = range_contract(lemo::NativeRangeRole::Bounds);
    rejects([&] { (void)lemo::serialize_native_range_fragment(connection_, swapped, contract); },
        "native range bounds MIN/MAX direct shared key");
    auto original = bind_contract(connection_, "SELECT min(k) AS lo,max(k) AS hi FROM lemo_fragment_input_1()");
    auto wrong_type = contract; wrong_type.key_type_identity = "duckdb-v2.0.0:DOUBLE";
    rejects([&] { (void)lemo::serialize_native_range_fragment(connection_, original, wrong_type); },
        "native Range computational type identity differs");
}

TEST_F(NativeFragmentInputs, RangeRouteSeparatesNativeBoundsFromStoredBucket) {
    const auto bounds = range_bounds_source(); register_offset_sources(connection_, {bounds});
    auto contract = range_contract(lemo::NativeRangeRole::Route);
    contract.bounds_port = 7; contract.bucket_column = 1;
    auto owned = bind_contract(connection_,
        "SELECT d.k,b.lo,b.hi FROM lemo_fragment_input_1() d CROSS JOIN lemo_fragment_input_7() b", false);
    const auto compiled = lemo::serialize_native_range_fragment(connection_, owned, contract);
    const lemo::StorageSchema storage{{1, "k", {lemo::StorageTypeId::BigInt}, true}, {2, "bucket", {lemo::StorageTypeId::BigInt}, false}};
    const auto finalized = lemo::finalize_native_task_fragment(compiled, {task_source(), bounds}, storage);
    ASSERT_TRUE(finalized);
    EXPECT_EQ(finalized->fragment().partitioning.scope, lemo::NativePartitionScope::RangeRoute);
    EXPECT_EQ(finalized->fragment().output_schema.size(), 2U);
    const auto restored = lemo::restore_native_task_plan(connection_, finalized->fragment());
    ASSERT_EQ(restored.types.size(), 3U);
    EXPECT_EQ(restored.types[1], d::LogicalType::BIGINT);
    EXPECT_EQ(restored.types[2], d::LogicalType::BIGINT);
    auto computed_bounds = bind_contract(connection_,
        "SELECT d.k,b.lo+1 AS lo,b.hi FROM lemo_fragment_input_1() d CROSS JOIN lemo_fragment_input_7() b", false);
    rejects([&] { (void)lemo::serialize_native_range_fragment(connection_, computed_bounds, contract); },
        "native range direct bounds output");
}

TEST_F(NativeFragmentInputs, RangeSortKeepsBucketInternalAndProvesOutputOrdering) {
    const lemo::NativeTaskSource data{10, "range-sorted", {
        {101, "k", {lemo::StorageTypeId::BigInt}, true}, {102, "bucket", {lemo::StorageTypeId::BigInt}, false}}};
    register_offset_sources(connection_, {data});
    auto contract = range_contract(lemo::NativeRangeRole::Sort);
    contract.data_port = 10; contract.bucket_column = 1; contract.output_keys = contract.keys;
    auto owned = bind_contract(connection_,
        "SELECT k FROM (SELECT * FROM lemo_fragment_input_10() ORDER BY k ASC NULLS LAST) q", false);
    const auto compiled = lemo::serialize_native_range_fragment(connection_, owned, contract);
    const auto finalized = lemo::finalize_native_task_fragment(compiled, {data}, contract_output(owned, compiled));
    ASSERT_TRUE(finalized);
    EXPECT_EQ(finalized->fragment().partitioning.scope, lemo::NativePartitionScope::RangeSort);
    EXPECT_EQ(finalized->fragment().output_schema.size(), 1U);
    EXPECT_NO_THROW(lemo::restore_native_task_plan(connection_, finalized->fragment()));
    auto wrong_order = contract; wrong_order.keys[0].descending = true;
    rejects([&] { (void)lemo::serialize_native_range_fragment(connection_, owned, wrong_order); },
        "native range actual sort key/flags");
    auto leaking = bind_contract(connection_, "SELECT * FROM lemo_fragment_input_10() ORDER BY k ASC NULLS LAST");
    rejects([&] { (void)lemo::serialize_native_range_fragment(connection_, leaking, contract); },
        "native range bucket leaked to public output");
}

TEST_F(NativeFragmentInputs, SampledRangeSummaryRolesRetainTypedStateAndBounds) {
    const lemo::NativeTaskSource summaries{9, "sampled-summaries", {
        {91, "sample", {lemo::StorageTypeId::Blob}, true}, {92, "weight", {lemo::StorageTypeId::Double}, true}}};
    register_offset_sources(connection_, {summaries});
    for (const auto role : {lemo::NativeRangeRole::PartialBounds, lemo::NativeRangeRole::FinalBounds}) {
        auto contract = range_contract(role); contract.sampled = true;
        if (role == lemo::NativeRangeRole::FinalBounds) {
            contract.data_port = 9; contract.key_type_identity = "duckdb-v2.0.0:BLOB";
        }
        const auto source = role == lemo::NativeRangeRole::FinalBounds ? summaries : task_source();
        const auto definition = lemo::native_source_definition(source);
        auto owned = lemo::native_sampled_range_plan(connection_, contract, {definition});
        const auto compiled = lemo::serialize_native_range_fragment(connection_, owned, contract);
        const auto finalized = lemo::finalize_native_task_fragment(compiled, {source}, contract_output(owned, compiled));
        ASSERT_TRUE(finalized);
        ASSERT_TRUE(finalized->fragment().range);
        EXPECT_TRUE(*finalized->fragment().range == contract);
        EXPECT_NO_THROW(lemo::restore_native_task_plan(connection_, finalized->fragment()));
        if (role == lemo::NativeRangeRole::FinalBounds) {
            EXPECT_TRUE(finalized->fragment().state_codec);
            const auto &type = finalized->fragment().output_schema[0].type;
            EXPECT_EQ(type.kind, lemo::StorageTypeId::InternalStruct);
            EXPECT_EQ(type.child_names, (std::vector<std::string>{"b1", "b2"}));
        } else {
            EXPECT_EQ(finalized->fragment().output_schema[0].type, lemo::StorageType{lemo::StorageTypeId::Blob});
            EXPECT_EQ(finalized->fragment().output_schema[1].type, lemo::StorageType{lemo::StorageTypeId::Double});
        }
    }
}

TEST_F(NativeFragmentInputs, SampledRangeRejectsForgedCapacityAndInvalidPhaseDimensions) {
    auto contract = range_contract(lemo::NativeRangeRole::PartialBounds); contract.sampled = true;
    const auto source = lemo::native_source_definition(task_source());
    auto owned = lemo::native_sampled_range_plan(connection_, contract, {source});
    bool changed = false;
    const auto mutate = [&](const auto &self, d::LogicalOperator &node) -> void {
        for (auto &expression : node.expressions) if (expression->GetExpressionClass() == d::ExpressionClass::BOUND_AGGREGATE) {
            auto &call = expression->Cast<d::BoundAggregateExpression>();
            if (call.Function().GetName().GetIdentifierName() == "arg_min") {
                call.GetChildrenMutable().at(2) = d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(16));
                changed = true;
            }
        }
        for (auto &child : node.children) self(self, *child);
    };
    mutate(mutate, *owned.root);
    ASSERT_TRUE(changed);
    rejects([&] { (void)lemo::serialize_native_range_fragment(connection_, owned, contract); }, "sampled Range");
    for (unsigned mutation = 0; mutation != 4; ++mutation) {
        auto invalid = contract;
        if (mutation == 0) invalid.sampled = false;
        if (mutation == 1) invalid.buckets = 1;
        if (mutation == 2) invalid.buckets = 4097;
        if (mutation == 3) invalid.keys.clear();
        rejects([&] { (void)lemo::native_sampled_range_plan(connection_, invalid, {source}); }, "sampled Range computation dimensions");
    }
    auto missing = contract; missing.data_port = 99;
    rejects([&] { (void)lemo::native_sampled_range_plan(connection_, missing, {source}); }, "sampled Range source missing");
    auto unsupported = contract; unsupported.role = lemo::NativeRangeRole::Sort;
    rejects([&] { (void)lemo::native_sampled_range_plan(connection_, unsupported, {source}); }, "unsupported sampled Range phase");
}

TEST_F(NativeFragmentInputs, SampledRouteKeepsTypedBoundsSeparateFromStoredBucket) {
    auto bounds_schema = lemo::native_intermediate_schema({lemo::native_range_bounds_type(3), d::LogicalType::BIGINT});
    bounds_schema[0].id = 111; bounds_schema[0].name = "bounds";
    bounds_schema[1].id = 112; bounds_schema[1].name = "candidates"; bounds_schema[1].nullable = false;
    const lemo::NativeTaskSource bounds{11, "sampled-bounds", bounds_schema};
    const auto definitions = register_offset_sources(connection_, {task_source(), bounds});
    auto contract = range_contract(lemo::NativeRangeRole::Route);
    contract.sampled = true; contract.bounds_port = 11; contract.bucket_column = 1;
    auto owned = lemo::native_sampled_range_plan(connection_, contract, definitions);
    const auto compiled = lemo::serialize_native_range_fragment(connection_, owned, contract);
    const lemo::StorageSchema storage{{1, "k", {lemo::StorageTypeId::BigInt}, true}, {2, "bucket", {lemo::StorageTypeId::BigInt}, false}};
    const auto finalized = lemo::finalize_native_task_fragment(compiled, {task_source(), bounds}, storage);
    ASSERT_TRUE(finalized);
    EXPECT_TRUE(finalized->fragment().state_codec);
    EXPECT_EQ(finalized->fragment().output_schema.size(), 2U);
    auto restored = lemo::restore_native_task_plan(connection_, finalized->fragment());
    ASSERT_TRUE(restored.root);
    ASSERT_EQ(restored.types.size(), 3U);
    EXPECT_EQ(restored.types[0], d::LogicalType::BIGINT);
    EXPECT_EQ(restored.types[1], d::LogicalType::BLOB);
    EXPECT_EQ(restored.types[2], lemo::native_range_bounds_type(3));
    // Bucket count is part of the original STRUCT layout, not a free routing
    // hint that can be changed after native compilation.
    auto changed = contract; changed.buckets = 4;
    rejects([&] { (void)lemo::serialize_native_range_fragment(connection_, owned, changed); },
        "sampled Range route bounds schema");
}

TEST_F(NativeFragmentInputs, AggregateStateIdentityRetainsFunctionArgumentsBeforeExecution) {
    auto count = bind_contract(connection_, "SELECT count(k) EXPORT_STATE FROM lemo_fragment_input_1()");
    auto repeated = bind_contract(connection_, "SELECT count(k) EXPORT_STATE FROM lemo_fragment_input_1()");
    auto count_star = bind_contract(connection_, "SELECT count(*) EXPORT_STATE FROM lemo_fragment_input_1()");
    auto average = bind_contract(connection_, "SELECT avg(k) EXPORT_STATE FROM lemo_fragment_input_1()");
    ASSERT_EQ(count.types.size(), 1U);
    ASSERT_EQ(count_star.types.size(), 1U);
    ASSERT_EQ(average.types.size(), 1U);
    ASSERT_TRUE(count.types[0].IsAggregateState());
    ASSERT_TRUE(count_star.types[0].IsAggregateState());
    ASSERT_TRUE(average.types[0].IsAggregateState());
    EXPECT_EQ(lemo::native_state_type_identity(count.types[0]), lemo::native_state_type_identity(repeated.types[0]));
    EXPECT_NE(lemo::native_state_type_identity(count.types[0]), lemo::native_state_type_identity(count_star.types[0]));
    EXPECT_NE(lemo::native_state_type_identity(count.types[0]), lemo::native_state_type_identity(average.types[0]));
    EXPECT_EQ(lemo::native_boundary_storage_type(count.types[0]), lemo::StorageType{lemo::StorageTypeId::BigInt});
    EXPECT_EQ(lemo::native_boundary_vector_type(count.types[0]), d::LogicalType::BIGINT);
    EXPECT_EQ(lemo::native_boundary_vector_type(count_star.types[0]), d::LogicalType::BIGINT);
    const auto compiled = lemo::serialize_native_fragment(connection_, count);
    EXPECT_TRUE(compiled.state_codec);
    rejects([&] { (void)lemo::native_state_type_identity(d::LogicalType::BIGINT); }, "state identity requires an aggregate state");
}

TEST_F(NativeFragmentInputs, BoundaryMetadataVerifiesEveryFileAndFullStateIdentity) {
    auto count = bind_contract(connection_, "SELECT count(k) EXPORT_STATE FROM lemo_fragment_input_1()");
    auto count_star = bind_contract(connection_, "SELECT count(*) EXPORT_STATE FROM lemo_fragment_input_1()");
    const std::vector<d::LogicalType> types{count.types[0], count_star.types[0]};
    const auto metadata = lemo::native_boundary_metadata(types);
    const auto reversed = lemo::native_boundary_metadata({types[1], types[0]});
    const auto narrow = lemo::native_boundary_metadata({types[0]});
    lemo::NativeBoundaryDecoder verified(types, {0, 1}, {metadata, metadata});
    EXPECT_NO_THROW(verified.project({1, 0, 1}));
    rejects([&] { (void)verified.project({2}); }, "native I/O projected column outside layout");
    rejects([&] { lemo::NativeBoundaryDecoder wrong(types, {0, 1}, {metadata, reversed}); }, "native boundary function/type mismatch");
    rejects([&] { lemo::NativeBoundaryDecoder wrong(types, {0, 1}, {narrow}); }, "native boundary metadata width mismatch");
    // Matching scalar storage types do not grant the other COUNT function's
    // state identity, and one valid file cannot authenticate a second file.
    EXPECT_NO_THROW(lemo::NativeBoundaryDecoder(types, {1}, {metadata}));
}

TEST_F(NativeFragmentInputs, BoundaryMetadataRefusesEmptyTrailingAndOutOfLayoutDescriptors) {
    const std::vector<d::LogicalType> types{d::LogicalType::BIGINT};
    const auto metadata = lemo::native_boundary_metadata(types);
    rejects([&] { (void)lemo::native_boundary_metadata({}); }, "native boundary schema width limit");
    rejects([&] { (void)lemo::native_boundary_metadata(std::vector<d::LogicalType>(10001, d::LogicalType::BIGINT)); },
        "native boundary schema width limit");
    rejects([&] { lemo::NativeBoundaryDecoder wrong(types, {0}, {std::string{}}); }, "missing/oversized native boundary metadata");
    rejects([&] { lemo::NativeBoundaryDecoder wrong(types, {0}, {metadata + "trailing"}); }, "trailing native boundary metadata");
    rejects([&] { lemo::NativeBoundaryDecoder wrong(types, {1}, {metadata}); }, "native I/O projected column outside layout");
    EXPECT_NO_THROW(lemo::NativeBoundaryDecoder(types, {0}, {metadata}));
}

d::LogicalAggregate *find_aggregate(d::LogicalOperator &node) {
    if (node.type == d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) return &node.Cast<d::LogicalAggregate>();
    for (auto &child : node.children) if (auto *aggregate = find_aggregate(*child)) return aggregate;
    return nullptr;
}

TEST_F(NativeFragmentInputs, PartialAggregateClassificationRequiresOneCompleteNativeStateGroup) {
    auto owned = bind_contract(connection_, "SELECT k,count(k) EXPORT_STATE FROM lemo_fragment_input_1() GROUP BY k");
    auto *aggregate = find_aggregate(*owned.root); ASSERT_NE(aggregate, nullptr);
    ASSERT_EQ(aggregate->groups.size(), 1U);
    ASSERT_EQ(aggregate->expressions.size(), 1U);
    EXPECT_TRUE(lemo::native_partial_aggregate(*aggregate));
    const auto original_sets = aggregate->grouping_sets;
    aggregate->grouping_sets = {{}, {d::ProjectionIndex(0)}};
    EXPECT_FALSE(lemo::native_partial_aggregate(*aggregate));
    aggregate->grouping_sets = {{}};
    EXPECT_FALSE(lemo::native_partial_aggregate(*aggregate));
    aggregate->grouping_sets = original_sets;
    aggregate->grouping_functions.emplace_back();
    EXPECT_FALSE(lemo::native_partial_aggregate(*aggregate));
    aggregate->grouping_functions.clear();
    auto expressions = std::move(aggregate->expressions);
    aggregate->expressions.clear();
    EXPECT_FALSE(lemo::native_partial_aggregate(*aggregate));
    aggregate->expressions = std::move(expressions);
    auto state = std::move(aggregate->expressions[0]);
    aggregate->expressions[0] = d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1));
    EXPECT_FALSE(lemo::native_partial_aggregate(*aggregate));
    aggregate->expressions[0] = std::move(state);
    EXPECT_TRUE(lemo::native_partial_aggregate(*aggregate));
    auto complete = bind_contract(connection_, "SELECT count(k) FROM lemo_fragment_input_1()");
    auto *complete_aggregate = find_aggregate(*complete.root); ASSERT_NE(complete_aggregate, nullptr);
    EXPECT_FALSE(lemo::native_partial_aggregate(*complete_aggregate));
    auto ordinary = plan();
    EXPECT_FALSE(lemo::native_partial_aggregate(*ordinary.root));
}

TEST_F(NativeFragmentInputs, StateCodecAdmissionIncludesPrivateInputsEvenWithScalarOutput) {
    auto ordinary = plan();
    EXPECT_FALSE(lemo::native_state_fragment(*ordinary.root));
    auto exported = bind_contract(connection_, "SELECT count(k) EXPORT_STATE FROM lemo_fragment_input_1()");
    EXPECT_TRUE(lemo::native_state_fragment(*exported.root));
    const auto type = d::LogicalType::STRUCT({{"nested", d::LogicalType::BIGINT}});
    const lemo::NativeFragmentSource source{12, "private-struct-input", {"value"}, {type}};
    lemo::register_native_fragment_source(connection_, source);
    auto private_input = bind_contract(connection_, "SELECT count(*) FROM lemo_fragment_input_12()");
    ASSERT_EQ(private_input.types.size(), 1U);
    EXPECT_EQ(private_input.types[0], d::LogicalType::BIGINT);
    EXPECT_FALSE(private_input.types[0].IsAggregateState());
    EXPECT_TRUE(lemo::native_state_fragment(*private_input.root));
}

TEST_F(NativeFragmentInputs, PartialMergeClassificationRequiresOriginalStateColumn) {
    auto exported = bind_contract(connection_, "SELECT count(k) EXPORT_STATE FROM lemo_fragment_input_1()");
    ASSERT_EQ(exported.types.size(), 1U);
    ASSERT_TRUE(exported.types[0].IsAggregateState());
    const lemo::NativeFragmentSource source{13, "native-count-state", {"s"}, {exported.types[0]}};
    lemo::register_native_fragment_source(connection_, source);
    auto merged = bind_contract(connection_, "SELECT combine_aggr(s) FROM lemo_fragment_input_13()");
    auto *node = find_aggregate(*merged.root); ASSERT_NE(node, nullptr);
    ASSERT_EQ(node->expressions.size(), 1U);
    ASSERT_EQ(node->expressions[0]->GetExpressionClass(), d::ExpressionClass::BOUND_AGGREGATE);
    auto &aggregate = node->expressions[0]->Cast<d::BoundAggregateExpression>();
    EXPECT_NE(aggregate.StateExportMode(), d::AggregateStateExportMode::STATE_EXPORT);
    EXPECT_EQ(aggregate.Function().GetName().GetIdentifierName(), "combine_aggr");
    ASSERT_TRUE(aggregate.BindInfo());
    ASSERT_EQ(aggregate.GetChildren().size(), 1U);
    ASSERT_EQ(aggregate.GetChildren()[0]->GetExpressionClass(), d::ExpressionClass::BOUND_COLUMN_REF);
    EXPECT_TRUE(lemo::native_partial_aggregate(*node));
    EXPECT_TRUE(lemo::native_state_fragment(*merged.root));
    EXPECT_EQ(lemo::native_state_type_identity(aggregate.GetReturnType()), lemo::native_state_type_identity(exported.types[0]));

    auto &arguments = aggregate.GetChildrenMutable();
    arguments.push_back(arguments[0]->Copy());
    EXPECT_FALSE(lemo::native_partial_aggregate(*node));
    arguments.pop_back();
    auto original = std::move(arguments[0]);
    const auto binding = original->Cast<d::BoundColumnRefExpression>().Binding();
    arguments[0] = d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1));
    EXPECT_FALSE(lemo::native_partial_aggregate(*node));
    arguments[0] = d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT, binding);
    EXPECT_FALSE(lemo::native_partial_aggregate(*node));
    arguments[0] = std::move(original);
    EXPECT_TRUE(lemo::native_partial_aggregate(*node));
}

TEST_F(NativeFragmentInputs, FullOuterNumberingRequiresCanonicalBuiltinAndCompleteInput) {
    auto owned = plan();
    // A separate native operator index; the one-source fixture's bound plan
    // owns its original indexes. No row IDs are generated by C++ test code.
    auto window = d::make_uniq<d::LogicalWindow>(d::TableIndex(100000));
    window->expressions.push_back(lemo::native_full_join_row_number(connection_));
    window->children.push_back(std::move(owned.root)); window->ResolveOperatorTypes();
    owned.root = std::move(window); owned.types = owned.root->types; owned.names = {"k", "row_id"};
    const auto compiled = lemo::serialize_native_full_outer_stage_fragment(connection_, owned, 1);
    auto output = contract_output(owned, compiled); output[1].nullable = false;
    const auto finalized = lemo::finalize_native_task_fragment(compiled, {task_source()}, output);
    ASSERT_TRUE(finalized);
    EXPECT_EQ(finalized->fragment().format_version, 95U);
    EXPECT_EQ(finalized->fragment().partitioning.scope, lemo::NativePartitionScope::Single);
    for (unsigned replay = 0; replay != 2; ++replay) {
        auto restored = lemo::restore_native_task_plan(connection_, finalized->fragment());
        ASSERT_TRUE(restored.root);
        EXPECT_EQ(restored.types, owned.types);
    }
    d::DuckDB receiver(nullptr); d::Connection fresh(receiver);
    EXPECT_NO_THROW(lemo::restore_native_task_plan(fresh, finalized->fragment()));
    rejects([&] { (void)lemo::serialize_native_full_outer_stage_fragment(connection_, owned, 2); },
        "Full BNLJ phase has mixed native capabilities");
    auto &numbering = owned.root->expressions[0]->Cast<d::BoundWindowExpression>();
    numbering.WindowEndMutable() = d::WindowBoundary::UNBOUNDED_FOLLOWING;
    rejects([&] { (void)lemo::serialize_native_full_outer_stage_fragment(connection_, owned, 1); }, "Full BNLJ numbering changed");
}

TEST_F(NativeFragmentInputs, FullOuterMatchSetRequiresActualIdentityFilterAndSingleGroup) {
    auto owned = plan();
    const auto binding = owned.root->GetColumnBindings().at(0);
    auto identity = d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT, binding);
    auto predicate = d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_IS_NOT_NULL, d::LogicalType::BOOLEAN);
    predicate->GetChildrenMutable().push_back(identity->Copy());
    auto filter = d::make_uniq<d::LogicalFilter>(std::move(predicate));
    filter->children.push_back(std::move(owned.root));
    auto matches = d::make_uniq<d::LogicalAggregate>(d::TableIndex(100001), d::TableIndex(100002),
        d::vector<d::unique_ptr<d::Expression>>{});
    matches->groups.push_back(std::move(identity));
    matches->grouping_sets.push_back({d::ProjectionIndex(0)});
    matches->children.push_back(std::move(filter)); matches->ResolveOperatorTypes();
    owned.root = std::move(matches); owned.types = owned.root->types; owned.names = {"k"};
    const auto compiled = lemo::serialize_native_full_outer_stage_fragment(connection_, owned, 2);
    auto output = contract_output(owned, compiled); output[0].nullable = false;
    const auto finalized = lemo::finalize_native_task_fragment(compiled, {task_source()}, output);
    ASSERT_TRUE(finalized);
    EXPECT_EQ(finalized->fragment().format_version, 96U);
    EXPECT_EQ(finalized->fragment().partitioning.scope, lemo::NativePartitionScope::Single);
    EXPECT_NO_THROW(lemo::restore_native_task_plan(connection_, finalized->fragment()));
    rejects([&] { (void)lemo::serialize_native_full_outer_stage_fragment(connection_, owned, 1); },
        "Full BNLJ phase has mixed native capabilities");
    rejects([&] { (void)lemo::serialize_native_full_outer_stage_fragment(connection_, owned, 0); }, "unknown Full BNLJ phase");
    auto input_filter = std::move(owned.root->children[0]);
    owned.root->children[0] = std::move(input_filter->children[0]);
    rejects([&] { (void)lemo::serialize_native_full_outer_stage_fragment(connection_, owned, 2); },
        "Full BNLJ match set requires NULL-marker removal");
}

lemo::NativeLogicalPlan expand_metadata(d::Connection &connection) {
    auto owned = bind_contract(connection, "SELECT k FROM lemo_fragment_input_1()");
    const auto input_binding = owned.root->GetColumnBindings().at(0);
    d::vector<d::unique_ptr<d::Expression>> rows;
    for (bool null_value : {false, true}) {
        d::vector<d::unique_ptr<d::Expression>> fields;
        if (null_value) fields.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value(d::LogicalType::BIGINT)));
        else fields.push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT, input_binding));
        rows.push_back(lemo::bind_native_struct(connection, {"a"}, std::move(fields)));
    }
    auto list = lemo::bind_native_scalar(connection, "main", "list_value", std::move(rows));
    const auto row_type = d::ListType::GetChildType(list->GetReturnType());
    auto generated = d::make_uniq<d::BoundUnnestExpression>(row_type); generated->ChildMutable() = std::move(list);
    auto unnest = d::make_uniq<d::LogicalUnnest>(d::TableIndex(100010));
    unnest->expressions.push_back(std::move(generated)); unnest->children.push_back(std::move(owned.root));
    d::vector<d::unique_ptr<d::Expression>> args;
    args.push_back(d::make_uniq<d::BoundColumnRefExpression>(row_type, d::ColumnBinding(d::TableIndex(100010), d::ProjectionIndex(0))));
    args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1)));
    d::vector<d::unique_ptr<d::Expression>> extracted;
    extracted.push_back(lemo::bind_native_scalar(connection, "main", "struct_extract_at", std::move(args)));
    auto projection = d::make_uniq<d::LogicalProjection>(d::TableIndex(100011), std::move(extracted));
    projection->children.push_back(std::move(unnest)); projection->ResolveOperatorTypes();
    d::vector<d::unique_ptr<d::Expression>> sealed;
    sealed.push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT, projection->GetColumnBindings().at(0)));
    auto root = d::make_uniq<d::LogicalProjection>(d::TableIndex(100012), std::move(sealed));
    root->children.push_back(std::move(projection)); root->ResolveOperatorTypes();
    owned.root = std::move(root); owned.types = owned.root->types; owned.names = {"expanded"};
    return owned;
}

TEST_F(NativeFragmentInputs, ExpandRequiresSealedOrdinalsAndActualPrivateBuiltinBindings) {
    // Original native struct/list/extract bindings and native UNNEST form the
    // plan. The fixture neither emits expanded rows nor evaluates expressions.
    auto owned = expand_metadata(connection_);
    const auto compiled = lemo::serialize_native_expand_fragment(connection_, owned);
    const auto finalized = lemo::finalize_native_task_fragment(compiled, {task_source()}, contract_output(owned, compiled));
    ASSERT_TRUE(finalized);
    EXPECT_EQ(finalized->fragment().format_version, 82U);
    EXPECT_EQ(finalized->fragment().partitioning.scope, lemo::NativePartitionScope::RowLocal);
    const auto restored = lemo::restore_native_task_plan(connection_, finalized->fragment());
    EXPECT_EQ(restored.types, owned.types);
    auto original = std::move(owned.root->expressions[0]);
    owned.root->expressions[0] = d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(7));
    rejects([&] { (void)lemo::serialize_native_expand_fragment(connection_, owned); },
        "Expand sealed output changed its ordinal/type");
    owned.root->expressions[0] = std::move(original);
    auto &extract = owned.root->children[0]->expressions[0]->Cast<d::BoundFunctionExpression>();
    auto ordinal = std::move(extract.GetChildrenMutable()[1]);
    extract.GetChildrenMutable()[1] = d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(2));
    rejects([&] { (void)lemo::serialize_native_expand_fragment(connection_, owned); },
        "Expand output field ordinal/type differs");
    extract.GetChildrenMutable()[1] = std::move(ordinal);
    EXPECT_NO_THROW(lemo::serialize_native_expand_fragment(connection_, owned));
}

lemo::NativeLogicalPlan replicate_metadata(d::Connection &connection) {
    auto owned = bind_contract(connection, "SELECT k FROM lemo_fragment_input_1()");
    const auto binding = owned.root->GetColumnBindings().at(0);
    connection.context->RunFunctionInTransaction([&] {
        auto &entry = d::Catalog::GetEntry<d::TableFunctionCatalogEntry>(*connection.context,
            d::QualifiedName("system", "main", "range"));
        auto function = entry.functions.GetFunctionByArguments(*connection.context,
            d::vector<d::LogicalType>(3, d::LogicalType::BIGINT));
        d::vector<d::unique_ptr<d::Expression>> parameters;
        parameters.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(0)));
        parameters.push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT, binding));
        parameters.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1)));
        parameters.push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT, binding));
        auto seed = d::make_uniq<d::LogicalProjection>(d::TableIndex(100019), std::move(parameters));
        seed->children.push_back(std::move(owned.root));
        auto range = d::make_uniq<d::LogicalGet>(d::TableIndex(100020), d::BoundTableFunction(function), nullptr,
            d::vector<d::LogicalType>{d::LogicalType::BIGINT}, d::vector<d::Identifier>{d::Identifier("ordinal")});
        range->AddColumnId(0); range->input_table_types = d::vector<d::LogicalType>(3, d::LogicalType::BIGINT);
        range->projected_input = {3}; range->children.push_back(std::move(seed)); range->ResolveOperatorTypes();
        d::vector<d::unique_ptr<d::Expression>> payload;
        payload.push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT, range->GetColumnBindings().at(1)));
        auto projected = d::make_uniq<d::LogicalProjection>(d::TableIndex(100021), std::move(payload));
        projected->children.push_back(std::move(range)); projected->ResolveOperatorTypes();
        d::vector<d::unique_ptr<d::Expression>> sealed;
        sealed.push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT, projected->GetColumnBindings().at(0)));
        auto root = d::make_uniq<d::LogicalProjection>(d::TableIndex(100022), std::move(sealed));
        root->children.push_back(std::move(projected)); root->ResolveOperatorTypes();
        owned.root = std::move(root); owned.types = owned.root->types; owned.names = {"payload"};
    });
    return owned;
}

TEST_F(NativeFragmentInputs, ReplicationRequiresNativeRangeEndpointsAndCapturedPayload) {
    // This is a native streaming-range plan, not a C++ repetition loop.
    auto owned = replicate_metadata(connection_);
    const auto compiled = lemo::serialize_native_replicate_rows_fragment(connection_, owned);
    const auto finalized = lemo::finalize_native_task_fragment(compiled, {task_source()}, contract_output(owned, compiled));
    ASSERT_TRUE(finalized);
    EXPECT_EQ(finalized->fragment().format_version, 94U);
    EXPECT_EQ(finalized->fragment().partitioning.scope, lemo::NativePartitionScope::RowLocal);
    EXPECT_NO_THROW(lemo::restore_native_task_plan(connection_, finalized->fragment()));
    auto &seed = *owned.root->children[0]->children[0]->children[0];
    ASSERT_EQ(seed.type, d::LogicalOperatorType::LOGICAL_PROJECTION);
    ASSERT_EQ(seed.expressions.size(), 4U);
    auto start = std::move(seed.expressions[0]);
    seed.expressions[0] = d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1));
    rejects([&] { (void)lemo::serialize_native_replicate_rows_fragment(connection_, owned); },
        "ReplicateRows range endpoint differs");
    seed.expressions[0] = std::move(start);
    auto payload = std::move(seed.expressions[3]);
    seed.expressions[3] = d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(7));
    rejects([&] { (void)lemo::serialize_native_replicate_rows_fragment(connection_, owned); },
        "ReplicateRows requires captured input columns");
    seed.expressions[3] = std::move(payload);
    EXPECT_NO_THROW(lemo::serialize_native_replicate_rows_fragment(connection_, owned));
}

TEST_F(NativeFragmentInputs, MergeTargetIdentityRequiresNativeFormulaAndTruePresence) {
    auto owned = plan();
    const auto input = owned.root->GetColumnBindings().at(0);
    auto window = d::make_uniq<d::LogicalWindow>(d::TableIndex(100030));
    window->expressions.push_back(lemo::native_full_join_row_number(connection_));
    window->children.push_back(std::move(owned.root)); window->ResolveOperatorTypes();
    d::vector<d::unique_ptr<d::Expression>> fields;
    fields.push_back(lemo::bind_merge_target_row_id(connection_,
        d::ColumnBinding(d::TableIndex(100030), d::ProjectionIndex(0))));
    fields.push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT, input));
    fields.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(true)));
    auto project = d::make_uniq<d::LogicalProjection>(d::TableIndex(100031), std::move(fields));
    project->children.push_back(std::move(window)); project->ResolveOperatorTypes();
    d::vector<d::unique_ptr<d::Expression>> sealed;
    const auto bindings = project->GetColumnBindings();
    for (size_t i = 0; i < bindings.size(); ++i)
        sealed.push_back(d::make_uniq<d::BoundColumnRefExpression>(project->types[i], bindings[i]));
    auto root = d::make_uniq<d::LogicalProjection>(d::TableIndex(100032), std::move(sealed));
    root->children.push_back(std::move(project)); root->ResolveOperatorTypes();
    owned.root = std::move(root); owned.types = owned.root->types; owned.names = {"target_id", "k", "present"};
    // Actual native bindings only: no IDs or target rows are produced here.
    const auto compiled = lemo::serialize_native_merge_target_id_fragment(connection_, owned);
    EXPECT_TRUE(compiled.merge_target_id);
    ASSERT_TRUE(compiled.partitioning);
    EXPECT_EQ(compiled.partitioning->scope, lemo::NativePartitionScope::RowLocal);
    auto &projected = *owned.root->children[0];
    auto formula = std::move(projected.expressions[0]);
    projected.expressions[0] = d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(7));
    rejects([&] { (void)lemo::serialize_native_merge_target_id_fragment(connection_, owned); },
        "MERGE target ID formula changed");
    projected.expressions[0] = std::move(formula);
    projected.expressions[2] = d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(false));
    rejects([&] { (void)lemo::serialize_native_merge_target_id_fragment(connection_, owned); },
        "MERGE target presence is not true");
    projected.expressions[2] = d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(true));
    auto ordinal = std::move(owned.root->expressions[0]);
    owned.root->expressions[0] = d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT, bindings[1]);
    rejects([&] { (void)lemo::serialize_native_merge_target_id_fragment(connection_, owned); },
        "MERGE target ID output ordinal changed");
    owned.root->expressions[0] = std::move(ordinal);
    EXPECT_NO_THROW(lemo::serialize_native_merge_target_id_fragment(connection_, owned));
}


TEST_F(NativeFragmentInputs, MergeActionsRequireConsistentPresenceAndEmptyDiscard) {
    auto owned = expand_metadata(connection_);
    auto &generated = owned.root->children[0]->children[0]->expressions[0]->Cast<d::BoundUnnestExpression>();
    const auto row_type = generated.GetReturnType();
    auto rows = std::move(generated.ChildMutable());
    const auto empty = [&] { return d::make_uniq<d::BoundConstantExpression>(
        d::Value::LIST(row_type, d::vector<d::Value>{})); };
    const auto present = [] { return d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(true)); };
    // Match the caller's nested source/target presence CASE and ordered action
    // group with an empty default, retaining the native list/struct bindings.
    auto group = d::make_uniq<d::BoundCaseExpression>(present(), std::move(rows), empty());
    auto with_source = d::make_uniq<d::BoundCaseExpression>(present(), std::move(group), empty());
    auto without_source = d::make_uniq<d::BoundCaseExpression>(present(), empty(), empty());
    generated.ChildMutable() = d::make_uniq<d::BoundCaseExpression>(present(),
        std::move(with_source), std::move(without_source));
    const auto compiled = lemo::serialize_native_merge_rows_fragment(connection_, owned);
    EXPECT_TRUE(compiled.merge_rows);
    ASSERT_TRUE(compiled.partitioning);
    EXPECT_EQ(compiled.partitioning->scope, lemo::NativePartitionScope::RowLocal);
    auto &source = generated.ChildMutable()->Cast<d::BoundCaseExpression>();
    auto &without = source.ElseMutable()->Cast<d::BoundCaseExpression>();
    without.CaseChecksMutable()[0].when_expr =
        d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(false));
    rejects([&] { (void)lemo::serialize_native_merge_rows_fragment(connection_, owned); },
        "MERGE branches disagree on target presence");
    without.CaseChecksMutable()[0].when_expr = present();
    without.ElseMutable() = d::make_uniq<d::BoundConstantExpression>(
        d::Value::LIST(row_type, d::vector<d::Value>{d::Value::STRUCT({{"a", d::Value::BIGINT(7)}})}));
    rejects([&] { (void)lemo::serialize_native_merge_rows_fragment(connection_, owned); },
        "MERGE discard must produce an empty list");
    without.ElseMutable() = empty();
    EXPECT_NO_THROW(lemo::serialize_native_merge_rows_fragment(connection_, owned));
}


TEST_F(NativeFragmentInputs, MergeCardinalityRequiresMatchedWholeGroupCountAndExactGuard) {
    auto owned = expand_metadata(connection_);
    auto &unnest = *owned.root->children[0]->children[0];
    auto &generated = unnest.expressions[0]->Cast<d::BoundUnnestExpression>();
    const auto row_type = generated.GetReturnType();
    const auto empty = [&] { return d::make_uniq<d::BoundConstantExpression>(
        d::Value::LIST(row_type, d::vector<d::Value>{})); };
    const auto present = [] { return d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(true)); };
    auto group = d::make_uniq<d::BoundCaseExpression>(present(), std::move(generated.ChildMutable()), empty());
    auto with_source = d::make_uniq<d::BoundCaseExpression>(present(), std::move(group), empty());
    auto without_source = d::make_uniq<d::BoundCaseExpression>(present(), empty(), empty());
    generated.ChildMutable() = d::make_uniq<d::BoundCaseExpression>(present(), std::move(with_source), std::move(without_source));
    auto matched = d::make_uniq<d::BoundConjunctionExpression>(d::ExpressionType::CONJUNCTION_AND, present(), present());
    const auto row_id = unnest.children[0]->GetColumnBindings().at(0);
    auto count = lemo::bind_native_aggregate(connection_, "main", "count_star", {});
    auto window_count = d::make_uniq<d::BoundWindowExpression>(count->GetReturnType(),
        d::make_uniq<d::BoundAggregateFunction>(count->Function()), nullptr, std::move(count->BindInfoMutable()));
    window_count->FilterMutable() = matched->Copy();
    window_count->PartitionsMutable().push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT, row_id));
    window_count->WindowStartMutable() = d::WindowBoundary::UNBOUNDED_PRECEDING;
    window_count->WindowEndMutable() = d::WindowBoundary::UNBOUNDED_FOLLOWING;
    auto window = d::make_uniq<d::LogicalWindow>(d::TableIndex(100040));
    window->expressions.push_back(std::move(window_count)); window->children.push_back(std::move(unnest.children[0]));
    window->ResolveOperatorTypes();
    auto duplicate = d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_GREATERTHAN,
        d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,
            d::ColumnBinding(d::TableIndex(100040), d::ProjectionIndex(0))),
        d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1)));
    auto invalid = d::make_uniq<d::BoundConjunctionExpression>(d::ExpressionType::CONJUNCTION_AND,
        std::move(matched), std::move(duplicate));
    auto error = lemo::bind_native_error(connection_, d::make_uniq<d::BoundConstantExpression>(
        d::Value("MERGE_CARDINALITY_VIOLATION: multiple source rows matched the same target row")));
    auto guard = d::make_uniq<d::BoundCaseExpression>(std::move(invalid),
        lemo::bind_native_cast(connection_, std::move(error), d::LogicalType::BOOLEAN), present());
    auto filter = d::make_uniq<d::LogicalFilter>(std::move(guard));
    filter->children.push_back(std::move(window)); filter->ResolveOperatorTypes();
    unnest.children[0] = std::move(filter); owned.root->ResolveOperatorTypes();
    // Build only the caller's native metadata. No match counts are evaluated.
    const auto compiled = lemo::serialize_native_merge_rows_fragment(connection_, owned);
    EXPECT_TRUE(compiled.merge_rows);
    ASSERT_TRUE(compiled.partitioning);
    EXPECT_EQ(compiled.partitioning->scope, lemo::NativePartitionScope::HashWindow);
    ASSERT_EQ(compiled.partitioning->keys.size(), 1U);
    auto &checked_filter = *unnest.children[0];
    auto &counted = checked_filter.children[0]->expressions[0]->Cast<d::BoundWindowExpression>();
    counted.WindowEndMutable() = d::WindowBoundary::CURRENT_ROW_ROWS;
    rejects([&] { (void)lemo::serialize_native_merge_rows_fragment(connection_, owned); },
        "MERGE cardinality requires the original whole-group count of matched rows");
    counted.WindowEndMutable() = d::WindowBoundary::UNBOUNDED_FOLLOWING;
    auto original_filter = std::move(checked_filter.expressions[0]);
    checked_filter.expressions[0] = present();
    rejects([&] { (void)lemo::serialize_native_merge_rows_fragment(connection_, owned); },
        "MERGE cardinality filter differs from its matched-row guard");
    checked_filter.expressions[0] = std::move(original_filter);
    EXPECT_NO_THROW(lemo::serialize_native_merge_rows_fragment(connection_, owned));
}

}

int main(int argc,char **argv) {
    lemo::test::initialize_googletest(argc,argv);
    return RUN_ALL_TESTS();
}
