#include "gtest_runner.hpp"
#include "lemo/native_planning/catalyst_local_relation_sql.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/duckdb/local_relation_data.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
namespace d = duckdb;
template<class T, class... Args> auto make(Args&&... args) {
    auto access = CurrentAccess::get();
    return NodeFactory<T>::make(access, std::forward<Args>(args)...);
}
template<class T, class U> auto as(PlanningBorrow<U> value) {
    auto access = CurrentAccess::get();
    return access.cast<const T>(value);
}

void check(bool v, const char *message) { if (!v) throw std::runtime_error(message); }
template<class F> void rejects(F f) {
    try { f(); } catch (const std::invalid_argument &) { return; }
    throw std::runtime_error("expected LocalRelation contract rejection");
}
PlanningBorrow<const LocalRelationData> data(lemo::NativePlanningConnection owner, const std::string &sql) {
    auto result = owner.get()->Query(sql);
    if (result->HasError()) throw std::runtime_error(result->GetError());
    std::vector<d::unique_ptr<d::DataChunk>> batches;
    std::vector<std::reference_wrapper<d::DataChunk>> refs;
    while (auto chunk = result->Fetch()) batches.push_back(std::move(chunk));
    for (auto &batch : batches) refs.emplace_back(*batch);
    return lemo::catalyst_local_relation_data(std::make_shared<lemo::NativeLocalRelationData>(owner, result->GetTypes(), refs));
}
class ForeignData final : public LocalRelationData {
    struct GCArgs {};
    friend struct lemo::catalyst::NodeFactory<ForeignData>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {}; }
public:
    ForeignData(PlanningOwnerAccess &access, GCArgs &&) noexcept : LocalRelationData(access) {}
    uint64_t row_count() const override { return 1; }
    const d::vector<d::LogicalType> &types() const override { static const d::vector<d::LogicalType> types{d::LogicalType::INTEGER}; return types; }
    bool equals(const LocalRelationData &other) const override { return this == &other; }
};
void relation_contracts() {
    auto metadata = MetadataBuilder().put("origin", std::string("fixture")).build();
    auto attr = make<AttributeReference>("a", d::LogicalType::INTEGER, false, metadata,
                                                   ExprId::new_expr_id(), std::vector<std::string>{"t"});
    auto empty = make<LocalRelation>(LogicalPlan::Attributes{attr});
    check(empty->resolved() && empty->max_rows() == 0 && empty->max_rows_per_partition() == 0,
          "empty resolved leaf and total/per-partition bounds");
    check(empty->output().at(0) == attr && empty->produced_attributes().contains(*attr) &&
          empty->references().empty() && empty->missing_input().empty(), "leaf outputs are produced, not missing inputs");
    check(empty->expressions().size() == 1 && empty->has_own_pattern(TreePattern::LOCAL_RELATION),
          "source product output participates in expression traversal");
    check(empty->arg_string(10).find("<empty>") != std::string::npos, "empty relation diagnostic marker");
    rejects([&] { (void)make<LocalRelation>(LogicalPlan::Attributes{UnresolvedAttribute::quoted("a")}); });
    rejects([&] { (void)make<LocalRelation>(LogicalPlan::Attributes{AttributePtr{}}); });
    auto access = CurrentAccess::get();
    auto schema_copy = LocalRelation::from_schema(access, PlanSchema{{StructField{"a", d::LogicalType::INTEGER, false, metadata}}});
    check(schema_copy->output()[0]->name() == "a" && !schema_copy->output()[0]->nullable() &&
          schema_copy->output()[0]->metadata() == metadata && schema_copy->output()[0]->expr_id() != attr->expr_id(),
          "schema-to-attribute adapter retains annotations and allocates identity");
    auto db = std::make_shared<d::DuckDB>(nullptr);
    auto owner = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(*db));
    auto values = data(owner, "VALUES (7::INTEGER), (NULL::INTEGER), (7::INTEGER)");
    auto relation = make<LocalRelation>(LogicalPlan::Attributes{attr}, values);
    check(relation->max_rows() == 3 && relation->arg_string(10).find("<empty>") == std::string::npos,
          "nonempty native data count and diagnostic");
    const MultiInstanceRelation &multi = *relation;
    auto fresh = as<LocalRelation>(multi.new_instance());
    check(fresh && fresh->data() == relation->data() && fresh->output()[0]->expr_id() != attr->expr_id(),
          "newInstance shares native storage and issues new ExprId");
    check(fresh->output()[0]->name() == attr->name() && fresh->output()[0]->metadata() == metadata &&
          fresh->output()[0]->qualifier() == attr->qualifier() && !fresh->output()[0]->nullable(), "newInstance field properties");
    check(!relation->fast_equals(*fresh) && relation->same_result(*fresh), "canonicalization removes relation field identities");
    auto self_join = make<Join>(relation, relation, make<Inner>());
    auto fresh_join = make<Join>(relation, fresh, make<Inner>());
    check(!self_join->duplicate_resolved() && fresh_join->duplicate_resolved(), "newInstance closes self-join output identity");
    auto equal_data = make<LocalRelation>(LogicalPlan::Attributes{attr}, data(owner, "VALUES (7::INTEGER), (NULL::INTEGER), (7::INTEGER)"));
    auto different = make<LocalRelation>(LogicalPlan::Attributes{attr}, data(owner, "VALUES (8::INTEGER), (NULL::INTEGER), (7::INTEGER)"));
    check(relation->hash_code() == different->hash_code() && !relation->fast_equals(*different), "data hash collisions use real native equality");
    check(relation->fast_equals(*equal_data) && relation->hash_code() == equal_data->hash_code(), "equal separately allocated data descriptors");
    auto explicit_empty = make<LocalRelation>(LogicalPlan::Attributes{attr}, data(owner, "SELECT 7::INTEGER WHERE false"));
    check(empty->fast_equals(*explicit_empty) && empty->hash_code() == explicit_empty->hash_code(), "default and typed native empty data equivalent");
    auto clone = as<LocalRelation>(relation->clone());
    check(clone && clone != relation && clone->data() == values && clone->fast_equals(*relation), "tree clone shares immutable native values");
    auto renamed = as<LocalRelation>(relation->map_expressions([](const Expression::Ptr &e) {
        return as<Attribute>(e)->with_name("renamed");
    }));
    check(renamed && renamed->data() == values && renamed->output()[0]->expr_id() == attr->expr_id(), "output expression copy preserves data and identity");
    rejects([&] { (void)make<LocalRelation>(LogicalPlan::Attributes{}, values); });
    rejects([&] { (void)make<LocalRelation>(LogicalPlan::Attributes{attr->with_data_type(d::LogicalType::BIGINT)}, values); });
    auto streaming = make<LocalRelation>(LogicalPlan::Attributes{attr}, values, true);
    check(streaming->is_streaming() && !relation->is_streaming() &&
          as<LocalRelation>(streaming->new_instance())->is_streaming(), "source streaming marker metadata retained");
}
void complete_diagnostics_and_sql() {
    LogicalPlan::Attributes wide;
    for (int i = 0; i < 27; ++i) wide.push_back(make<AttributeReference>("local_" + std::to_string(i), d::LogicalType::INTEGER));
    const auto description = make<LocalRelation>(wide);
    check(description->as_code().find("local_26") != std::string::npos && description->to_json().find("local_26") != std::string::npos &&
        description->to_json().find("\"output\"") != std::string::npos && description->to_json().find("\"data\"") != std::string::npos &&
        description->to_json().find("\"isStreaming\"") != std::string::npos && description->to_json().find("\"stream\"") != std::string::npos,
        "LocalRelation code/JSON retain all output attributes and four Product fields with opaque native row metadata");
    rejects([&] { lemo::local_relation_to_sql(*description, "empty"); });
    d::DuckDB database(nullptr);
    const auto owner = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
    const auto source = data(owner, "VALUES (7::SMALLINT, 'O''Reilly'::VARCHAR), (NULL::SMALLINT, 'second'::VARCHAR), (7::SMALLINT, 'O''Reilly'::VARCHAR)");
    const auto columns = LogicalPlan::Attributes{make<AttributeReference>("i", d::LogicalType::SMALLINT), make<AttributeReference>("s", d::LogicalType::VARCHAR)};
    const auto relation = make<LocalRelation>(columns, source);
    const auto sql = lemo::local_relation_to_sql(*relation, "inline_values");
    check(sql.find(" AS inline_values(i,s)") != std::string::npos && sql.find("O''Reilly") != std::string::npos &&
        source->equals(*data(owner, "SELECT * FROM (" + sql + ')')), "source VALUES/alias/column-name shape preserves ordered NULL/duplicates and narrow type using native literal formatting");
    const auto sliced = make<LocalRelation>(columns, source->slice(1, 2));
    check(sliced->data()->equals(*data(owner, "SELECT * FROM (" + lemo::local_relation_to_sql(*sliced, "sliced") + ')')),
        "SQL diagnostic consumes exact native slice rather than original backing rows");
    const auto nested = data(owner, "SELECT {'a': [1, NULL, 3], 'b': 'O''Reilly'} s, MAP(['k'], [NULL::INTEGER]) m, 12.30::DECIMAL(9,2) d");
    const auto nested_output = LogicalPlan::Attributes{make<AttributeReference>("s", nested->types()[0]), make<AttributeReference>("m", nested->types()[1]), make<AttributeReference>("d", nested->types()[2])};
    const auto nested_relation = make<LocalRelation>(nested_output, nested);
    check(nested->equals(*data(owner, "SELECT * FROM (" + lemo::local_relation_to_sql(*nested_relation, "nested") + ')')),
        "DuckDB owns nested/NULL/decimal literal rendering and exact round-trip values/types");
    check(relation->as_code() == relation->clone()->as_code(), "complete LocalRelation code is stable across clone");
    const auto foreign = make<LocalRelation>(LogicalPlan::Attributes{make<AttributeReference>("foreign", d::LogicalType::INTEGER)}, make<ForeignData>());
    rejects([&] { lemo::local_relation_to_sql(*foreign, "foreign"); });
}

void statistics() {
    auto attr = make<AttributeReference>("i", d::LogicalType::INTEGER);
    check(EstimationUtils::get_size_per_row({attr}) == 12, "source row header plus native integer width");
    auto string = make<AttributeReference>("s", d::LogicalType::VARCHAR);
    ColumnStat column; column.avg_len = 7;
    check(EstimationUtils::get_size_per_row({string}, AttributeMap<ColumnStat>({{string, column}})) ==
          BigInt(8 + 7 + d::GetTypeIdSize(d::PhysicalType::VARCHAR)), "average length uses native descriptor overhead");
    auto empty = make<LocalRelation>(LogicalPlan::Attributes{attr});
    check(empty->compute_stats({}).size_in_bytes == 0 && empty->compute_stats({}).row_count == BigInt(0),
          "empty local relation statistics retain zero bytes and known zero rows");
    d::DuckDB db(nullptr); auto owner = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(db));
    auto relation = make<LocalRelation>(LogicalPlan::Attributes{attr}, data(owner, "VALUES (1), (2), (3), (4), (5), (6)"));
    StatisticsOptions testing; testing.testing = true;
    auto first = relation->stats(testing);
    check(first.size_in_bytes == 72 && !first.row_count, "source testing default suppresses LocalRelation rowCount");
    testing.local_relation_row_count_in_tests = true;
    check(!relation->stats(testing).row_count, "first-success stats cache retains configuration snapshot");
    relation->invalidate_stats_cache();
    check(relation->stats(testing).row_count == BigInt(6), "SPARK-43383 explicit test row-count setting");
    relation->invalidate_stats_cache();
    StatisticsOptions cbo; cbo.cbo_enabled = true;
    check(relation->stats(cbo).size_in_bytes == 72 && relation->stats(cbo).row_count == BigInt(6),
          "both default visitor modes dispatch to LocalRelation computeStats");
    auto fresh = as<LocalRelation>(relation->new_instance());
    check(!fresh->compute_stats(StatisticsOptions{false, true, false}).row_count,
          "new instance has independent stats computation");
}
} // namespace

TEST(CatalystLocalRelation, RelationContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        relation_contracts();
    });
    host.close();
}

TEST(CatalystLocalRelation, CompleteDiagnosticsAndSql) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        complete_diagnostics_and_sql();
    });
    host.close();
}

TEST(CatalystLocalRelation, Statistics) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        statistics();
    });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
