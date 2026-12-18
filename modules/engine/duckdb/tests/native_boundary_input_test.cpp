#include "gtest_runner.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "lemo/spark_task/input.hpp"
#include "lemo/spark_task/aggregate.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/native_planning/state.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/duckdb/types.hpp"
#include "lemo/executor/native_plan.hpp"
#include "lemo/execution/aggregate/sort_aggregate_exec.hpp"
#include "lemo/execution/spark_strategies.hpp"
#include "lemo/execution/spark_planner_backend.hpp"
#include "lemo/rdd/dynamic_variable.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/parallel/async_result.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <algorithm>
#include <iostream>

namespace {
using namespace lemo;
namespace c = catalyst;
namespace d = duckdb;
namespace a = execution::aggregate;
namespace e = execution;
template<class T,class... Args> e::PlanningBorrow<const T> make(Args &&...args) {
    auto access=e::CurrentAccess::get();return c::NodeFactory<T>::make(access,std::forward<Args>(args)...);
}
using Attributes = execution::SparkPlan::Attributes;
using Batches = std::vector<std::shared_ptr<d::DataChunk>>;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &message) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(message) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("missing boundary input refusal: " + message);
}
auto attribute(const char *name, const d::LogicalType &type) {
    return make<c::AttributeReference>(name, type);
}
// Same source-selected SortAggregate constructor as the original local
// callback. The recorded phases are actual managed nodes with traced edges.
class AggregateBackend final : public e::SparkPlannerBackend {
    friend struct c::NodeFactory<AggregateBackend>;
    using Stored=std::vector<cppgc::Member<const a::SortAggregateExec>>;
    using GCArgs=std::tuple<Stored>;
    static GCArgs prepare(e::PlanningOwnerAccess &){return {};}
public:
    AggregateBackend(e::PlanningOwnerAccess &access,GCArgs &&args) noexcept:SparkPlannerBackend(access),fields_(std::move(args)){}
    e::SparkPlan::Ptr make_aggregate(a::AggregateExecRequest request) const override {
        auto access=e::CurrentAccess::get();
        auto result=c::NodeFactory<a::SortAggregateExec>::make(access,request.required_child_distribution_expressions,
            request.is_streaming,request.num_shuffle_partitions,request.grouping_expressions,
            request.aggregate_expressions,request.aggregate_attributes,request.initial_input_buffer_offset,
            request.result_expressions,request.child);
        fields_.get<0>().push_back(access.member(result));
        return result;
    }
    a::AggregateExecRequest last_request() const {
        auto access=e::CurrentAccess::get();
        const auto node=access.local(fields_.get<0>().back());
        return {node->required_child_distribution_expressions(),node->is_streaming(),node->num_shuffle_partitions(),
            node->grouping_expressions(),node->aggregate_expressions(),node->aggregate_attributes(),
            node->initial_input_buffer_offset(),node->result_expressions(),node->child()};
    }
    c::Expression::Ptr normalize_key(const c::Expression::Ptr &) const override {throw std::logic_error("boundary fixture has no key normalizer");}
    e::PlanningBorrow<const c::Literal> default_literal(const c::Expression::Ptr &) const override {throw std::logic_error("boundary fixture has no default literal provider");}
    bool hash_key_supported(const c::Expression::Ptr &) const override {throw std::logic_error("boundary fixture has no join provider");}
    bool orderable_keys(const c::Expression::Children &) const override {throw std::logic_error("boundary fixture has no join ordering provider");}
    e::PlanningBorrow<const c::HintErrorHandler> hint_error_handler() const override {throw std::logic_error("boundary fixture has no hint provider");}
    void Trace(cppgc::Visitor *visitor) const override {SparkPlannerBackend::Trace(visitor);fields_.Trace(visitor);}
private:
    mutable c::PlanningFields<Stored> fields_;
};
auto bind(d::Connection &connection, const Attributes &output, const NativeTaskSource &source,
        const std::vector<uint32_t> &mapping = {}) {
    auto binder = d::Binder::CreateBinder(*connection.context);
    return compile_native_boundary_input(connection, output, source, *binder, mapping);
}
// Batch-only fixture at the existing native input service. No aggregation or
// state calculation occurs here; DuckDB consumes the decoded native vectors.
struct BatchScan final : NativeInputScan {
    struct Global final : d::GlobalTableFunctionState {
        std::vector<d::column_t> columns;
        size_t next = 0;
    };
    explicit BatchScan(std::shared_ptr<const Batches> values) : batches(std::move(values)) {}
    d::unique_ptr<d::GlobalTableFunctionState> init_global(d::ClientContext &, d::TableFunctionInitInput &input) override {
        auto result = d::make_uniq<Global>();
        result->columns.assign(input.column_ids.begin(), input.column_ids.end());
        return result;
    }
    d::unique_ptr<d::LocalTableFunctionState> init_local(d::ExecutionContext &, d::TableFunctionInitInput &,
            d::GlobalTableFunctionState *) override { return d::make_uniq<d::LocalTableFunctionState>(); }
    void scan(d::ClientContext &, d::TableFunctionInput &input, d::DataChunk &output) override {
        auto &global = input.global_state->Cast<Global>();
        if (global.next == batches->size()) {
            output.SetChildCardinality(0); input.async_result=d::AsyncResult::FromChunk(output); return;
        }
        const auto &batch = *batches->at(global.next++);
        for (size_t i = 0; i < global.columns.size(); ++i) {
            check(global.columns[i] < batch.ColumnCount(), "fixture source projection outside native batch");
            output.data[i].Reference(batch.data[global.columns[i]]);
        }
        output.CheckCardinality(batch.size());
        input.async_result=d::AsyncResult::FromChunk(output);
    }
    std::shared_ptr<const Batches> batches;
};
std::vector<std::string> rows(d::QueryResult &result) {
    if (result.HasError()) result.ThrowError();
    std::vector<std::string> output;
    while (auto chunk = result.Fetch()) for (d::idx_t row = 0; row < chunk->size(); ++row) {
        std::string value;
        for (d::idx_t col = 0; col < chunk->ColumnCount(); ++col) value += chunk->GetValue(col, row).ToString() + '|';
        output.push_back(std::move(value));
    }
    std::sort(output.begin(), output.end()); return output;
}
const std::string raw = "(VALUES (0,1,2),(1,1,3),(1,1,NULL),(0,2,NULL),(1,2,NULL),"
    "(0,NULL,4),(1,NULL,4)) t(part,k,v)";
void round_trip(bool grouped, bool empty) {
    NativeTaskFragment fragment;
    std::vector<d::LogicalType> native_types;
    std::string metadata;
    auto wire = std::make_shared<Batches>();
    std::vector<std::string> expected;
    e::PlanningHeapHost host;
    host.invoke([&](e::PlanningOwnerAccess &) {
        auto thread_root=util::ThreadContext::bind_root();
        d::DuckDB database(nullptr); d::Connection connection(database);
        auto key = attribute("k", d::LogicalType::INTEGER), value = attribute("v", d::LogicalType::INTEGER);
        auto count = bind_native_count(connection, value)->to_aggregate_expression();
        auto sum = bind_native_sum(connection, value)->to_aggregate_expression();
        auto leaf = make<execution::PlanLater>(make<c::LocalRelation>(Attributes{key,value}));
        auto backend=make<AggregateBackend>();
        a::AggUtils utils(backend);
        a::AggUtils::NamedList groups, results;
        if (grouped) { groups.push_back(key); results.push_back(key); }
        results.push_back(make<c::Alias>(count->result_attribute(), "n"));
        results.push_back(make<c::Alias>(sum->result_attribute(), "s"));
        utils.plan_aggregate_without_distinct(groups, {count,sum}, results, leaf);
        const auto phase=backend->last_request();
        const auto output = phase.child->output();
        NativeTaskSource source{1,"selected-state-boundary",{}};
        for (const auto &column : output) {
            native_types.push_back(column->data_type());
            source.schema.push_back({uint32_t(source.schema.size()+1), "wire_"+std::to_string(source.schema.size()),
                encode_duckdb_storage_type(native_boundary_storage_type(column->data_type())),column->nullable()});
        }
        const auto producer = std::string("SELECT ") + (grouped ? "k," : "") +
            "count(v) EXPORT_STATE n,sum(v) EXPORT_STATE s FROM " + raw +
            (empty ? " WHERE false" : "") + (grouped ? " GROUP BY part,k" : " GROUP BY part");
        auto partial = connection.Query(producer);
        if (partial->HasError()) partial->ThrowError();
        check(partial->GetTypes().size() == native_types.size(), "native producer state width");
        for (size_t i=0;i<native_types.size();++i)
            check(partial->GetTypes()[i].EqualsIncludingCollation(native_types[i]), "producer must bind the exact real native state identity");
        NativeBoundaryEncoder encoder;
        while (auto batch = partial->Fetch()) {
            auto &encoded = encoder.encode(*batch);
            auto copy = std::make_shared<d::DataChunk>();
            copy->Initialize(d::Allocator::DefaultAllocator(), encoded.GetTypes()); encoded.Copy(*copy);
            wire->push_back(std::move(copy));
        }
        metadata = native_boundary_metadata(native_types);
        auto owner = d::Binder::CreateBinder(*connection.context);
        auto input = compile_native_boundary_input(connection, output, source, *owner);
        NativeLogicalPlan plan;
        plan.root = compile_native_aggregate_phase(connection, phase, std::move(input),
            {owner->GenerateTableIndex(),owner->GenerateTableIndex(),owner->GenerateTableIndex(),owner->GenerateTableIndex()},
            NativeAggregateDistinctInput::NoDistinct);
        plan.root->ResolveOperatorTypes(); plan.types = plan.root->types;
        Schema final_schema;
        for (size_t i=0;i<results.size();++i) {
            plan.names.emplace_back(results[i]->name());
            final_schema.push_back({uint32_t(i+1),results[i]->name(),encode_duckdb_storage_type(native_boundary_storage_type(plan.types[i])),true});
        }
        auto serialized = serialize_native_fragment(connection,plan);
        auto layout = native_fragment_layout(connection,serialized.payload);
        check(layout.sources.size()==1 && layout.sources[0].types.size()==native_types.size(), "serialized complete native source layout");
        for (size_t i=0;i<native_types.size();++i) {
            check(layout.sources[0].types[i].EqualsIncludingCollation(native_types[i]), "source payload lost native type identity");
            if (native_types[i].IsAggregateState())
                check(native_state_type_identity(layout.sources[0].types[i])==native_state_type_identity(native_types[i]),
                    "source payload lost full aggregate function/argument identity");
        }
        fragment = finalize_native_task_fragment(serialized,{source},final_schema)->fragment();
        auto direct = connection.Query(std::string("SELECT ")+(grouped?"k,":"")+"count(v),sum(v) FROM "+raw+
            (empty?" WHERE false":"")+(grouped?" GROUP BY k":""));
        expected = rows(*direct);
        check(!grouped || !empty || expected.empty(), "empty grouped aggregate has no row");
        if (!grouped && empty) check(expected==std::vector<std::string>{"0|NULL|"}, "native global empty defaults");
    });
    host.collect();
    // Producer catalog, binder, function instances and connection are gone.
    host.invoke([&](e::PlanningOwnerAccess &) {
        auto thread_root=util::ThreadContext::bind_root();
        d::DuckDB database(nullptr); d::Connection connection(database);
        std::vector<uint64_t> columns; for (size_t i=0;i<native_types.size();++i) columns.push_back(i);
        NativeBoundaryDecoder decoder(native_types,columns,{metadata});
        auto decoded = std::make_shared<Batches>();
        for (const auto &batch : *wire) decoded->push_back(std::shared_ptr<d::DataChunk>(decoder.decode(*batch).release()));
        if (!wire->empty()) {
            NativeBoundaryDecoder unverified(native_types,columns,{});
            rejects([&]{unverified.decode(*wire->front());},"no verified file");
        }
        auto layout = native_fragment_layout(connection,fragment.payload);
        register_native_fragment_input(connection,layout.sources.at(0),[decoded](d::ClientContext &,uint64_t) {
            return std::make_shared<BatchScan>(decoded);
        });
        auto restored = restore_native_task_plan(connection,fragment);
        auto actual = connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(restored.root)));
        check(rows(*actual)==expected,"new instance real native combine/finalize must match independent direct SQL row bag");
        auto wrong_types = native_types;
        auto wrong_count = bind_native_count_star(connection)->agg_buffer_attributes().at(0)->data_type();
        const auto count_index = grouped ? 1U : 0U;
        check(native_boundary_storage_type(wrong_count)==native_boundary_storage_type(wrong_types[count_index]) &&
            native_state_type_identity(wrong_count)!=native_state_type_identity(wrong_types[count_index]),
            "metadata counterexample must have equal carrier and different real function signature");
        wrong_types[count_index]=wrong_count;
        rejects([&]{NativeBoundaryDecoder bad(native_types,columns,{native_boundary_metadata(wrong_types)});},"native");
    });
    host.collect();host.close();
}
void mappings() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    auto count = bind_native_count(connection,attribute("v",d::LogicalType::INTEGER));
    auto star = bind_native_count_star(connection);
    auto state = count->agg_buffer_attributes().at(0)->data_type();
    auto other = star->agg_buffer_attributes().at(0)->data_type();
    check(native_boundary_storage_type(state)==native_boundary_storage_type(other) &&
        native_state_type_identity(state)!=native_state_type_identity(other), "real distinct state identities sharing a carrier");
    NativeTaskSource source{7,"state-mapping",{{1,"k",{TypeKind::Integer},true},
        {2,"s",encode_duckdb_storage_type(native_boundary_storage_type(state)),true}}};
    auto key=attribute("key",d::LogicalType::INTEGER), buffer=attribute("state",state), foreign=attribute("other",other);
    check(bool(bind(connection,{buffer,key,buffer},source,{1,0,1})), "full reordered duplicate native mapping");
    NativeTaskSource conflict=source; conflict.port=8;
    rejects([&]{bind(connection,{key,buffer,foreign},conflict,{0,1,1});},"conflicting native type identity");
    rejects([&]{bind(connection,{buffer},conflict,{1});},"complete source type coverage");
    auto bad=source;bad.schema[1].type={TypeKind::Varchar};
    rejects([&]{bind(connection,{key,buffer},bad);},"type or nullability");
    rejects([&]{bind(connection,{key,buffer},source,{0,9});},"outside its schema");
    auto nonnull=buffer->with_nullability(false);
    rejects([&]{bind(connection,{key,nonnull},source);},"type or nullability");
    d::Connection other_connection(database);auto foreign_binder=d::Binder::CreateBinder(*other_connection.context);
    rejects([&]{compile_native_boundary_input(connection,{key,buffer},source,*foreign_binder);},"another connection");
    // Every rejection above precedes source registration: this formerly unused
    // port may still bind a different legitimate source identity afterwards.
    conflict.identity="valid-after-rejections";
    check(bool(bind(connection,{key,buffer},conflict)),"failed validation published a partial source registration");
    NativeTaskSource ordinary{9,"ordinary",{{1,"unused",{TypeKind::Varchar},true},{2,"key",{TypeKind::Integer},true}}};
    auto duplicate = bind(connection, {key, key}, ordinary, {1, 1});
    check(duplicate->type == d::LogicalOperatorType::LOGICAL_PROJECTION && duplicate->children.size() == 1 &&
        duplicate->children.front()->type == d::LogicalOperatorType::LOGICAL_GET,
        "ordinary mapping needs one positional projection directly over the registered source");
    auto &scan = duplicate->children.front()->Cast<d::LogicalGet>();
    const auto &ids = scan.GetColumnIds();
    const auto bindings = scan.GetColumnBindings();
    check(ids.size() == 2 && ids[0].GetPrimaryIndex() == 0 && ids[1].GetPrimaryIndex() == 1 &&
        bindings.size() == 2 && duplicate->expressions.size() == 2,
        "partial mapping must preserve all physical source slots in order");
    for (const auto &expression : duplicate->expressions)
        check(expression->Cast<d::BoundColumnRefExpression>().Binding() == bindings[1] &&
            expression->GetAlias().GetIdentifierName() == key->name(),
            "duplicate output occurrences must address the selected source slot and keep their alias");
}
} // namespace

static int run_contract() {
    try {
        e::PlanningHeapHost host;
        host.invoke([](e::PlanningOwnerAccess &) {auto thread_root=util::ThreadContext::bind_root();mappings();});
        host.collect();host.close();
        for (bool grouped : {false,true}) for (bool empty : {false,true}) round_trip(grouped,empty);
        std::cout << "Native boundary input full state identity and native round trips passed\n";
    } catch (const std::exception &error) { ADD_FAILURE() << error.what() << '\n'; return 1; }
    return 0;
}

TEST(NativeBoundaryInput, BoundaryInputStateAndNativeRoundTrips) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
