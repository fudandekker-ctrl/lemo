#include "gtest_runner.hpp"
#include "lemo/spark_task/native_rdd_planning.hpp"
#include "lemo/spark_task/native_rdd_planning_bindings.hpp"
#include "lemo/spark_task/native_rdd_compilation_reuse.hpp"
#include "lemo/native_planning/runtime.hpp"
#include "lemo/rdd/native_spark_context.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/range.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/range_exec.hpp"
#include "lemo/execution/empty_relation_exec.hpp"
#include "lemo/execution/native_rdd_attributes.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/duckdb/planning_connection.hpp"
#include <duckdb/main/client_context.hpp>
#include <chrono>
#include <future>
#include <thread>
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "../../catalyst/tests/planner_conf_fixture.hpp"

namespace {
namespace c = lemo::catalyst;
namespace e = lemo::execution;
namespace d = duckdb;
lemo::util::CallSite call_site() { return {"native layout reuse", __FILE__}; }
lemo::NativeBatchPlanningRDD::Ptr empty_rdd(e::PlanningOwnerAccess &access,
        const lemo::NativePlanningServicesAttachment &services, bool zero_columns = false) {
    c::LogicalPlan::Attributes attributes;
    if (!zero_columns) attributes.push_back(c::NodeFactory<c::AttributeReference>::make(access, "value", d::LogicalType::BIGINT));
    auto logical = c::NodeFactory<c::LocalRelation>::make(access, attributes);
    auto physical = c::NodeFactory<e::EmptyRelationExec>::make(access, logical);
    return c::NodeFactory<lemo::NativeEmptyPlanningRDD>::make(access, physical, services);
}
TEST(NativeRDDLayoutReuse, BoundCompileSessionsObserveQueryCancellation) {
    auto runtime = lemo::NativePlanningRuntime::create_native_safe();
    auto services = lemo::NativePlanningServicesAttachment::create_runtime(runtime,
        lemo::NativeSparkContext::create_native_safe(&call_site));
    d::Connection environment(runtime->database());
    lemo::CancellationSource stop;
    lemo::NativePlanningCancellationScope scope(lemo::CancellationContext{}.with(stop.token()));
    auto bound = services.with_environment(environment, scope.cancellation());
    auto session = bound.get()->open_compile_session();
    auto sibling = services.with_environment(environment).get()->open_compile_session();
    auto &connection = session->connection();
    EXPECT_FALSE(connection.context->IsInterrupted());
    EXPECT_NO_THROW(connection.context->InterruptCheck());
    // Test an admitted native checkpoint on the already obtained connection,
    // without calling the checked getter or relying on a long-running query.
    std::promise<void> entered;
    auto ready = entered.get_future();
    auto running = std::async(std::launch::async, [context = connection.context, &entered] {
        bool interrupted = false;
        context->RunFunctionInTransaction([&] {
            entered.set_value();
            const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(3);
            while (std::chrono::steady_clock::now() < until) {
                try { context->InterruptCheck(); }
                catch (const d::InterruptException &) { interrupted = context->IsInterrupted(); break; }
                std::this_thread::yield();
            }
        });
        return interrupted;
    });
    const auto started = ready.wait_for(std::chrono::seconds(3));
    stop.cancel();
    EXPECT_EQ(started, std::future_status::ready);
    EXPECT_TRUE(running.get());
    EXPECT_THROW(session->connection(), lemo::Cancelled);
    EXPECT_THROW(bound.get()->open_compile_session(), lemo::Cancelled);
    EXPECT_THROW(services.with_environment(environment, scope.cancellation()), lemo::Cancelled);
    connection.context->ClearInterrupt();
    EXPECT_THROW(session->connection(), lemo::Cancelled);
    EXPECT_FALSE(sibling->connection().context->IsInterrupted());
    EXPECT_NO_THROW(sibling->connection().context->InterruptCheck());
}
TEST(NativeRDDLayoutReuse, CompileSessionUnwindWithdrawsInterruptSubscription) {
    struct AbortSession {};
    auto runtime = lemo::NativePlanningRuntime::create_native_safe();
    auto services = lemo::NativePlanningServicesAttachment::create_runtime(runtime,
        lemo::NativeSparkContext::create_native_safe(&call_site));
    d::Connection environment(runtime->database());
    lemo::CancellationSource stop;
    lemo::NativePlanningCancellationScope scope(lemo::CancellationContext{}.with(stop.token()));
    auto bound = services.with_environment(environment, scope.cancellation());
    d::shared_ptr<d::ClientContext> retained_context;
    try {
        auto session = bound.get()->open_compile_session();
        retained_context = session->connection().context;
        throw AbortSession{};
    } catch (const AbortSession &) {}
    stop.cancel();
    // A stale callback would still interrupt this independently retained context.
    ASSERT_TRUE(retained_context);
    EXPECT_FALSE(retained_context->IsInterrupted());
}
TEST(NativeRDDLayoutReuse, ExpiredCompilationDoesNotRetainRequestOrCancelLaterSessions) {
    auto runtime = lemo::NativePlanningRuntime::create_native_safe();
    auto services = lemo::NativePlanningServicesAttachment::create_runtime(runtime,
        lemo::NativeSparkContext::create_native_safe(&call_site));
    d::Connection environment(runtime->database());
    lemo::CancellationSource late;
    auto request = std::make_shared<int>(1);
    std::weak_ptr<int> request_lifetime = request;
    std::optional<lemo::NativePlanningServicesAttachment> retained_services;
    std::unique_ptr<lemo::NativeRDDCompileSession> retained_session;
    {
        lemo::NativePlanningCancellationScope scope(lemo::CancellationContext([request] {}).with(late.token()));
        request.reset();
        retained_services = services.with_environment(environment, scope.cancellation());
        retained_session = retained_services->get()->open_compile_session();
    }
    EXPECT_TRUE(request_lifetime.expired());
    auto next_session = retained_services->get()->open_compile_session();
    late.cancel();
    EXPECT_FALSE(retained_session->connection().context->IsInterrupted());
    EXPECT_FALSE(next_session->connection().context->IsInterrupted());
}
TEST(NativeRDDLayoutReuse, RangeValueInputRequiresMultiplePartitionsAndValueProjection) {
    e::PlanningHeapHost heap;
    heap.invoke([&](e::PlanningOwnerAccess &access) {
        auto thread = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        auto services = lemo::NativePlanningServicesAttachment::create_runtime(
            lemo::NativePlanningRuntime::create_native_safe(), lemo::NativeSparkContext::create_native_safe(&call_site));
        for (int32_t partitions : {1, 3}) {
            const auto logical = c::NodeFactory<c::Range>::make(access, 0, 10, 1, std::optional<int32_t>{partitions});
            const auto leaf = c::NodeFactory<e::RangeExec>::make(access, logical, partitions);
            const auto range = c::NodeFactory<lemo::NativeRangePlanningRDD>::make(access, leaf, services);
            const auto project = [&](lemo::NativeBatchPlanningRDD::Ptr parent, c::NamedExpressionPtr column) {
                const auto node = c::NodeFactory<e::ProjectExec>::make(access, e::ProjectExec::NamedList{column}, parent->region());
                return c::NodeFactory<lemo::NativeNarrowPlanningRDD>::make(access, node, parent, services,
                    lemo::NativeSortBinding::Ptr{}, lemo::NativeLimitBinding::Ptr{});
            };
            const auto scalar = project(range, leaf->output()[0]);
            const auto list = c::NodeFactory<c::Literal>::make(access, d::Value::LIST(d::LogicalType::INTEGER, {}));
            const auto nested = project(scalar, c::NodeFactory<c::Alias>::make(access, list, "items"));
            EXPECT_FALSE(lemo::native_range_value_input(*range));
            EXPECT_FALSE(lemo::native_range_value_input(*scalar));
            if (partitions == 1) {
                EXPECT_FALSE(lemo::native_range_value_input(*nested));
            } else {
                EXPECT_EQ(lemo::native_range_value_input(*nested), range);
            }
        }
    });
}
TEST(NativeRDDLayoutReuse, DefaultSchemaCheckRejectsAnotherOwner) {
    e::PlanningHeapHost heap;
    heap.invoke([&](e::PlanningOwnerAccess &access) {
        auto thread = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        auto services = lemo::NativePlanningServicesAttachment::create_runtime(
            lemo::NativePlanningRuntime::create_native_safe(), lemo::NativeSparkContext::create_native_safe(&call_site));
        auto owner = empty_rdd(access, services);
        auto other = empty_rdd(access, services);
        auto layout = lemo::prepare_native_rdd_output_layout(owner);
        ASSERT_EQ(layout->storage_schema(), lemo::prepare_native_rdd_output_schema(*other));
        EXPECT_THROW(layout->validate_against_default_schema(*other), std::invalid_argument);
        EXPECT_NO_THROW(layout->validate_against_default_schema(*owner));
    });
}
TEST(NativeRDDLayoutReuse, DefaultSchemaCheckPreservesStorageOverride) {
    e::PlanningHeapHost heap;
    heap.invoke([&](e::PlanningOwnerAccess &access) {
        auto thread = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        auto services = lemo::NativePlanningServicesAttachment::create_runtime(
            lemo::NativePlanningRuntime::create_native_safe(), lemo::NativeSparkContext::create_native_safe(&call_site));
        auto owner = empty_rdd(access, services);
        auto custom = lemo::prepare_native_rdd_output_schema(*owner);
        custom.at(0).name = "boundary_slot";
        auto layout = lemo::prepare_native_rdd_output_layout(owner, custom);
        EXPECT_THROW(layout->validate_against_default_schema(*owner), std::invalid_argument);
        EXPECT_NO_THROW(layout->validate(*owner, custom));
        EXPECT_FALSE(layout->is_default_storage());
    });
}
TEST(NativeRDDLayoutReuse, DefaultSchemaCheckDoesNotInferStorageOrigin) {
    e::PlanningHeapHost heap;
    heap.invoke([&](e::PlanningOwnerAccess &access) {
        auto thread = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        auto services = lemo::NativePlanningServicesAttachment::create_runtime(
            lemo::NativePlanningRuntime::create_native_safe(), lemo::NativeSparkContext::create_native_safe(&call_site));
        auto owner = empty_rdd(access, services);
        auto schema = lemo::prepare_native_rdd_output_schema(*owner);
        auto layout = lemo::prepare_native_rdd_output_layout(owner, schema);
        EXPECT_NO_THROW(layout->validate_against_default_schema(*owner));
        EXPECT_FALSE(layout->is_default_storage());
    });
}
TEST(NativeRDDLayoutReuse, DefaultSchemaCheckPreservesZeroColumnCarrier) {
    e::PlanningHeapHost heap;
    heap.invoke([&](e::PlanningOwnerAccess &access) {
        auto thread = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        auto services = lemo::NativePlanningServicesAttachment::create_runtime(
            lemo::NativePlanningRuntime::create_native_safe(), lemo::NativeSparkContext::create_native_safe(&call_site));
        auto owner = empty_rdd(access, services, true);
        auto layout = lemo::prepare_native_rdd_output_layout(owner);
        EXPECT_NO_THROW(layout->validate_against_default_schema(*owner));
        EXPECT_TRUE(layout->business_attributes().empty());
        EXPECT_EQ(layout->row_carrier_ordinal(), std::optional<uint32_t>(0));
    });
}
TEST(NativeRDDLayoutReuse, PreparedLayoutsKeepExactOwnerAndExplicitStorage) {
    e::PlanningHeapHost heap;
    heap.invoke([&](e::PlanningOwnerAccess &access) {
        auto thread = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        auto services = lemo::NativePlanningServicesAttachment::create_runtime(
            lemo::NativePlanningRuntime::create_native_safe(), lemo::NativeSparkContext::create_native_safe(&call_site));
        auto owner = empty_rdd(access, services);
        auto other = empty_rdd(access, services);
        auto uncached = lemo::prepare_native_rdd_output_layout(owner);
        EXPECT_NE(uncached, lemo::prepare_native_rdd_output_layout(owner));
        auto first = lemo::prepare_native_rdd_output_layout(owner);
        EXPECT_NE(first, lemo::prepare_native_rdd_output_layout(owner));
        EXPECT_NE(first, lemo::prepare_native_rdd_output_layout(other));
        EXPECT_TRUE(first->is_default_storage());
        EXPECT_NO_THROW(first->validate_owner(*owner));
        EXPECT_NO_THROW(first->validate(*owner, first->storage_schema()));
        EXPECT_ANY_THROW(first->validate(*other, first->storage_schema()));
        {
            auto nested = lemo::prepare_native_rdd_output_layout(owner);
            EXPECT_NE(first, nested);
            EXPECT_NE(nested, lemo::prepare_native_rdd_output_layout(owner));
        }
        EXPECT_NE(first, lemo::prepare_native_rdd_output_layout(owner));
        const auto original = first->storage_schema();
        EXPECT_NO_THROW(first->validate(*owner, original));
        auto custom = original;
        custom[0].name = "custom";
        try {
            first->validate(*owner, custom);
            FAIL() << "layout accepted a renamed storage column";
        } catch (const std::invalid_argument &error) {
            EXPECT_STREQ(error.what(), "native output layout differs from actual RDD owner/physical schema");
        }
        EXPECT_EQ(first->storage_schema(), original);
        auto override_layout = lemo::prepare_native_rdd_output_layout(owner, custom);
        EXPECT_EQ(custom, override_layout->storage_schema());
        EXPECT_FALSE(override_layout->is_default_storage());
        EXPECT_NE(override_layout, lemo::prepare_native_rdd_output_layout(owner, custom));
        auto bad_type = custom; bad_type[0].type.kind = lemo::StorageTypeId::Varchar;
        auto bad_null = custom; bad_null[0].nullable = false;
        for (int attempt = 0; attempt < 2; ++attempt) {
            EXPECT_ANY_THROW(lemo::prepare_native_rdd_output_layout(owner, bad_type));
            EXPECT_ANY_THROW(lemo::prepare_native_rdd_output_layout(owner, bad_null));
            EXPECT_ANY_THROW(lemo::prepare_native_rdd_output_layout(owner, lemo::StorageSchema{}));
        }
        EXPECT_NE(first, lemo::prepare_native_rdd_output_layout(owner));
        EXPECT_NE(custom, first->storage_schema());
        auto zero = empty_rdd(access, services, true);
        auto row_domain = lemo::prepare_native_rdd_output_layout(zero);
        EXPECT_TRUE(row_domain->business_attributes().empty());
        EXPECT_EQ(row_domain->row_carrier_ordinal(), std::optional<uint32_t>(0));
        EXPECT_EQ(row_domain->storage_schema(), (lemo::StorageSchema{{1, "__native_rdd_row_domain", {lemo::StorageTypeId::BigInt}, false}}));
        EXPECT_NE(row_domain, lemo::prepare_native_rdd_output_layout(zero));
        EXPECT_ANY_THROW(lemo::prepare_native_rdd_output_layout(zero, lemo::StorageSchema{}));
    });
}
TEST(NativeRDDLayoutReuse, OrderedOutputsRequireExactAttributes) {
    e::PlanningHeapHost heap;
    heap.invoke([&](e::PlanningOwnerAccess &access) {
        auto thread = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        const auto first = c::NodeFactory<c::AttributeReference>::make(access, "key", d::LogicalType::BIGINT, true);
        const auto second = c::NodeFactory<c::AttributeReference>::make(access, "key", d::LogicalType::BIGINT, true);
        ASSERT_NE(first->expr_id(), second->expr_id());
        const e::SparkPlan::Attributes output{first, second};
        using e::native_rdd::same_attributes;
        EXPECT_TRUE(same_attributes({}, {}));
        EXPECT_TRUE(same_attributes(output, {first->with_qualifier({"t"})->with_qualifier({}), second}));
        EXPECT_FALSE(same_attributes(output, {first}));
        EXPECT_FALSE(same_attributes(output, {second, first}));
        EXPECT_FALSE(same_attributes(output, {first, second->with_qualifier({"t"})}));
        EXPECT_FALSE(same_attributes(output, {first, second->with_nullability(false)}));
    });
}
TEST(NativeRDDLayoutReuse, KeyReferenceAllowsOnlySafeInputRefinement) {
    e::PlanningHeapHost heap;
    heap.invoke([&](e::PlanningOwnerAccess &access) {
        auto thread = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        const auto input = c::NodeFactory<c::AttributeReference>::make(access, "key", d::LogicalType::BIGINT, true);
        const auto reference = input->with_qualifier({"t"});
        const auto required = input->with_nullability(false);
        const auto other = c::NodeFactory<c::AttributeReference>::make(access, "key", d::LogicalType::BIGINT, true);
        using e::native_rdd::same_key_reference;
        EXPECT_TRUE(same_key_reference(*reference, *input));
        EXPECT_TRUE(same_key_reference(*reference, *required));
        EXPECT_FALSE(same_key_reference(*required, *input));
        EXPECT_FALSE(same_key_reference(*reference, *other));
        EXPECT_FALSE(same_key_reference(*reference->with_name("other"), *input));
    });
}
TEST(NativeRDDLayoutReuse, SortRejectsLayoutWithDifferentInputAttributes) {
    e::PlanningHeapHost heap;
    heap.invoke([&](e::PlanningOwnerAccess &access) {
        auto thread = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        auto services = lemo::NativePlanningServicesAttachment::create_runtime(
            lemo::NativePlanningRuntime::create_native_safe(), lemo::NativeSparkContext::create_native_safe(&call_site));
        auto owner = empty_rdd(access, services);
        auto other = empty_rdd(access, services);
        auto layout = lemo::prepare_native_rdd_output_layout(owner);
        auto foreign_layout = lemo::prepare_native_rdd_output_layout(other);
        ASSERT_EQ(layout->storage_schema(), foreign_layout->storage_schema());
        EXPECT_NE(owner->region()->output()[0]->expr_id(), other->region()->output()[0]->expr_id());
        auto sort = c::NodeFactory<e::SortExec>::make(access, c::SortOrder::Ordering{}, false, owner->region());
        d::DuckDB database(nullptr);
        d::Connection connection(database);
        EXPECT_ANY_THROW(c::NodeFactory<lemo::NativeSortBinding>::make(access, connection, sort, foreign_layout));
        auto binding = c::NodeFactory<lemo::NativeSortBinding>::make(access, connection, sort, layout);
        EXPECT_EQ(binding->input_layout(), layout);
    });
}
TEST(NativeRDDLayoutReuse, ExplicitRootsRetainPreparedLayoutsAcrossFrames) {
    e::PlanningHeapHost heap;
    std::weak_ptr<lemo::NativePlanningRuntime> runtime_lifetime;
    e::PlanningRoot<const lemo::NativeRDDOutputLayout> prior_layout;
    auto root = heap.export_root([&](e::PlanningOwnerAccess &access) {
        auto thread = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        auto runtime = lemo::NativePlanningRuntime::create_native_safe(); runtime_lifetime = runtime;
        auto services = lemo::NativePlanningServicesAttachment::create_runtime(runtime,
            lemo::NativeSparkContext::create_native_safe(&call_site));
        auto owner = empty_rdd(access, services);
        try {
            prior_layout = access.export_root(lemo::prepare_native_rdd_output_layout(owner));
            throw std::runtime_error("abort compilation");
        } catch (const std::runtime_error &) {}
        EXPECT_NE(access.borrow(prior_layout), lemo::prepare_native_rdd_output_layout(owner));
        return owner;
    });
    heap.collect();
    EXPECT_FALSE(runtime_lifetime.expired());
    heap.invoke([&](e::PlanningOwnerAccess &access) {
        auto thread = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        auto owner = access.borrow(root);
        auto fresh = lemo::prepare_native_rdd_output_layout(owner);
        EXPECT_NE(access.borrow(prior_layout), fresh);
        EXPECT_NE(fresh, lemo::prepare_native_rdd_output_layout(owner));
        EXPECT_NO_THROW(access.borrow(prior_layout)->validate(*owner, fresh->storage_schema()));
    });
    root.reset(); heap.collect();
    EXPECT_FALSE(runtime_lifetime.expired());
    prior_layout.reset(); heap.collect();
    EXPECT_TRUE(runtime_lifetime.expired());
}
TEST(NativeRDDLayoutReuse, CompilationScopeUnwindReleasesRetainedOutputOwner) {
    struct AbortScope {};
    e::PlanningHeapHost heap;
    std::weak_ptr<lemo::NativePlanningRuntime> lifetime;
    heap.invoke([&](e::PlanningOwnerAccess &access) {
        auto thread = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        auto runtime = lemo::NativePlanningRuntime::create_native_safe(); lifetime = runtime;
        auto services = lemo::NativePlanningServicesAttachment::create_runtime(runtime,
            lemo::NativeSparkContext::create_native_safe(&call_site));
        auto owner = empty_rdd(access, services);
        try {
            lemo::NativeRDDCompilationReuseScope scope;
            const auto compiled = lemo::compile_native_rdd_region(*owner);
            lemo::NativeRDDRegionSelection selected{owner, {}};
            lemo::NativeRDDCompilationReuseScope::publish_compilation(selected,
                compiled.output_layout->storage_schema(), compiled);
            throw AbortScope{};
        } catch (const AbortScope &) {}
    });
    heap.collect();
    EXPECT_TRUE(lifetime.expired());
}

TEST(NativeRDDLayoutReuse, PreparedInputsRejectForeignOwnersAndStorageDrift) {
    e::PlanningHeapHost heap;
    heap.invoke([&](e::PlanningOwnerAccess &access) {
        auto thread = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        auto services = lemo::NativePlanningServicesAttachment::create_runtime(
            lemo::NativePlanningRuntime::create_native_safe(), lemo::NativeSparkContext::create_native_safe(&call_site));
        auto owner = empty_rdd(access, services), other = empty_rdd(access, services);
        const auto layout = lemo::prepare_native_rdd_output_layout(owner);
        lemo::NativeRDDRegionInput input{owner->region(), owner, {}, lemo::NativeRDDRegionInputRole::Boundary, layout};
        EXPECT_EQ(lemo::prepare_native_rdd_input_layout(input), layout);
        input.owner = other;
        EXPECT_ANY_THROW(lemo::prepare_native_rdd_input_layout(input));
        input.owner = owner;
        auto custom = layout->storage_schema(); custom[0].name = "boundary_slot";
        input.storage_schema = custom;
        EXPECT_ANY_THROW(lemo::prepare_native_rdd_input_layout(input));
        const auto explicit_layout = lemo::prepare_native_rdd_output_layout(owner, custom);
        input.prepared_layout = explicit_layout;
        EXPECT_EQ(lemo::prepare_native_rdd_input_layout(input), explicit_layout);
        input.storage_schema.reset();
        EXPECT_ANY_THROW(lemo::prepare_native_rdd_input_layout(input));
    });
}

TEST(NativeRDDLayoutReuse, CompilationRequiresExactInputsAndLexicalScope) {
    e::PlanningHeapHost heap;
    heap.invoke([&](e::PlanningOwnerAccess &access) {
        auto thread = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        auto services = lemo::NativePlanningServicesAttachment::create_runtime(
            lemo::NativePlanningRuntime::create_native_safe(), lemo::NativeSparkContext::create_native_safe(&call_site));
        auto owner = empty_rdd(access, services), other = empty_rdd(access, services);
        const auto compiled = lemo::compile_native_rdd_region(*owner);
        const auto schema = compiled.output_layout->storage_schema();
        lemo::NativeRDDRegionSelection selected{owner, {{owner->region(), owner, schema}}};
        lemo::NativeRDDCompiledRegion found;
        using Scope = lemo::NativeRDDCompilationReuseScope;
        EXPECT_FALSE(Scope::find_compilation(selected, schema, found));
        {
            Scope scope;
            Scope::publish_compilation(selected, schema, compiled);
            ASSERT_TRUE(Scope::find_compilation(selected, schema, found));
            EXPECT_EQ(found.computation, compiled.computation);
            auto prepared = selected;
            prepared.inputs[0].prepared_layout = compiled.output_layout;
            ASSERT_TRUE(Scope::find_compilation(prepared, schema, found));
            prepared.inputs[0].prepared_layout = lemo::prepare_native_rdd_output_layout(other);
            EXPECT_ANY_THROW(Scope::find_compilation(prepared, schema, found));
            auto changed = schema; changed[0].name = "different";
            EXPECT_FALSE(Scope::find_compilation(selected, changed, found));
            auto input = selected; input.inputs[0].owner = other;
            EXPECT_FALSE(Scope::find_compilation(input, schema, found));
            input = selected; input.inputs[0].boundary = other->region();
            EXPECT_FALSE(Scope::find_compilation(input, schema, found));
            input = selected; input.inputs[0].role = lemo::NativeRDDRegionInputRole::OrderedLocalInput;
            EXPECT_FALSE(Scope::find_compilation(input, schema, found));
            input = selected; input.inputs[0].storage_schema.reset();
            EXPECT_FALSE(Scope::find_compilation(input, schema, found));
            input = selected; input.root = other;
            EXPECT_FALSE(Scope::find_compilation(input, schema, found));
            try {
                Scope nested;
                EXPECT_FALSE(Scope::find_compilation(selected, schema, found));
                throw std::runtime_error("abort nested compilation");
            } catch (const std::runtime_error &) {}
            EXPECT_TRUE(Scope::find_compilation(selected, schema, found));
        }
        EXPECT_FALSE(Scope::find_compilation(selected, schema, found));
    });
}
} // namespace
int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
