#include "gtest_runner.hpp"
#include "lemo/spark_task/native_rdd_planning.hpp"
#include "lemo/spark_task/native_rdd_planning_bindings.hpp"
#include "lemo/spark_task/native_rdd_layout_reuse.hpp"
#include "lemo/native_planning/runtime.hpp"
#include "lemo/rdd/native_spark_context.hpp"
#include "lemo/execution/empty_relation_exec.hpp"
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
TEST(NativeRDDLayoutReuse, ExactOwnerAndLexicalIsolationPreserveValidation) {
    e::PlanningHeapHost heap;
    heap.invoke([&](e::PlanningOwnerAccess &access) {
        auto thread = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        auto services = lemo::NativePlanningServicesAttachment::create_runtime(
            lemo::NativePlanningRuntime::create_native_safe(), lemo::NativeSparkContext::create_native_safe(&call_site));
        auto owner = empty_rdd(access, services);
        auto other = empty_rdd(access, services);
        auto uncached = lemo::native_rdd_output_layout(owner);
        EXPECT_NE(uncached, lemo::native_rdd_output_layout(owner));
        lemo::NativeRDDLayoutReuseScope scope;
        auto first = lemo::native_rdd_output_layout(owner);
        EXPECT_EQ(first, lemo::native_rdd_output_layout(owner));
        EXPECT_NE(first, lemo::native_rdd_output_layout(other));
        EXPECT_NO_THROW(first->validate(*owner, first->storage_schema()));
        EXPECT_ANY_THROW(first->validate(*other, first->storage_schema()));
        {
            lemo::NativeRDDLayoutReuseScope inner;
            auto nested = lemo::native_rdd_output_layout(owner);
            EXPECT_NE(first, nested);
            EXPECT_EQ(nested, lemo::native_rdd_output_layout(owner));
        }
        EXPECT_EQ(first, lemo::native_rdd_output_layout(owner));
        auto custom = first->storage_schema(); custom[0].name = "custom";
        auto override_layout = lemo::native_rdd_output_layout(owner, custom);
        EXPECT_EQ(custom, override_layout->storage_schema());
        EXPECT_NE(override_layout, lemo::native_rdd_output_layout(owner, custom));
        auto bad_type = custom; bad_type[0].type.kind = lemo::TypeKind::Varchar;
        auto bad_null = custom; bad_null[0].nullable = false;
        for (int attempt = 0; attempt < 2; ++attempt) {
            EXPECT_ANY_THROW(lemo::native_rdd_output_layout(owner, bad_type));
            EXPECT_ANY_THROW(lemo::native_rdd_output_layout(owner, bad_null));
            EXPECT_ANY_THROW(lemo::native_rdd_output_layout(owner, lemo::Schema{}));
        }
        EXPECT_EQ(first, lemo::native_rdd_output_layout(owner));
        EXPECT_NE(custom, first->storage_schema());
        auto zero = empty_rdd(access, services, true);
        auto row_domain = lemo::native_rdd_output_layout(zero);
        EXPECT_TRUE(row_domain->business_attributes().empty());
        EXPECT_EQ(row_domain->row_carrier_ordinal(), std::optional<uint32_t>(0));
        EXPECT_EQ(row_domain->storage_schema(), (lemo::Schema{{1, "__native_rdd_row_domain", {lemo::TypeKind::BigInt}, false}}));
        EXPECT_EQ(row_domain, lemo::native_rdd_output_layout(zero));
        EXPECT_ANY_THROW(lemo::native_rdd_output_layout(zero, lemo::Schema{}));
    });
}
TEST(NativeRDDLayoutReuse, UnwindAndNewOwnerFramesReleaseAllCacheRoots) {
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
            lemo::NativeRDDLayoutReuseScope scope;
            prior_layout = access.export_root(lemo::native_rdd_output_layout(owner));
            throw std::runtime_error("abort compilation");
        } catch (const std::runtime_error &) {}
        EXPECT_NE(access.borrow(prior_layout), lemo::native_rdd_output_layout(owner));
        return owner;
    });
    heap.collect();
    EXPECT_FALSE(runtime_lifetime.expired());
    heap.invoke([&](e::PlanningOwnerAccess &access) {
        auto thread = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        lemo::NativeRDDLayoutReuseScope scope;
        auto owner = access.borrow(root);
        auto fresh = lemo::native_rdd_output_layout(owner);
        EXPECT_NE(access.borrow(prior_layout), fresh);
        EXPECT_EQ(fresh, lemo::native_rdd_output_layout(owner));
        EXPECT_NO_THROW(access.borrow(prior_layout)->validate(*owner, fresh->storage_schema()));
    });
    prior_layout.reset(); root.reset(); heap.collect();
    EXPECT_TRUE(runtime_lifetime.expired());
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
        using Scope = lemo::NativeRDDLayoutReuseScope;
        EXPECT_FALSE(Scope::find_compilation(selected, schema, found));
        {
            Scope scope;
            Scope::publish_compilation(selected, schema, compiled);
            ASSERT_TRUE(Scope::find_compilation(selected, schema, found));
            EXPECT_EQ(found.computation, compiled.computation);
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
