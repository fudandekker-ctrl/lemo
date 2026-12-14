#include "gtest_runner.hpp"
/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/catalyst/analysis/resolve_window_frame.hpp"
#include "lemo/catalyst/analysis/resolve_window_order.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/expressions/window_functions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
template<class T,class... Args> auto make(Args&&... args) {auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U> auto cast(const U &value) {auto access=CurrentAccess::get();return access.template cast<T>(value);}
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
// All three fixture functions describe analysis only; none provides a native callable or state.
class Function final : public UnevaluableExpression<Expression>, public WindowFunction {
private:
    using StoredChildren=std::vector<cppgc::Member<const Expression>>;
    struct GCArgs {PreparedOrigin origin;std::tuple<StoredChildren,cppgc::Member<const WindowFrame>> fields;};
    friend struct NodeFactory<Function>;
    static GCArgs prepare(PlanningOwnerAccess &access,Children children,PlanningBorrow<const WindowFrame> frame) {
        return {capture_origin(),{FieldCodec<Children>::store(access,children),access.member(frame)}};
    }
public:
    Function(PlanningOwnerAccess &access,GCArgs &&args) noexcept : UnevaluableExpression(access,std::move(args.origin)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {UnevaluableExpression::Trace(v);WindowFunction::Trace(v);fields_.Trace(v);}
    PlanningChildrenView<const Expression> children() const override {return member_view(fields_.get<0>());}
    PlanningBorrow<const WindowFrame> frame() const override {auto access=CurrentAccess::get();return access.local(fields_.get<1>());}
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BIGINT; }
    bool nullable() const override { return true; }
    std::string node_name() const override { return "WindowDescriptionFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &e) const override { return frame()->fast_equals(*static_cast<const Function &>(e).frame()); }
    size_t parameter_hash() const override { return frame()->hash_code(); }
    Ptr copy_with_children(Children c) const override { return make<Function>(std::move(c), frame()); }
private:
    PlanningFields<StoredChildren,cppgc::Member<const WindowFrame>> fields_;
};
class Rank final : public UnevaluableExpression<Expression>, public RankLike {
private:
    using StoredChildren=std::vector<cppgc::Member<const Expression>>;
    struct GCArgs {PreparedOrigin origin;std::tuple<StoredChildren> fields;};friend struct NodeFactory<Rank>;
    static GCArgs prepare(PlanningOwnerAccess &access,Children children={}) {return {capture_origin(),{FieldCodec<Children>::store(access,children)}};}
public:
    Rank(PlanningOwnerAccess &access,GCArgs &&args) noexcept : UnevaluableExpression(access,std::move(args.origin)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {UnevaluableExpression::Trace(v);RankLike::Trace(v);fields_.Trace(v);}
    PlanningChildrenView<const Expression> children() const override {return member_view(fields_.get<0>());}
    PlanningBorrow<const RankLike> with_order(const Children &children) const override {return make<Rank>(children);}
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BIGINT; }
    bool nullable() const override { return false; }
    std::string node_name() const override { return "RankDescriptionFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children c) const override { return make<Rank>(std::move(c)); }
private: PlanningFields<StoredChildren> fields_;
};
class Offset final : public UnevaluableExpression<Expression>, public FrameLessOffsetWindowFunction {
private:
    using StoredChildren=std::vector<cppgc::Member<const Expression>>;
    struct GCArgs {PreparedOrigin origin;std::tuple<StoredChildren> fields;};friend struct NodeFactory<Offset>;
    static GCArgs prepare(PlanningOwnerAccess &access,Ptr input,Ptr offset,Ptr value) {
        return {capture_origin(),{FieldCodec<Children>::store(access,Children{input,offset,value})}};
    }
public:
    Offset(PlanningOwnerAccess &access,GCArgs &&args) noexcept : UnevaluableExpression(access,std::move(args.origin)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {UnevaluableExpression::Trace(v);FrameLessOffsetWindowFunction::Trace(v);fields_.Trace(v);}
    PlanningChildrenView<const Expression> children() const override {return member_view(fields_.get<0>());}
    Ptr input() const override {return children()[0];}
    Ptr offset() const override {return children()[1];}
    Ptr default_value() const override {return children()[2];}
    bool ignore_nulls() const override { return false; }
    duckdb::LogicalType data_type() const override { return input()->data_type(); }
    bool nullable() const override { return true; }
    std::string node_name() const override { return "OffsetDescriptionFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children c) const override { return make<Offset>(c.at(0), c.at(1), c.at(2)); }
private: PlanningFields<StoredChildren> fields_;
};
auto unspecified() { return make<UnspecifiedFrame>(); }
auto rows() { return make<SpecifiedWindowFrame>(RowFrame, make<UnboundedPreceding>(), make<CurrentRow>()); }
auto whole() { return make<SpecifiedWindowFrame>(RowFrame, make<UnboundedPreceding>(), make<UnboundedFollowing>()); }
struct Fixture {
    duckdb::DuckDB database{nullptr}; duckdb::Connection connection{database};
    PlanningBorrow<const AttributeReference> a = make<AttributeReference>("a", duckdb::LogicalType::BIGINT);
    PlanningBorrow<const LocalRelation> data = make<LocalRelation>(LogicalPlan::Attributes{a});
    lemo::CatalystExpressionCompiler compiler{connection, AttributeSeq(LogicalPlan::Attributes{a})};
    PlanningBorrow<const ResolveWindowFrame> frame=make<ResolveWindowFrame>(); PlanningBorrow<const ResolveWindowOrder> order=make<ResolveWindowOrder>();
    SortOrder::Ordering ordered() { return {compiler.bind_order(make<SortOrder>(a, SortDirection::ascending()))}; }
    auto spec(SortOrder::Ordering order = {}, PlanningBorrow<const WindowFrame> frame = unspecified()) {
        return make<WindowSpecDefinition>(Expression::Children{a}, std::move(order), std::move(frame));
    }
    auto plan(Expression::Ptr function, PlanningBorrow<const WindowSpecDefinition> spec) {
        return make<Project>(Project::ProjectList{make<Alias>(make<WindowExpression>(std::move(function),std::move(spec)), "result")}, data);
    }
};
auto window(const LogicalPlan::Ptr &plan) {
    return cast<const WindowExpression>(cast<const Alias>(cast<const Project>(plan)->project_list()[0])->child());
}
template<class F> AnalysisException error(F action, const std::string &condition) {
    try { action(); } catch (const AnalysisException &e) { check(e.condition == condition && e.sql_state.empty(), "source legacy error identity"); return e; }
    throw std::runtime_error("expected source analysis error");
}
void defaults() {
    Fixture f;
    auto generic = f.plan(f.a, f.spec());
    auto all = f.frame->apply(generic);
    check(window(all)->window_spec()->frame_specification()->fast_equals(*whole()), "without ORDER default is full ROWS frame");
    check(f.order->apply(all) == all, "ordinary expression does not acquire WindowFunction order requirement");
    auto ordered = f.plan(f.a, f.spec(f.ordered()));
    auto resolved = f.frame->apply(ordered);
    const auto frame = cast<const SpecifiedWindowFrame>(window(resolved)->window_spec()->frame_specification());
    check(frame && frame->frame_type() == RangeFrame && dynamic_cast<const UnboundedPreceding *>(frame->lower().operator->()) &&
        dynamic_cast<const CurrentRow *>(frame->upper().operator->()), "with ORDER default is RANGE to current row");
    check(window(resolved)->window_spec()->partition_spec()[0] == f.a &&
        window(resolved)->window_spec()->order_spec()[0] == window(ordered)->window_spec()->order_spec()[0], "frame insertion retains partition and native bound order");
    auto pending = f.plan(make<UnresolvedAttribute>(std::vector<std::string>{"pending"}), f.spec());
    check(f.frame->apply(pending) == pending, "generic unresolved function does not receive default frame");
    auto required = make<Function>(Expression::Children{make<UnresolvedAttribute>(std::vector<std::string>{"pending"})}, rows());
    auto early = window(f.frame->apply(f.plan(required, f.spec())));
    check(!required->resolved() && early->window_spec()->frame_specification()->fast_equals(*rows()), "required frame inserted before function resolves");
    auto explicit_frame = f.plan(f.a, f.spec(f.ordered(), whole()));
    check(f.frame->apply(explicit_frame) == explicit_frame, "explicit ordinary frame retained");
    const TreeNodeTag<int> tag{"window_resolution_fixture"}; ordered->set_tag_value(tag, 5);
    auto tagged = f.frame->apply(ordered);
    check(tagged->get_tag_value(tag) == 5 && !tagged->analyzed() && cast<const Project>(tagged)->project_list()[0]->expr_id() == ordered->project_list()[0]->expr_id(), "plan tags/output identity and no early analyzed flag");
    generic->set_analyzed(); check(f.frame->apply(generic) == generic, "frame rule skips analyzed plan");
}
void required_and_order() {
    Fixture f;
    auto rank = make<Rank>();
    auto missing = f.plan(rank, f.spec());
    error([&] { f.order->apply(missing); }, "_LEGACY_ERROR_TEMP_1037");
    for(const auto exclusion:{WindowFrameExclusion::CurrentRow,WindowFrameExclusion::Group,WindowFrameExclusion::Ties}) {
        auto excluded=rows()->with_exclusion(exclusion);
        auto invalid=f.plan(rank,f.spec(f.ordered(),excluded));
        error([&] { f.frame->apply(invalid); }, "_LEGACY_ERROR_TEMP_1036");
    }
    auto wrong = f.plan(rank, f.spec(f.ordered(), whole()));
    auto mismatch = error([&] { f.frame->apply(wrong); }, "_LEGACY_ERROR_TEMP_1036");
    check(mismatch.parameters.count("wf") && mismatch.parameters.count("required"), "frame mismatch source parameters");
    auto waiting = f.plan(rank, f.spec(f.ordered()));
    check(f.order->apply(waiting) == waiting, "RankLike order waits for resolved spec including frame");
    auto with_frame = f.frame->apply(waiting);
    check(window(with_frame)->window_spec()->resolved(), "required ROWS frame with actual DuckDB ordering proof resolves");
    auto ordered = f.order->apply(with_frame);
    const auto bound = cast<const Rank>(window(ordered)->window_function());
    check(bound && bound->children().size() == 1 && bound->children()[0] == f.a &&
        window(ordered)->window_spec() == window(with_frame)->window_spec(), "RankLike withOrder receives exact order key expressions");
    check(f.order->apply(ordered)->fast_equals(*ordered) && f.frame->apply(ordered) == ordered, "rank order and required frame stable");
    auto no_required = make<Function>(Expression::Children{}, unspecified());
    auto allowed = f.plan(no_required, f.spec(f.ordered(), whole()));
    check(f.frame->apply(allowed) == allowed, "function with unspecified requirement allows explicit frame");
    allowed->set_analyzed(); check(f.order->apply(allowed) == allowed, "order rule skips analyzed plan");
}
void offset_frames() {
    Fixture f;
    auto offset = make<Literal>(duckdb::Value::BIGINT(2));
    auto function = make<Offset>(f.a, offset, make<Literal>(duckdb::Value::BIGINT(0)));
    auto raw = f.plan(function, f.spec(f.ordered()));
    auto inserted = window(f.frame->apply(raw));
    auto frame = cast<const SpecifiedWindowFrame>(inserted->window_spec()->frame_specification());
    check(frame && frame->lower() == offset && frame->upper() == offset && frame->frame_type() == RowFrame,
        "offset fake frame preserves exact offset expression in both boundaries");
    auto native_frame = f.compiler.bind_window_frame(frame);
    check(native_frame->resolved() && native_frame->native_comparison(), "offset comparison fact is produced by DuckDB");
    auto matching = f.plan(function, f.spec(f.ordered(), native_frame));
    check(f.frame->apply(matching) == matching, "backend comparison annotation does not change required frame structural match");
    Origin origin; origin.line = 31;
    auto invalid = CurrentOrigin::with_origin(origin, [&] { return f.plan(function, f.spec(f.ordered(), whole())); });
    auto rejected = error([&] { f.frame->apply(invalid); }, "_LEGACY_ERROR_TEMP_1035");
    check(rejected.origin.line == 31 && rejected.parameters.at("prettyName") == function->pretty_name(), "offset-specific error precedes generic mismatch with origin");
    auto unordered = f.plan(function, f.spec({}, native_frame));
    error([&] { f.order->apply(unordered); }, "_LEGACY_ERROR_TEMP_1037");
}
} // namespace

TEST(CatalystWindowResolution, Defaults) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { defaults(); });
}

TEST(CatalystWindowResolution, RequiredAndOrder) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { required_and_order(); });
}

TEST(CatalystWindowResolution, OffsetFrames) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { offset_frames(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
