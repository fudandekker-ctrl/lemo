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
#include "cspark/catalyst/analysis/resolve_window_frame.hpp"
#include "cspark/catalyst/analysis/resolve_window_order.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include "cspark/catalyst/expressions/window_functions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
// All three fixture functions describe analysis only; none provides a native callable or state.
class Function final : public UnevaluableExpression<Expression>, public WindowFunction {
public:
    Function(Children children, std::shared_ptr<const WindowFrame> frame) : children_(std::move(children)), frame_(std::move(frame)) {}
    const Children &children() const override { return children_; }
    std::shared_ptr<const WindowFrame> frame() const override { return frame_; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BIGINT; }
    bool nullable() const override { return true; }
    std::string node_name() const override { return "WindowDescriptionFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &e) const override { return frame_->fast_equals(*static_cast<const Function &>(e).frame_); }
    size_t parameter_hash() const override { return frame_->hash_code(); }
    Ptr copy_with_children(Children c) const override { return std::make_shared<Function>(std::move(c), frame_); }
private:
    const Children children_; const std::shared_ptr<const WindowFrame> frame_;
};
class Rank final : public UnevaluableExpression<Expression>, public RankLike {
public:
    explicit Rank(Children children = {}) : children_(std::move(children)) {}
    const Children &children() const override { return children_; }
    std::shared_ptr<const RankLike> with_order(const Children &children) const override { return std::make_shared<Rank>(children); }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BIGINT; }
    bool nullable() const override { return false; }
    std::string node_name() const override { return "RankDescriptionFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children c) const override { return std::make_shared<Rank>(std::move(c)); }
private: const Children children_;
};
class Offset final : public UnevaluableExpression<Expression>, public FrameLessOffsetWindowFunction {
public:
    Offset(Ptr input, Ptr offset, Ptr value) : children_{std::move(input), std::move(offset), std::move(value)} {}
    const Children &children() const override { return children_; }
    const Ptr &input() const override { return children_[0]; }
    const Ptr &offset() const override { return children_[1]; }
    const Ptr &default_value() const override { return children_[2]; }
    bool ignore_nulls() const override { return false; }
    duckdb::LogicalType data_type() const override { return input()->data_type(); }
    bool nullable() const override { return true; }
    std::string node_name() const override { return "OffsetDescriptionFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children c) const override { return std::make_shared<Offset>(c[0], c[1], c[2]); }
private: const Children children_;
};
auto unspecified() { return std::make_shared<UnspecifiedFrame>(); }
auto rows() { return std::make_shared<SpecifiedWindowFrame>(RowFrame, std::make_shared<UnboundedPreceding>(), std::make_shared<CurrentRow>()); }
auto whole() { return std::make_shared<SpecifiedWindowFrame>(RowFrame, std::make_shared<UnboundedPreceding>(), std::make_shared<UnboundedFollowing>()); }
struct Fixture {
    duckdb::DuckDB database{nullptr}; duckdb::Connection connection{database};
    std::shared_ptr<AttributeReference> a = std::make_shared<AttributeReference>("a", duckdb::LogicalType::BIGINT);
    std::shared_ptr<LocalRelation> data = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a});
    cspark::CatalystExpressionCompiler compiler{connection, AttributeSeq(LogicalPlan::Attributes{a})};
    ResolveWindowFrame frame; ResolveWindowOrder order;
    SortOrder::Ordering ordered() { return {compiler.bind_order(std::make_shared<SortOrder>(a, SortDirection::ascending()))}; }
    auto spec(SortOrder::Ordering order = {}, std::shared_ptr<const WindowFrame> frame = unspecified()) {
        return std::make_shared<WindowSpecDefinition>(Expression::Children{a}, std::move(order), std::move(frame));
    }
    auto plan(Expression::Ptr function, std::shared_ptr<const WindowSpecDefinition> spec) {
        return std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(std::make_shared<WindowExpression>(std::move(function),std::move(spec)), "result")}, data);
    }
};
auto window(const LogicalPlan::Ptr &plan) {
    return std::dynamic_pointer_cast<const WindowExpression>(std::dynamic_pointer_cast<const Alias>(std::dynamic_pointer_cast<const Project>(plan)->project_list()[0])->child());
}
template<class F> AnalysisException error(F action, const std::string &condition) {
    try { action(); } catch (const AnalysisException &e) { check(e.condition == condition && e.sql_state.empty(), "source legacy error identity"); return e; }
    throw std::runtime_error("expected source analysis error");
}
void defaults() {
    Fixture f;
    auto generic = f.plan(f.a, f.spec());
    auto all = f.frame.apply(generic);
    check(window(all)->window_spec()->frame_specification()->fast_equals(*whole()), "without ORDER default is full ROWS frame");
    check(f.order.apply(all) == all, "ordinary expression does not acquire WindowFunction order requirement");
    auto ordered = f.plan(f.a, f.spec(f.ordered()));
    auto resolved = f.frame.apply(ordered);
    const auto frame = std::dynamic_pointer_cast<const SpecifiedWindowFrame>(window(resolved)->window_spec()->frame_specification());
    check(frame && frame->frame_type() == RangeFrame && dynamic_cast<const UnboundedPreceding *>(frame->lower().get()) &&
        dynamic_cast<const CurrentRow *>(frame->upper().get()), "with ORDER default is RANGE to current row");
    check(window(resolved)->window_spec()->partition_spec()[0] == f.a &&
        window(resolved)->window_spec()->order_spec()[0] == window(ordered)->window_spec()->order_spec()[0], "frame insertion retains partition and native bound order");
    auto pending = f.plan(std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"pending"}), f.spec());
    check(f.frame.apply(pending) == pending, "generic unresolved function does not receive default frame");
    auto required = std::make_shared<Function>(Expression::Children{std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"pending"})}, rows());
    auto early = window(f.frame.apply(f.plan(required, f.spec())));
    check(!required->resolved() && early->window_spec()->frame_specification()->fast_equals(*rows()), "required frame inserted before function resolves");
    auto explicit_frame = f.plan(f.a, f.spec(f.ordered(), whole()));
    check(f.frame.apply(explicit_frame) == explicit_frame, "explicit ordinary frame retained");
    const TreeNodeTag<int> tag{"window_resolution_fixture"}; ordered->set_tag_value(tag, 5);
    auto tagged = f.frame.apply(ordered);
    check(tagged->get_tag_value(tag) == 5 && !tagged->analyzed() && std::dynamic_pointer_cast<const Project>(tagged)->project_list()[0]->expr_id() == ordered->project_list()[0]->expr_id(), "plan tags/output identity and no early analyzed flag");
    generic->set_analyzed(); check(f.frame.apply(generic) == generic, "frame rule skips analyzed plan");
}
void required_and_order() {
    Fixture f;
    auto rank = std::make_shared<Rank>();
    auto missing = f.plan(rank, f.spec());
    error([&] { f.order.apply(missing); }, "_LEGACY_ERROR_TEMP_1037");
    auto wrong = f.plan(rank, f.spec(f.ordered(), whole()));
    auto mismatch = error([&] { f.frame.apply(wrong); }, "_LEGACY_ERROR_TEMP_1036");
    check(mismatch.parameters.count("wf") && mismatch.parameters.count("required"), "frame mismatch source parameters");
    auto waiting = f.plan(rank, f.spec(f.ordered()));
    check(f.order.apply(waiting) == waiting, "RankLike order waits for resolved spec including frame");
    auto with_frame = f.frame.apply(waiting);
    check(window(with_frame)->window_spec()->resolved(), "required ROWS frame with actual DuckDB ordering proof resolves");
    auto ordered = f.order.apply(with_frame);
    const auto bound = std::dynamic_pointer_cast<const Rank>(window(ordered)->window_function());
    check(bound && bound->children().size() == 1 && bound->children()[0] == f.a &&
        window(ordered)->window_spec() == window(with_frame)->window_spec(), "RankLike withOrder receives exact order key expressions");
    check(f.order.apply(ordered)->fast_equals(*ordered) && f.frame.apply(ordered) == ordered, "rank order and required frame stable");
    auto no_required = std::make_shared<Function>(Expression::Children{}, unspecified());
    auto allowed = f.plan(no_required, f.spec(f.ordered(), whole()));
    check(f.frame.apply(allowed) == allowed, "function with unspecified requirement allows explicit frame");
    allowed->set_analyzed(); check(f.order.apply(allowed) == allowed, "order rule skips analyzed plan");
}
void offset_frames() {
    Fixture f;
    auto offset = std::make_shared<Literal>(duckdb::Value::BIGINT(2));
    auto function = std::make_shared<Offset>(f.a, offset, std::make_shared<Literal>(duckdb::Value::BIGINT(0)));
    auto raw = f.plan(function, f.spec(f.ordered()));
    auto inserted = window(f.frame.apply(raw));
    auto frame = std::dynamic_pointer_cast<const SpecifiedWindowFrame>(inserted->window_spec()->frame_specification());
    check(frame && frame->lower() == offset && frame->upper() == offset && frame->frame_type() == RowFrame,
        "offset fake frame preserves exact offset expression in both boundaries");
    auto native_frame = f.compiler.bind_window_frame(frame);
    check(native_frame->resolved() && native_frame->native_comparison(), "offset comparison fact is produced by DuckDB");
    auto matching = f.plan(function, f.spec(f.ordered(), native_frame));
    check(f.frame.apply(matching) == matching, "backend comparison annotation does not change required frame structural match");
    Origin origin; origin.line = 31;
    auto invalid = CurrentOrigin::with_origin(origin, [&] { return f.plan(function, f.spec(f.ordered(), whole())); });
    auto rejected = error([&] { f.frame.apply(invalid); }, "_LEGACY_ERROR_TEMP_1035");
    check(rejected.origin.line == 31 && rejected.parameters.at("prettyName") == function->pretty_name(), "offset-specific error precedes generic mismatch with origin");
    auto unordered = f.plan(function, f.spec({}, native_frame));
    error([&] { f.order.apply(unordered); }, "_LEGACY_ERROR_TEMP_1037");
}
} // namespace
int main() {
    try { defaults(); required_and_order(); offset_frames(); }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
    return 0;
}
