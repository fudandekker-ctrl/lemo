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
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/analysis/analyzer.hpp"
#include "lemo/catalyst/analysis/keep_legacy_outputs.hpp"
#include "lemo/catalyst/plans/logical/v2_commands.hpp"
#include "lemo/execution/planning_heap.hpp"
namespace {
using namespace lemo::catalyst;
template<class T,class... Args>auto make(Args&&... args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto planning_cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
using Plan = LogicalPlan::Ptr;
using Attributes = LogicalPlan::Attributes;
void check(bool b, const char *message) { if (!b) throw std::runtime_error(message); }
auto leaf() { return make<OneRowRelation>(); }
void names(const Plan &plan, const std::vector<std::string> &expected) {
    const auto output = plan->output(); check(output.size() == expected.size(), "output width");
    for (size_t i = 0; i < output.size(); ++i) check(output[i]->name() == expected[i], "output name");
}
void preserved(const AttributePtr &before, const AttributePtr &after) {
    check(before->expr_id() == after->expr_id() && before->data_type() == after->data_type() && before->nullable() == after->nullable() &&
          before->metadata() == after->metadata() && before->qualifier() == after->qualifier() &&
          before->type_annotations() == after->type_annotations(), "renaming preserves full attribute identity and type facts");
}
template<class F> void rejects(F f) {
    try { f(); throw std::runtime_error("malformed output accepted"); }
    catch (const std::logic_error &) {}
}
class OtherCommand final : public LeafCommand {
    struct GCArgs{PreparedOrigin origin;LeafLike<Command>::PreparedChildren children;std::tuple<>fields;};friend struct NodeFactory<OtherCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {capture_origin(),prepare_children(access,{}),{}};}
public:
    OtherCommand(PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafCommand(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{LeafCommand::Trace(v);fields_.Trace(v);}
    std::string node_name() const override { return "OtherCommandFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const LogicalPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions e) const override { if (!e.empty()) throw std::invalid_argument("no fields"); return make<OtherCommand>(); }
    Ptr copy_with_children(Children c) const override { if (!c.empty()) throw std::invalid_argument("leaf"); return make<OtherCommand>(); }
private:PlanningFields<>fields_;
};
void descriptors() {
    auto child = leaf();
    auto tables = make<ShowTables>(child, "tbl*");
    auto namespaces = make<ShowNamespaces>(child, std::nullopt);
    auto describe = make<DescribeNamespace>(child, true);
    auto properties = make<ShowTableProperties>(child, "owner");
    names(tables, {"namespace", "tableName", "isTemporary"}); names(namespaces, {"namespace"});
    names(describe, {"info_name", "info_value"}); names(properties, {"key", "value"});
    check(tables->output().at(2)->data_type() == duckdb::LogicalType::BOOLEAN && !tables->output().at(2)->nullable(), "native bool descriptor");
    check(!describe->output().at(0)->nullable() && describe->output().at(1)->nullable() &&
          describe->output().at(0)->metadata().get<std::string>("comment") == "name of the namespace info" &&
          describe->output().at(1)->metadata().get<std::string>("comment") == "value of the namespace info", "native strings, source nullability and comments");
    auto fresh = make<ShowTables>(child, "tbl*");
    check(tables->output().at(0)->expr_id() != fresh->output().at(0)->expr_id(), "source default outputs get fresh IDs per construction");
    for (const Plan &plan : {Plan(tables), Plan(namespaces), Plan(describe), Plan(properties)}) {
        check(plan->tree_pattern_bits().contains_pattern(TreePattern::COMMAND) && plan->produced_attributes().size() == plan->output().size(), "command output authority and pattern");
        check(plan->expressions().size() == plan->output().size(), "case-class output fields participate in expression traversal");
        auto copy = plan->clone(); check(copy->fast_equals(*plan) && copy->hash_code() == plan->hash_code(), "full descriptor equality/hash across clone");
        auto replacement = make<SubqueryAlias>("ns", leaf());
        auto copied = plan->with_new_children({replacement});
        check(copied->children()[0] == replacement && copied->output().size() == plan->output().size(), "child replacement retains output");
        for (size_t i = 0; i < plan->output().size(); ++i) preserved(plan->output()[i], copied->output()[i]);
        auto renamed = plan->map_expressions([](const Expression::Ptr &e) -> Expression::Ptr {
            const auto a = planning_cast<const Attribute>(e);
            return a->with_name("mapped");
        });
        for (const auto &a : renamed->output()) check(a->name() == "mapped", "output expression reconstruction");
        check(!renamed->fast_equals(*plan), "output participates in structural identity");
    }
    auto table_copy = planning_cast<const ShowTables>(tables->with_new_children({leaf()}));
    auto describe_copy = planning_cast<const DescribeNamespace>(describe->with_new_children({leaf()}));
    auto property_copy = planning_cast<const ShowTableProperties>(properties->with_new_children({leaf()}));
    check(table_copy->pattern() == "tbl*" && describe_copy->extended() && property_copy->property_key() == "owner", "all source payload survives child copies");
}
void rewrite_contract() {
    auto child = leaf(); auto rule=make<KeepLegacyOutputs>(true);
    auto tables = make<ShowTables>(child, "t*");
    auto namespace_plan = make<ShowNamespaces>(child, std::nullopt);
    auto describe = make<DescribeNamespace>(child, false);
    auto all_properties = make<ShowTableProperties>(child, std::nullopt);
    auto property = make<ShowTableProperties>(child, std::string{});
    for (const Plan &plan : {Plan(tables), Plan(namespace_plan), Plan(describe), Plan(all_properties), Plan(property)})
        check(make<KeepLegacyOutputs>()->apply(plan) == plan, "legacy disabled returns same plan");
    names(rule->apply(tables), {"database", "tableName", "isTemporary"});
    names(rule->apply(namespace_plan), {"databaseName"});
    names(rule->apply(describe), {"database_description_item", "database_description_value"});
    check(rule->apply(all_properties) == all_properties, "without key source properties untouched");
    auto one_property = rule->apply(property); names(one_property, {"value"});
    check(!property->output().empty() && one_property->output().at(0) == property->output().back(), "defined empty key still selects exact last output object");
    auto custom = make<AttributeReference>("custom", duckdb::LogicalType::VARCHAR, false,
        MetadataBuilder().put("comment", std::string("retained")).build(), ExprId::new_expr_id(), std::vector<std::string>{"cat", "ns"});
    auto qualified = namespace_plan->with_output({custom});
    auto renamed = rule->apply(qualified); names(renamed, {"databaseName"}); preserved(custom, renamed->output().at(0));
    check(rule->apply(renamed)->fast_equals(*renamed), "repeated rename structurally stable");
    auto nested = make<DescribeNamespace>(tables, true);
    auto rewritten = rule->apply(nested); names(rewritten, {"database_description_item", "database_description_value"});
    names(rewritten->children()[0], {"database", "tableName", "isTemporary"});
    auto marked = make<ShowNamespaces>(child, std::nullopt); marked->set_analyzed();
    check(rule->apply(marked) == marked, "analyzed subtree skipped");
    auto unrelated = make<OtherCommand>(); check(rule->apply(unrelated) == unrelated, "other command unchanged");
    check(rule->apply(child) == child, "COMMAND pruning leaves ordinary plan");
    rejects([&] { rule->apply(tables->with_output({custom})); });
    rejects([&] { rule->apply(namespace_plan->with_output({})); });
    rejects([&] { rule->apply(describe->with_output({custom})); });
    rejects([&] { rule->apply(property->with_output({})); });
}
class Host final : public Analyzer {
    struct GCArgs{BaseGCArgs base;};friend struct NodeFactory<Host>;
    static GCArgs prepare(PlanningOwnerAccess &access,bool enabled){return {prepare_base(access,{},config(enabled))};}
public:
    Host(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Analyzer(access,std::move(args.base)){}
    Batch actual_batch() const { return keep_legacy_outputs_batch(); }
    void check_analysis0(const Ptr &) const override { throw UnsupportedAnalysisPath("command batch fixture has no full checks"); }
protected:
    std::vector<Batch> batches() const override { return {keep_legacy_outputs_batch()}; }
    bool is_view(const std::vector<std::string> &) const override { throw UnsupportedAnalysisPath("command batch fixture has no views"); }
private:
    static AnalyzerSettings config(bool enabled) {
        AnalyzerSettings settings; settings.legacy_keep_command_output_schema = enabled; settings.rule_executor.testing = true; return settings;
    }
};
void batch_contract() {
    auto host=make<Host>(true);const auto batch=host->actual_batch();
    check(batch.name == "Keep Legacy Outputs" && batch.strategy.kind == Host::Strategy::Kind::Once && batch.rules.size() == 1 &&
          batch.rules[0]->rule_name() == "org.apache.spark.sql.catalyst.analysis.KeepLegacyOutputs", "actual source Once batch");
    auto input = make<ShowTables>(leaf(), std::nullopt);
    auto result = AnalysisHelperContext::mark_in_analyzer([&] { return host->execute(input); });
    names(result, {"database", "tableName", "isTemporary"});
    check(!result->analyzed() && !AnalysisHelperContext::in_analyzer(), "batch neither accepts plan nor leaks analyzer scope");
    check(make<Host>(false)->execute(input) == input, "Analyzer query configuration reaches actual rule");
}
} // namespace

TEST(KeepLegacyOutputs, Descriptors) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { descriptors(); });
}

TEST(KeepLegacyOutputs, RewriteContract) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { rewrite_contract(); });
}

TEST(KeepLegacyOutputs, BatchContract) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { batch_contract(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
