#include "gtest_runner.hpp"
#include "lemo/catalyst/analysis/resolve_expressions_with_name_placeholders.hpp"
#include "lemo/catalyst/analysis/resolve_aliases.hpp"
#include "lemo/catalyst/analysis/unresolved_alias.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/analysis/unresolved_extract_value.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <duckdb.hpp>
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
template<class T,class... Args>auto make(Args&&... args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto planning_cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
using E = Expression::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
PlanningBorrow<const Literal> literal(const std::string &s) { return make<Literal>(duckdb::Value(s)); }
std::string name(const E &e) { return dynamic_cast<const Literal &>(*e).value().GetValue<std::string>(); }
PlanningBorrow<const LocalRelation> input() { return make<LocalRelation>(LogicalPlan::Attributes{}); }
PlanningBorrow<const Project> project(E e) {
    return make<Project>(Project::ProjectList{make<Alias>(std::move(e), "result")}, input());
}
E value(const LogicalPlan::Ptr &p) {
    return dynamic_cast<const Alias &>(*dynamic_cast<const Project &>(*p).project_list()[0]).child();
}
// Domain probe only: no ArraysZip implementation or execution claim.
class UnsupportedArraysZipDomain final : public LeafExpression {
    struct GCArgs{PreparedOrigin origin;LeafLike<Expression>::PreparedChildren children;std::tuple<>fields;};friend struct NodeFactory<UnsupportedArraysZipDomain>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {capture_origin(),prepare_children(access,{}),{}};}
public:
    UnsupportedArraysZipDomain(PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafExpression(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{LeafExpression::Trace(v);fields_.Trace(v);}
    bool resolved() const override { return false; }
    bool nullable() const override { return true; }
    duckdb::LogicalType data_type() const override { throw std::logic_error("unported ArraysZip type"); }
    std::string node_name() const override { return "UnportedDomainProbe"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override { return make<UnsupportedArraysZipDomain>(); }
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::ARRAYS_ZIP}; }
private:PlanningFields<>fields_;
};
class Resolution final : public RuleExecutor<LogicalPlan> {
    struct GCArgs{std::tuple<>fields;};friend struct NodeFactory<Resolution>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{}};}
public:
    Resolution(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{RuleExecutor<LogicalPlan>::Trace(v);fields_.Trace(v);}
    std::string name() const override { return "NameResolutionComponents"; }
protected:
    std::vector<Batch> batches() const override {
        return {{"Source resolution components", fixed_point(10, true),
            {make<ResolveExpressionsWithNamePlaceholders>(), make<ResolveAliases>(PlanningBorrow<const CollationRulesRunner>{}, false)}}};
    }
private:PlanningFields<>fields_;
};
void factories() {
    auto placeholder = NamePlaceholder::instance();
    check(!placeholder->resolved() && !placeholder->nullable() && !placeholder->foldable() &&
          placeholder->data_type() == duckdb::LogicalType::VARCHAR && placeholder->clone()->fast_equals(*placeholder), "source unevaluable singleton name descriptor");
    auto missing = make<UnresolvedAttribute>(std::vector<std::string>{"catalog", "field"});
    auto extraction = make<UnresolvedExtractValue>(missing, literal("nested"));
    auto unresolved = make<UnresolvedAlias>(make<Literal>(duckdb::Value(9)));
    auto alias = make<Alias>(missing, "explicit");
    auto attr = make<AttributeReference>("native", duckdb::LogicalType::INTEGER);
    auto schema = duckdb::LogicalType::STRUCT({{"member", duckdb::LogicalType::INTEGER}});
    auto parent = make<AttributeReference>("parent", schema);
    auto named_field = make<GetStructField>(parent, 0, "shown");
    auto unnamed_field = make<GetStructField>(parent, 0);
    auto structure = CreateStruct::apply({missing, extraction, alias, attr, unresolved, named_field, unnamed_field});
    auto names = structure->name_exprs();
    check(name(names.at(0)) == "field" && names.at(1) == extraction->extraction() && name(names.at(2)) == "explicit" &&
          name(names.at(3)) == "native" && names.at(4) == placeholder && name(names.at(5)) == "shown" && name(names.at(6)) == "col7", "source ordered factory cases and positional fallback");
    check(structure->val_exprs() == Expression::Children({missing, extraction, alias, attr, unresolved, named_field, unnamed_field}), "factory preserves exact value identities");
    auto pretty = CreateStruct::create({attr});
    check(pretty->pretty_name() == "struct" && pretty->get_tag_value(CreateNamedStruct::FUNC_ALIAS) == std::optional<std::string>("struct"), "source user-call alias tag");
    check(CreateStruct::apply({})->children().empty(), "empty factory is a descriptor, not a native empty struct support claim");
}
void rule_and_composition() {
    auto rule=make<ResolveExpressionsWithNamePlaceholders>();
    auto placeholder = NamePlaceholder::instance();
    auto a = make<AttributeReference>("resolved", duckdb::LogicalType::INTEGER);
    auto unresolved = make<UnresolvedAlias>(make<Literal>(duckdb::Value(7)));
    auto constant = make<Literal>(duckdb::Value(3));
    auto raw = make<CreateNamedStruct>(Expression::Children{placeholder, a, placeholder, unresolved, placeholder, constant, literal("keep"), a});
    auto result = planning_cast<const CreateNamedStruct>(value(rule->apply(project(raw))));
    check(name(result->children()[0]) == "resolved" && result->children()[1] == a && result->children()[2] == placeholder &&
          result->children()[4] == placeholder && name(result->children()[6]) == "keep", "only resolved NamedExpression values replace paired placeholders");
    bool zip_rejected = false;
    try { (void)rule->apply(project(make<UnsupportedArraysZipDomain>())); }
    catch (const UnsupportedAnalysisPath &e) { zip_rejected = std::string(e.what()).find("ArraysZip") != std::string::npos; }
    check(zip_rejected, "unported source domain explicitly rejects rather than becoming an empty rule");
    auto leaf = input(); check(rule->apply(leaf) == leaf, "source patterns prune unrelated plan");
    auto analyzed = project(raw); analyzed->set_analyzed(); check(rule->apply(analyzed) == analyzed, "source AnalysisHelper analyzed protection");
    auto composed = make<Resolution>()->execute(project(CreateStruct::apply({unresolved})));
    auto structure = planning_cast<const CreateNamedStruct>(value(composed));
    check(name(structure->children()[0]) == "7" && structure->val_exprs().at(0)->resolved(), "real ResolveAliases then next fixed-point name resolution");
    // A paired name is metadata for native binding, not a framework-evaluated value.
    duckdb::DuckDB database(nullptr); duckdb::Connection connection(database);
    lemo::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    auto bound = compiler.bind_named_struct(structure);
    check(bound->resolved(), "resolved field names allow native struct binding");
    check(value(rule->apply(project(bound))) == bound, "already resolved native structure is not reconstructed or stripped of binding");
    auto actual = compiler.evaluate_constant(bound);
    auto expected = connection.Query("SELECT struct_pack(\"7\" := 7)");
    check(expected && !expected->HasError(), "independent native SQL result");
    auto expected_chunk = expected->Fetch();
    check(expected_chunk && expected_chunk->size() == 1 && expected_chunk->ColumnCount() == 1 && actual == expected_chunk->GetValue(0, 0), "name resolution to DuckDB binding and native result");
    bool rejected = false;
    try { (void)compiler.compile(placeholder); } catch (const std::exception &) { rejected = true; }
    check(rejected, "unresolved placeholder cannot execute in the native engine");
}
}

TEST(CatalystNamePlaceholders, Factories) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { factories(); });
}

TEST(CatalystNamePlaceholders, RuleAndComposition) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { rule_and_composition(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
