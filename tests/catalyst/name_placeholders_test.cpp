#include "cspark/catalyst/analysis/resolve_expressions_with_name_placeholders.hpp"
#include "cspark/catalyst/analysis/resolve_aliases.hpp"
#include "cspark/catalyst/analysis/unresolved_alias.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/analysis/unresolved_extract_value.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/expressions/complex_type_creator.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <duckdb.hpp>
#include <iostream>
namespace {
using namespace cspark::catalyst;
using E = Expression::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
std::shared_ptr<const Literal> literal(const std::string &s) { return std::make_shared<Literal>(duckdb::Value(s)); }
std::string name(const E &e) { return dynamic_cast<const Literal &>(*e).value().GetValue<std::string>(); }
std::shared_ptr<const LocalRelation> input() { return std::make_shared<LocalRelation>(LogicalPlan::Attributes{}); }
std::shared_ptr<const Project> project(E e) {
    return std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(std::move(e), "result")}, input());
}
E value(const LogicalPlan::Ptr &p) {
    return dynamic_cast<const Alias &>(*dynamic_cast<const Project &>(*p).project_list()[0]).child();
}
// Domain probe only: no ArraysZip implementation or execution claim.
class UnsupportedArraysZipDomain final : public LeafExpression {
public:
    bool resolved() const override { return false; }
    bool nullable() const override { return true; }
    duckdb::LogicalType data_type() const override { throw std::logic_error("unported ArraysZip type"); }
    std::string node_name() const override { return "UnportedDomainProbe"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override { return std::make_shared<UnsupportedArraysZipDomain>(); }
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::ARRAYS_ZIP}; }
};
class Resolution final : public RuleExecutor<LogicalPlan> {
public:
    std::string name() const override { return "NameResolutionComponents"; }
protected:
    std::vector<Batch> batches() const override {
        return {{"Source resolution components", fixed_point(10, true),
            {std::make_shared<ResolveExpressionsWithNamePlaceholders>(), std::make_shared<ResolveAliases>(nullptr, false)}}};
    }
};
void factories() {
    auto placeholder = NamePlaceholder::instance();
    check(!placeholder->resolved() && !placeholder->nullable() && !placeholder->foldable() &&
          placeholder->data_type() == duckdb::LogicalType::VARCHAR && placeholder->clone()->fast_equals(*placeholder), "source unevaluable singleton name descriptor");
    auto missing = std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"catalog", "field"});
    auto extraction = std::make_shared<UnresolvedExtractValue>(missing, literal("nested"));
    auto unresolved = std::make_shared<UnresolvedAlias>(std::make_shared<Literal>(duckdb::Value(9)));
    auto alias = std::make_shared<Alias>(missing, "explicit");
    auto attr = std::make_shared<AttributeReference>("native", duckdb::LogicalType::INTEGER);
    auto schema = duckdb::LogicalType::STRUCT({{"member", duckdb::LogicalType::INTEGER}});
    auto parent = std::make_shared<AttributeReference>("parent", schema);
    auto named_field = std::make_shared<GetStructField>(parent, 0, "shown");
    auto unnamed_field = std::make_shared<GetStructField>(parent, 0);
    auto structure = CreateStruct::apply({missing, extraction, alias, attr, unresolved, named_field, unnamed_field});
    auto names = structure->name_exprs();
    check(name(names[0]) == "field" && names[1] == extraction->extraction() && name(names[2]) == "explicit" &&
          name(names[3]) == "native" && names[4] == placeholder && name(names[5]) == "shown" && name(names[6]) == "col7", "source ordered factory cases and positional fallback");
    check(structure->val_exprs() == Expression::Children({missing, extraction, alias, attr, unresolved, named_field, unnamed_field}), "factory preserves exact value identities");
    auto pretty = CreateStruct::create({attr});
    check(pretty->pretty_name() == "struct" && pretty->get_tag_value(CreateNamedStruct::FUNC_ALIAS) == std::optional<std::string>("struct"), "source user-call alias tag");
    check(CreateStruct::apply({})->children().empty(), "empty factory is a descriptor, not a native empty struct support claim");
}
void rule_and_composition() {
    ResolveExpressionsWithNamePlaceholders rule;
    auto placeholder = NamePlaceholder::instance();
    auto a = std::make_shared<AttributeReference>("resolved", duckdb::LogicalType::INTEGER);
    auto unresolved = std::make_shared<UnresolvedAlias>(std::make_shared<Literal>(duckdb::Value(7)));
    auto constant = std::make_shared<Literal>(duckdb::Value(3));
    auto raw = std::make_shared<CreateNamedStruct>(Expression::Children{placeholder, a, placeholder, unresolved, placeholder, constant, literal("keep"), a});
    auto result = std::dynamic_pointer_cast<const CreateNamedStruct>(value(rule.apply(project(raw))));
    check(name(result->children()[0]) == "resolved" && result->children()[1] == a && result->children()[2] == placeholder &&
          result->children()[4] == placeholder && name(result->children()[6]) == "keep", "only resolved NamedExpression values replace paired placeholders");
    bool zip_rejected = false;
    try { (void)rule.apply(project(std::make_shared<UnsupportedArraysZipDomain>())); }
    catch (const UnsupportedAnalysisPath &e) { zip_rejected = std::string(e.what()).find("ArraysZip") != std::string::npos; }
    check(zip_rejected, "unported source domain explicitly rejects rather than becoming an empty rule");
    auto leaf = input(); check(rule.apply(leaf) == leaf, "source patterns prune unrelated plan");
    auto analyzed = project(raw); analyzed->set_analyzed(); check(rule.apply(analyzed) == analyzed, "source AnalysisHelper analyzed protection");
    auto composed = Resolution().execute(project(CreateStruct::apply({unresolved})));
    auto structure = std::dynamic_pointer_cast<const CreateNamedStruct>(value(composed));
    check(name(structure->children()[0]) == "7" && structure->val_exprs()[0]->resolved(), "real ResolveAliases then next fixed-point name resolution");
    // A paired name is metadata for native binding, not a framework-evaluated value.
    duckdb::DuckDB database(nullptr); duckdb::Connection connection(database);
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    auto bound = compiler.bind_named_struct(structure);
    check(bound->resolved(), "resolved field names allow native struct binding");
    check(value(rule.apply(project(bound))) == bound, "already resolved native structure is not reconstructed or stripped of binding");
    auto actual = compiler.evaluate_constant(bound);
    auto expected = connection.Query("SELECT struct_pack(\"7\" := 7)");
    check(!expected->HasError(), "independent native SQL result");
    auto expected_chunk = expected->Fetch();
    check(expected_chunk && expected_chunk->size() == 1 && actual == expected_chunk->GetValue(0, 0), "name resolution to DuckDB binding and native result");
    bool rejected = false;
    try { (void)compiler.compile(placeholder); } catch (const std::exception &) { rejected = true; }
    check(rejected, "unresolved placeholder cannot execute in the native engine");
}
}
int main() {
    try { factories(); rule_and_composition(); std::cout << "name placeholder contracts passed\n"; return 0; }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
