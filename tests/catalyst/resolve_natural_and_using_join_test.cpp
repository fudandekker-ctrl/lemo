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
#include "cspark/catalyst/analysis/resolve_natural_and_using_join.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include "cspark/catalyst/expressions/binary_comparison.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/expressions/metadata_attribute.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
const LogicalPlan::Resolver exact = [](const std::string &a, const std::string &b) { return a == b; };
const LogicalPlan::Resolver insensitive = [](std::string a, std::string b) {
    for (auto &c : a) if (c >= 'A' && c <= 'Z') c += 'a' - 'A';
    for (auto &c : b) if (c >= 'A' && c <= 'Z') c += 'a' - 'A';
    return a == b;
};
auto attribute(std::string name, std::string qualifier, duckdb::LogicalType type = duckdb::LogicalType::BIGINT) {
    return std::make_shared<AttributeReference>(std::move(name), type, false, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{std::move(qualifier)});
}
struct Fixture {
    std::shared_ptr<AttributeReference> lk = attribute("key", "l"), a = attribute("a", "l"), rk = attribute("key", "r"), b = attribute("b", "r");
    std::shared_ptr<LocalRelation> left = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a,lk});
    std::shared_ptr<LocalRelation> right = std::make_shared<LocalRelation>(LogicalPlan::Attributes{b,rk});
    ResolveNaturalAndUsingJoin rule{exact};
    auto using_join(JoinType::Ptr type, std::vector<std::string> keys = {"key"}) {
        return std::make_shared<Join>(left, right, std::make_shared<UsingJoin>(type, std::move(keys)));
    }
};
auto join_child(const LogicalPlan::Ptr &plan) { return std::dynamic_pointer_cast<const Join>(std::dynamic_pointer_cast<const Project>(plan)->child()); }
template<class F> AnalysisException missing(F action, const std::string &side, const std::string &name, const std::string &suggestion) {
    try { action(); } catch (const AnalysisException &e) {
        check(e.condition == "UNRESOLVED_USING_COLUMN_FOR_JOIN" && e.sql_state == "42703" && e.parameters.at("side") == side &&
            e.parameters.at("colName") == name && e.parameters.at("suggestion") == suggestion, "source USING diagnostic parameters"); return e;
    }
    throw std::runtime_error("missing expected USING error");
}
void join_variants() {
    Fixture f;
    std::vector<JoinType::Ptr> types{std::make_shared<Inner>(), std::make_shared<Cross>(), std::make_shared<LeftOuter>(),
        std::make_shared<RightOuter>(), std::make_shared<FullOuter>(), std::make_shared<LeftSemi>(), std::make_shared<LeftAnti>()};
    for (const auto &type : types) {
        auto input = f.using_join(type); input->set_tag_value(LogicalPlan::plan_id_tag, int64_t(77));
        auto project = std::dynamic_pointer_cast<const Project>(f.rule.apply(input));
        auto join = join_child(project);
        check(join && *join->join_type() == *type && join->left() == f.left && join->right() == f.right &&
            project->get_tag_value(LogicalPlan::plan_id_tag) == int64_t(77), "join wrapper removed, children/type and PLAN_ID retained");
        auto equality = std::dynamic_pointer_cast<const EqualTo>(*join->condition());
        check(equality && equality->left() == f.lk && equality->right() == f.rk && !equality->native_binding(), "keys form ordinary equality without forging native comparison proof");
        const auto output = project->output(), hidden = project->metadata_output();
        if (LeftExistence::unapply(type)) {
            check(output.size() == 2 && output[0]->expr_id() == f.lk->expr_id() && output[1]->expr_id() == f.a->expr_id() && hidden.empty(), "semi/anti output left keys then left unique columns");
        } else {
            check(output.size() == 3 && output[1]->expr_id() == f.a->expr_id() && output[2]->expr_id() == f.b->expr_id(), "key first then left/right unique columns");
            const bool left_nullable = bool(std::dynamic_pointer_cast<const RightOuter>(type) || std::dynamic_pointer_cast<const FullOuter>(type));
            const bool right_nullable = bool(std::dynamic_pointer_cast<const LeftOuter>(type) || std::dynamic_pointer_cast<const FullOuter>(type));
            check(output[1]->nullable() == left_nullable && output[2]->nullable() == right_nullable, "outer join unique-column nullability");
            if (std::dynamic_pointer_cast<const FullOuter>(type)) {
                auto alias = std::dynamic_pointer_cast<const Alias>(project->project_list()[0]);
                auto coalesce = std::dynamic_pointer_cast<const Coalesce>(alias->child());
                check(coalesce && coalesce->children()[0]->nullable() && coalesce->children()[1]->nullable() &&
                    output[0]->name() == "key" && output[0]->expr_id() != f.lk->expr_id() && output[0]->expr_id() != f.rk->expr_id() && hidden.size() == 2,
                    "full outer coalesces nullable keys under fresh Alias and retains both hidden keys");
            } else {
                const bool right_key = bool(std::dynamic_pointer_cast<const RightOuter>(type));
                check(output[0]->expr_id() == (right_key ? f.rk : f.lk)->expr_id() && !output[0]->nullable() && hidden.size() == 1 &&
                    hidden[0]->expr_id() == (right_key ? f.lk : f.rk)->expr_id(), "selected-side key identity and opposite hidden key");
            }
            for (const auto &hidden_key : hidden) check(MetadataColumnHelper(hidden_key).qualified_access_only(), "hidden keys only support qualified access");
        }
        check(f.rule.apply(project) == project && !project->analyzed(), "stable rewrite does not mark analysis complete");
    }
}
void conditions_and_names() {
    Fixture f;
    auto truth = std::make_shared<Literal>(duckdb::Value::BOOLEAN(true));
    JoinHint hint; hint.left_hint = HintInfo{BROADCAST};
    auto natural = std::make_shared<Join>(f.left, f.right, std::make_shared<NaturalJoin>(std::make_shared<Inner>()), truth, hint);
    auto natural_result = f.rule.apply(natural); auto join = join_child(natural_result);
    auto predicates = PredicateHelper::split_conjunctive_predicates(*join->condition());
    check(predicates.size() == 2 && predicates[0] == truth && std::dynamic_pointer_cast<const EqualTo>(predicates[1]) && join->hint() == hint,
        "natural condition precedes new equality and hint retained");
    auto using_input = std::make_shared<Join>(f.left, f.right, std::make_shared<UsingJoin>(std::make_shared<Inner>(), std::vector<std::string>{"key"}), truth);
    check(bool(std::dynamic_pointer_cast<const EqualTo>(*join_child(f.rule.apply(using_input))->condition())), "source USING branch supplies no existing condition");
    auto insensitive_result = ResolveNaturalAndUsingJoin(insensitive).apply(f.using_join(std::make_shared<Inner>(), {"KEY"}));
    check(insensitive_result->output()[0]->expr_id() == f.lk->expr_id(), "USING resolver uses actual resolved side key identity");
    auto upper = attribute("KEY", "r"); auto right = std::make_shared<LocalRelation>(LogicalPlan::Attributes{upper});
    auto differing_case = std::make_shared<Join>(f.left, right, std::make_shared<NaturalJoin>(std::make_shared<Inner>()));
    auto no_common = ResolveNaturalAndUsingJoin(insensitive).apply(differing_case);
    check(!join_child(no_common)->condition() && no_common->output().size() == 3, "NATURAL exact-name intersection precedes configured resolver");
    auto unresolved = std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"pending"});
    auto pending = std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(unresolved,"key")}, f.left);
    auto waiting = std::make_shared<Join>(pending, f.right, std::make_shared<UsingJoin>(std::make_shared<Inner>(), std::vector<std::string>{"key"}));
    check(f.rule.apply(waiting) == waiting, "unresolved children wait");
    auto duplicate = std::make_shared<Join>(f.left, f.left, std::make_shared<UsingJoin>(std::make_shared<Inner>(), std::vector<std::string>{"key"}));
    check(f.rule.apply(duplicate) == duplicate, "duplicate output identities wait for DeduplicateRelations");
    auto marked = f.using_join(std::make_shared<Inner>()); marked->set_analyzed();
    check(f.rule.apply(marked) == marked, "analyzed plans skipped");
}
void hidden_and_errors() {
    Fixture f;
    auto inner = std::dynamic_pointer_cast<const Project>(f.rule.apply(f.using_join(std::make_shared<Inner>())));
    auto raw_join = join_child(inner);
    duckdb::DuckDB database(nullptr); duckdb::Connection connection(database);
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq(LogicalPlan::Attributes{f.a,f.lk,f.b,f.rk}));
    auto equality = compiler.bind_equality(std::dynamic_pointer_cast<const BinaryComparison>(*raw_join->condition()));
    auto bound_join = std::make_shared<Join>(f.left, f.right, raw_join->join_type(), equality, raw_join->hint());
    auto bound = std::make_shared<Project>(inner->project_list(), bound_join);
    bound->set_tag_value(Project::hidden_output_tag, inner->metadata_output());
    check(bound->resolved(), "real DuckDB equality proof makes inner Join ready for subsequent analysis");
    auto third_key = attribute("key", "third"); auto third = std::make_shared<LocalRelation>(LogicalPlan::Attributes{third_key});
    auto nested = std::make_shared<Join>(bound, third, std::make_shared<UsingJoin>(std::make_shared<LeftOuter>(), std::vector<std::string>{"key"}));
    auto result = f.rule.apply(nested); auto hidden = result->metadata_output();
    check(hidden.size() == 2 && hidden[0]->expr_id() == third_key->expr_id() && hidden[0]->nullable() &&
        hidden[1]->expr_id() == f.rk->expr_id() && MetadataColumnHelper(hidden[1]).qualified_access_only(), "nested USING propagates qualified hidden keys in source order");
    auto output = result->output(); auto all = output; all.insert(all.end(), hidden.begin(), hidden.end());
    AttributeSeq scope(all);
    auto visible = scope.resolve({"key"}, exact); auto qualified = scope.resolve({"r","key"}, exact);
    check(visible && visible->expr_id() == f.lk->expr_id() && qualified && qualified->expr_id() == f.rk->expr_id(), "hidden key excluded from unqualified resolution but reachable by qualifier");
    missing([&] { f.rule.apply(f.using_join(std::make_shared<Inner>(), {"missing"})); }, "left", "`missing`", "`a`, `key`");
    auto other = std::make_shared<LocalRelation>(LogicalPlan::Attributes{f.b});
    auto right_missing = std::make_shared<Join>(f.left, other, std::make_shared<UsingJoin>(std::make_shared<Inner>(), std::vector<std::string>{"key"}));
    missing([&] { f.rule.apply(right_missing); }, "right", "`key`", "`b`");
    auto dotted = std::make_shared<LocalRelation>(LogicalPlan::Attributes{attribute("d.f1", "literal")});
    auto missing_dotted = std::make_shared<Join>(dotted, f.right, std::make_shared<UsingJoin>(std::make_shared<Inner>(), std::vector<std::string>{"missing"}));
    missing([&] { f.rule.apply(missing_dotted); }, "left", "`missing`", "`d`.`f1`");
    auto struct_key = attribute("d","s", duckdb::LogicalType::STRUCT({{"f1",duckdb::LogicalType::INTEGER}}));
    auto structs = std::make_shared<LocalRelation>(LogicalPlan::Attributes{struct_key});
    auto bad_path = std::make_shared<Join>(structs, f.right, std::make_shared<UsingJoin>(std::make_shared<Inner>(), std::vector<std::string>{"d.f1"}));
    missing([&] { f.rule.apply(bad_path); }, "left", "`d`.`f1`", "`d`");
}
} // namespace
int main() {
    try { join_variants(); conditions_and_names(); hidden_and_errors(); }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
    return 0;
}
