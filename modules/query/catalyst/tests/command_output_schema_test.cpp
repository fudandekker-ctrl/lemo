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
#include "lemo/catalyst/plans/logical/v2_commands.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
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
} // namespace

TEST(CommandOutputSchema, Descriptors) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { descriptors(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
