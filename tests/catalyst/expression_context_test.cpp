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
#include "cspark/catalyst/expressions/support_query_context.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <iostream>

namespace {
using namespace cspark::catalyst;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
class ContextExpr final : public SupportQueryContextExpression<UnaryExpression> {
public:
    ContextExpr(Ptr child, bool enabled) : SupportQueryContextExpression(std::move(child)), enabled_(enabled) { initialize_query_context(); }
    std::shared_ptr<const QueryContext> init_query_context() const override { return enabled_ ? origin().context() : nullptr; }
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    std::string node_name() const override { return "ContextExpr"; }
    std::string arg_string(size_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &other) const override { return enabled_ == static_cast<const ContextExpr &>(other).enabled_; }
    size_t parameter_hash() const override { return static_cast<size_t>(enabled_); }
    Ptr copy_with_children(Children children) const override { return std::make_shared<ContextExpr>(children.at(0), enabled_); }
private:
    const bool enabled_;
};
Origin sql_origin(std::u16string text) {
    Origin origin;
    origin.sql_text = std::make_shared<const std::u16string>(std::move(text));
    origin.start_index = 0; origin.stop_index = static_cast<int64_t>(origin.sql_text->size()) - 1;
    return origin;
}
void context_contracts() {
    auto source = CurrentOrigin::with_origin(sql_origin(u"original[index]"), [&] { return std::make_shared<ContextExpr>(Literal::true_literal(), true); });
    auto saved = source->get_context_or_null();
    check(saved && saved->fragment() == u"original[index]", "source SQL context captured after concrete constructor flags are initialized");
    auto disabled = std::make_shared<ContextExpr>(Literal::false_literal(), false);
    check(!disabled->get_context_or_null(), "disabled expression returns null context");
    auto destination = CurrentOrigin::with_origin(sql_origin(u"other[index]"), [&] { return std::make_shared<ContextExpr>(Literal::false_literal(), true); });
    source->set_tag_value(TreeNodeTag<int>{"source"}, 1);
    destination->set_tag_value(TreeNodeTag<int>{"own"}, 2);
    const AnyTreeNode &base = *destination;
    base.copy_tags_from(*source);
    check(destination->get_context_or_null() == saved && destination->get_tag_value(TreeNodeTag<int>{"own"}) == 2 &&
        !destination->get_tag_value(TreeNodeTag<int>{"source"}), "query context copies through base dispatch even when ordinary destination tags prohibit merging");
    base.copy_tags_from(*disabled);
    check(!destination->get_context_or_null(), "copying a supported None context clears old context");
    base.copy_tags_from(*source);
    base.copy_tags_from(*Literal::false_literal());
    check(destination->get_context_or_null() == saved, "ordinary expression does not clear supported context");
    auto replacement = std::dynamic_pointer_cast<const ContextExpr>(source->with_new_children({Literal::false_literal()}));
    check(replacement && replacement->get_context_or_null() == saved, "withNewChildren copies saved context rather than regenerated Origin object");
    auto cloned = std::dynamic_pointer_cast<const ContextExpr>(source->clone());
    check(cloned && cloned != source && cloned->get_context_or_null() == saved, "deep clone preserves source context snapshot");
    auto rebuilt_without_origin = CurrentOrigin::with_origin(Origin{}, [&] { return std::make_shared<ContextExpr>(Literal::false_literal(), true); });
    rebuilt_without_origin->copy_tags_from(*source);
    check(rebuilt_without_origin->get_context_or_null() == saved && rebuilt_without_origin->origin().sql_text == nullptr,
        "context survives reconstruction with no Origin without rewriting node Origin");
    auto transformed = std::dynamic_pointer_cast<const ContextExpr>(source->transform_up([](const Expression::Ptr &node) -> std::optional<Expression::Ptr> {
        if (node->fast_equals(*Literal::true_literal())) return Literal::false_literal();
        return {};
    }));
    check(transformed && transformed->get_context_or_null() == saved && transformed->child()->fast_equals(*Literal::false_literal()), "generic tree expression transform preserves context metadata");
    destination->copy_tags_from(*destination);
    check(destination->get_context_or_null() == saved, "self metadata copy is stable");
    check(!CurrentOrigin::get().sql_text, "context construction restores caller origin");
}
}
int main() {
    try { context_contracts(); std::cout << "Expression query context contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
