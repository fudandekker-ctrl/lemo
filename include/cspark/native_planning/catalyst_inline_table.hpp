#pragma once
#include "cspark/catalyst/analysis/inline_table_backend.hpp"
#include <duckdb.hpp>
namespace cspark {
class NativeInlineTableEvaluator final : public catalyst::InlineTableEvaluator, public catalyst::InlineTableTypeCoercion {
public:
    explicit NativeInlineTableEvaluator(std::shared_ptr<duckdb::Connection> connection);
    std::shared_ptr<const catalyst::LocalRelationData> evaluate(const catalyst::ResolvedInlineTable &) const override;
    bool evaluable(const catalyst::Expression::Ptr &) const override;
    std::optional<catalyst::AnnotatedType> common_type(const catalyst::Expression::Children &) const override;
    catalyst::Expression::Ptr cast(const catalyst::Expression::Ptr &, const catalyst::AnnotatedType &) const override;
private:
    const std::shared_ptr<duckdb::Connection> connection_;
};
} // namespace cspark
