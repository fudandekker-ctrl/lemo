#include "cspark/native_planning/catalyst_special_datetime.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <duckdb/common/types/date.hpp>
#include <duckdb/main/client_context.hpp>
namespace cspark {
NativeSpecialDatetimeConverter::NativeSpecialDatetimeConverter(std::shared_ptr<duckdb::Connection> connection)
    : connection_(std::move(connection)) {
    if (!connection_ || !connection_->context) throw std::invalid_argument("special datetime conversion requires live native owner");
}
std::optional<duckdb::Value> NativeSpecialDatetimeConverter::convert(const std::shared_ptr<const catalyst::Cast> &cast) const {
    if (!cast) throw std::invalid_argument("null special datetime cast");
    CatalystExpressionCompiler compiler(*connection_,catalyst::AttributeSeq({}));
    const auto input=compiler.evaluate_constant(cast->child());
    if (input.IsNull()) return {};
    const auto text=input.GetValue<std::string>();
    duckdb::idx_t position=0; duckdb::date_t ignored_date; bool special=false;
    const auto status=duckdb::Date::TryConvertDate(text.data(),text.size(),position,ignored_date,special);
    if (status!=duckdb::DateCastResult::SUCCESS || !special) return {};
    // The parser's special flag only classifies the native token. Its parsed
    // date is never used to implement a cast or a timezone conversion here.
    return compiler.evaluate_constant(cast);
}
} // namespace cspark
