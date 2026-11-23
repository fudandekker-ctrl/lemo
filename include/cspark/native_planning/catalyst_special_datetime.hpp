#pragma once
#include "cspark/catalyst/optimizer/special_datetime_values.hpp"
#include <duckdb.hpp>
namespace cspark {
class NativeSpecialDatetimeConverter final : public catalyst::SpecialDatetimeValueConverter {
public:
    explicit NativeSpecialDatetimeConverter(std::shared_ptr<duckdb::Connection> connection);
    std::optional<duckdb::Value> convert(const std::shared_ptr<const catalyst::Cast> &) const override;
private:
    const std::shared_ptr<duckdb::Connection> connection_;
};
} // namespace cspark
