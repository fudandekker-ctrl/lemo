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
// C++ adaptation of Spark 4.0.1 catalyst/SQLConfHelper.scala:26-61.
#pragma once
#include "cspark/sql/internal/sql_conf.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include <type_traits>
namespace cspark::catalyst {
class SQLConfHelper {
public:
    virtual ~SQLConfHelper() = default;
    virtual sql::internal::SQLConf::Ptr conf() const { return sql::internal::SQLConf::get(); }
protected:
    template<class F> std::invoke_result_t<F> with_sql_conf(const sql::internal::SQLConf::Overrides &pairs, F &&action) const {
        using Result = std::invoke_result_t<F>;
        static_assert(!std::is_reference_v<Result>, "SQLConfHelper reference-return overload is not ported");
        const auto current = sql::internal::SQLConf::get();
        if (!current) throw sql::internal::UnsupportedSQLConfPath("null SQLConf from active host getter");
        std::vector<std::optional<std::string>> saved;
        for (const auto &pair : pairs) {
            const bool present = current->contains(pair.first);
            auto value = present ? current->get_conf_string(pair.first) : std::nullopt;
            if (present && !value) throw sql::internal::UnsupportedSQLConfPath("restoring explicit null setting");
            saved.push_back(std::move(value));
        }
        // Source setup is outside try/finally. A setup failure retains prior writes.
        for (const auto &pair : pairs) {
            if (sql::internal::SQLConf::is_static_config_key(pair.first))
                throw AnalysisException("_LEGACY_ERROR_TEMP_3050", "", {{"k", pair.first}}, {},
                    "Cannot modify the value of a static config: " + pair.first);
            current->set_conf_string(pair.first, pair.second);
        }
        const auto restore = [&] {
            for (size_t i = 0; i < pairs.size(); ++i) {
                if (saved[i]) current->set_conf_string(pairs[i].first, *saved[i]);
                else current->unset_conf(pairs[i].first);
            }
        };
        std::exception_ptr error;
        if constexpr (std::is_void_v<Result>) {
            try { std::forward<F>(action)(); } catch (...) { error = std::current_exception(); }
            restore(); // May throw; Scala finally replaces a pending body failure.
            if (error) std::rethrow_exception(error);
        } else {
            std::optional<Result> result;
            try { result.emplace(std::forward<F>(action)()); } catch (...) { error = std::current_exception(); }
            restore();
            if (error) std::rethrow_exception(error);
            return std::move(*result);
        }
    }
};
} // namespace cspark::catalyst
