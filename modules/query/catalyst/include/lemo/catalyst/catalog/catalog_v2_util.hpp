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
#pragma once
#include "lemo/catalyst/catalog/table_catalog.hpp"
#include "lemo/catalyst/plans/logical/table_spec.hpp"
#include "lemo/catalyst/catalog/functions/function.hpp"
#include "lemo/catalyst/analysis/time_travel_spec.hpp"
#include <optional>
#include "lemo/catalyst/expressions/metadata.hpp"
namespace lemo::catalyst {
class CatalogV2Util {
public:
    static TableSpec::Properties convert_table_properties(TableSpec::Ptr);
    static TableSpec::Properties with_default_ownership(TableSpec::Properties);
    static bool is_session_catalog(const PlanningBorrow<const CatalogPlugin> &);
    static PlanningBorrow<const UnboundFunction> load_function(const PlanningBorrow<const CatalogPlugin> &, const Identifier &);
    // Shared source-column annotation decoding, not a row/value codec.
    static Metadata parse_column_metadata(const std::string &);
    static PlanSchema v2_columns_to_struct_type(const std::vector<Column::Ptr> &);
    static TableCatalog::TablePtr get_table(const PlanningBorrow<const CatalogPlugin> &, const Identifier &,
        const std::optional<TimeTravelSpec> & = {}, const std::optional<std::string> &write_privileges = {});
    static TableCatalog::TablePtr load_table(const PlanningBorrow<const CatalogPlugin> &, const Identifier &,
        const std::optional<TimeTravelSpec> & = {}, const std::optional<std::string> &write_privileges = {});
};
} // namespace lemo::catalyst
