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
#include "cspark/catalyst/expressions/collation_key.hpp"
namespace cspark::catalyst {
bool CollationKey::binding_matches_input() const {
    if(!this->definition() || !child()->resolved() || child()->data_type().id()!=duckdb::LogicalTypeId::VARCHAR)return false;
    const auto types=this->definition()->input_types();
    return types.size()==1 && types[0]==AnnotatedType(child()->data_type(),child()->type_annotations()) &&
        this->definition()->result_type()==AnnotatedType(duckdb::LogicalType::BLOB);
}
TypeCheckResult CollationKey::check_input_data_types() const {
    if(binding_matches_input())return {};
    return {TypeCheckResult::Kind::Failure,"CollationKey requires native string key binding",{}};
}
bool CollationKey::same_parameters(const Expression &e) const {
    const auto &o=static_cast<const CollationKey &>(e);
    return bool(this->definition())==bool(o.definition()) && (!this->definition() || this->definition()->equals(*o.definition()));
}
} // namespace cspark::catalyst
