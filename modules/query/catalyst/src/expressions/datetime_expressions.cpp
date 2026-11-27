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
#include "lemo/catalyst/expressions/datetime_expressions.hpp"
namespace lemo::catalyst {
const char *date_field_node_name(DateFieldKind kind) {
    switch(kind) {
    case DateFieldKind::Year:return "Year";
    case DateFieldKind::YearOfWeek:return "YearOfWeek";
    case DateFieldKind::Quarter:return "Quarter";
    case DateFieldKind::Month:return "Month";
    case DateFieldKind::DayOfMonth:return "DayOfMonth";
    case DateFieldKind::DayOfYear:return "DayOfYear";
    case DateFieldKind::DayOfWeek:return "DayOfWeek";
    case DateFieldKind::WeekDay:return "WeekDay";
    case DateFieldKind::WeekOfYear:return "WeekOfYear";
    case DateFieldKind::MonthName:return "MonthName";
    case DateFieldKind::DayName:return "DayName";
    }
    throw std::invalid_argument("unknown date field kind");
}
namespace {
ExpectsInputTypes::InputTypes date_days_input_types() {
    return {NativeInputType::exact(duckdb::LogicalType::DATE), NativeInputType::one_of({
        NativeInputType::exact(duckdb::LogicalType::INTEGER),
        NativeInputType::exact(duckdb::LogicalType::SMALLINT),
        NativeInputType::exact(duckdb::LogicalType::TINYINT)})};
}
}
ExpectsInputTypes::InputTypes DateAdd::input_types() const { return date_days_input_types(); }
ExpectsInputTypes::InputTypes DateSub::input_types() const { return date_days_input_types(); }
} // namespace lemo::catalyst
