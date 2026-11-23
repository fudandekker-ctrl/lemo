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
#include "cspark/catalyst/plans/logical/analysis_helper.hpp"

namespace cspark::catalyst {
namespace {
struct State { int analyzer = 0, resolve = 0; };
thread_local State state;
std::atomic<bool> testing_mode{false};
}
bool AnalysisHelperContext::testing() { return testing_mode.load(); }
int AnalysisHelperContext::in_analyzer() { return state.analyzer; }
int AnalysisHelperContext::resolve_operator_depth() { return state.resolve; }
AnalysisHelperContext::Scope::Scope(bool analyzer) : analyzer_(analyzer) { ++(analyzer_ ? state.analyzer : state.resolve); }
AnalysisHelperContext::Scope::~Scope() { --(analyzer_ ? state.analyzer : state.resolve); }
AnalysisHelperContext::TestingScope::TestingScope(bool testing) : previous_(testing_mode.exchange(testing)) {}
AnalysisHelperContext::TestingScope::~TestingScope() { testing_mode.store(previous_); }
} // namespace cspark::catalyst
