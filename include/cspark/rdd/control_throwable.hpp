/*
 * C++ adaptation of Scala 2.13.16 util/control/ControlThrowable.scala.
 * Copyright EPFL and Lightbend, Inc. dba Akka.
 * Licensed under Apache License 2.0. https://www.apache.org/licenses/LICENSE-2.0
 */
#pragma once
#include <optional>
#include <string>
namespace cspark::util::control {
// Native flow control deliberately does not derive std::exception: existing
// NonFatal bridges classify non-standard throws as fatal, never as user errors.
// No stack capture, cause or suppression is introduced by the native bridge.
class ControlThrowable {
public:
    explicit ControlThrowable(std::optional<std::string> message = {}) : message_(std::move(message)) {}
    virtual ~ControlThrowable() = 0;
    const std::optional<std::string> &message() const { return message_; }
private:
    std::optional<std::string> message_;
};
inline ControlThrowable::~ControlThrowable() = default;
}
