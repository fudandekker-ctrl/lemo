#pragma once
#include <iceberg/file_io.h>
#include <cstring>
#include <map>
#include <set>
namespace lemo::test {
struct IcebergIOState {
    std::map<std::string, std::string> files;
    std::vector<std::string> events;
    std::set<std::string> failures;
    std::set<std::string> fail_once;
    std::optional<int64_t> declared_size;
    iceberg::Status step(const std::string &stage) {
        events.push_back(stage);
        if (fail_once.erase(stage) || failures.contains(stage)) return iceberg::IOError(stage);
        return {};
    }
};
class IcebergMemoryIO final : public iceberg::FileIO {
    struct InputStream : iceberg::SeekableInputStream {
        std::shared_ptr<IcebergIOState> state; std::string path; int64_t position = 0;
        InputStream(std::shared_ptr<IcebergIOState> value, std::string name) : state(std::move(value)), path(std::move(name)) {}
        iceberg::Result<int64_t> Position() const override { return position; }
        iceberg::Status Seek(int64_t value) override { position = value; return {}; }
        iceberg::Result<int64_t> Read(std::span<std::byte> out) override {
            auto result = ReadFully(position, out); if (!result) return iceberg::unexpected(result.error()); position += out.size(); return out.size();
        }
        iceberg::Status ReadFully(int64_t offset, std::span<std::byte> out) override {
            auto result = state->step("read"); if (!result) return result;
            const auto &value = state->files.at(path);
            if (offset < 0 || static_cast<uint64_t>(offset) > value.size() || out.size() > value.size() - offset) return iceberg::IOError("short read");
            std::memcpy(out.data(), value.data() + offset, out.size()); return {};
        }
        iceberg::Status Close() override { return state->step("input-close"); }
    };
    struct Input : iceberg::InputFile {
        std::shared_ptr<IcebergIOState> state; std::string path;
        Input(std::shared_ptr<IcebergIOState> value, std::string name) : state(std::move(value)), path(std::move(name)) {}
        std::string_view location() const override { return path; }
        iceberg::Result<int64_t> Size() const override {
            auto result = state->step("size"); if (!result) return iceberg::unexpected(result.error());
            return state->declared_size.value_or(static_cast<int64_t>(state->files.at(path).size()));
        }
        iceberg::Result<std::unique_ptr<iceberg::SeekableInputStream>> Open() override {
            auto result = state->step("open"); if (!result) return iceberg::unexpected(result.error());
            return std::unique_ptr<iceberg::SeekableInputStream>(new InputStream(state, path));
        }
    };
    struct OutputStream : iceberg::PositionOutputStream {
        std::shared_ptr<IcebergIOState> state; std::string path;
        OutputStream(std::shared_ptr<IcebergIOState> value, std::string name) : state(std::move(value)), path(std::move(name)) {}
        iceberg::Result<int64_t> Position() const override { return state->files.at(path).size(); }
        iceberg::Status Write(std::span<const std::byte> bytes) override {
            auto result = state->step("write"); if (!result) return result;
            state->files[path].append(reinterpret_cast<const char *>(bytes.data()), bytes.size()); return {};
        }
        iceberg::Status Flush() override { return state->step("flush"); }
        iceberg::Status Close() override { return state->step("output-close"); }
    };
    struct Output : iceberg::OutputFile {
        std::shared_ptr<IcebergIOState> state; std::string path;
        Output(std::shared_ptr<IcebergIOState> value, std::string name) : state(std::move(value)), path(std::move(name)) {}
        std::string_view location() const override { return path; }
        iceberg::Result<std::unique_ptr<iceberg::PositionOutputStream>> Create() override {
            auto result = state->step("create"); if (!result) return iceberg::unexpected(result.error());
            if (state->files.contains(path)) return iceberg::AlreadyExists("immutable file exists");
            state->files[path] = ""; return std::unique_ptr<iceberg::PositionOutputStream>(new OutputStream(state, path));
        }
        iceberg::Result<std::unique_ptr<iceberg::PositionOutputStream>> CreateOrOverwrite() override { return iceberg::IOError("unexpected overwrite"); }
    };
public:
    std::shared_ptr<IcebergIOState> state = std::make_shared<IcebergIOState>();
    iceberg::Result<std::unique_ptr<iceberg::InputFile>> NewInputFile(std::string path) override {
        auto result = state->step("input"); if (!result) return iceberg::unexpected(result.error());
        if (!state->files.contains(path)) return iceberg::NotFound("missing input");
        return std::unique_ptr<iceberg::InputFile>(new Input(state, std::move(path)));
    }
    iceberg::Result<std::unique_ptr<iceberg::OutputFile>> NewOutputFile(std::string path) override {
        auto result = state->step("output"); if (!result) return iceberg::unexpected(result.error());
        return std::unique_ptr<iceberg::OutputFile>(new Output(state, std::move(path)));
    }
};
} // namespace lemo::test
