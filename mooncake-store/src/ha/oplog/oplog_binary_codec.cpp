#include "ha/oplog/oplog_binary_codec.h"

#include <limits>
#include <memory>
#include <unordered_map>
#include <utility>
#include <vector>

#include <zstd.h>

namespace mooncake {
namespace {

constexpr std::string_view kMagic = "MCB2";
constexpr size_t kHeaderBytes = 9;
constexpr size_t kChecksumBytes = 4;

bool Fail(std::string* reason, const char* message) {
    if (reason) *reason = message;
    return false;
}

void AppendU32(std::string& out, uint32_t value) {
    for (unsigned i = 0; i < 4; ++i) {
        out.push_back(static_cast<char>(value & 0xff));
        value >>= 8;
    }
}

uint32_t ReadU32(std::string_view value) {
    uint32_t result = 0;
    for (unsigned i = 0; i < 4; ++i) {
        result |= static_cast<uint32_t>(static_cast<unsigned char>(value[i]))
                  << (8 * i);
    }
    return result;
}

void AppendVarint(std::string& out, uint64_t value) {
    while (value >= 128) {
        out.push_back(static_cast<char>((value & 0x7f) | 0x80));
        value >>= 7;
    }
    out.push_back(static_cast<char>(value));
}

size_t VarintBytes(uint64_t value) {
    size_t size = 1;
    while (value >= 128) {
        ++size;
        value >>= 7;
    }
    return size;
}

bool AppendString(std::string& out, std::string_view value) {
    const auto length_bytes = VarintBytes(value.size());
    if (out.size() > kMaxBinaryOpLogBodyBytes - length_bytes ||
        value.size() > kMaxBinaryOpLogBodyBytes - out.size() - length_bytes) {
        return false;
    }
    AppendVarint(out, value.size());
    out.append(value);
    return true;
}

bool ChargeDecodedBytes(size_t& bytes, std::string_view tenant,
                        std::string_view key, std::string_view payload) {
    for (const auto value : {tenant, key, payload}) {
        if (value.size() > kMaxBinaryOpLogBodyBytes - bytes) return false;
        bytes += value.size();
    }
    return true;
}

class Reader {
   public:
    explicit Reader(std::string_view value) : value_(value) {}

    bool Varint(uint64_t& result) {
        result = 0;
        for (unsigned i = 0; i < 10; ++i) {
            if (value_.empty()) return false;
            const auto byte = static_cast<unsigned char>(value_.front());
            value_.remove_prefix(1);
            if (i == 9 && byte > 1) return false;
            result |= static_cast<uint64_t>(byte & 0x7f) << (7 * i);
            if (!(byte & 0x80)) return i == 0 || byte != 0;
        }
        return false;
    }

    bool String(std::string_view& result, size_t limit) {
        uint64_t length = 0;
        if (!Varint(length) || length > limit || length > value_.size()) {
            return false;
        }
        result = value_.substr(0, length);
        value_.remove_prefix(length);
        return true;
    }

    size_t Remaining() const { return value_.size(); }

   private:
    std::string_view value_;
};

}  // namespace

bool EncodeBinaryOpLogBatch(const OpLogBatchRecord& batch, bool compress,
                            std::string* output, std::string* reason) {
    if (reason) reason->clear();
    if (!output) return Fail(reason, "batch output is null");
    if (!ValidateOpLogBatchRecordShape(batch, reason)) return false;
    if (batch.entries.size() > kMaxBinaryOpLogEntries) {
        return Fail(reason, "binary batch has too many entries");
    }

    std::unordered_map<std::string_view, uint64_t> tenant_ids;
    std::vector<std::string_view> tenants;
    std::vector<uint64_t> entry_tenants;
    entry_tenants.reserve(batch.entries.size());
    size_t decoded_bytes = 0;
    for (const auto& entry : batch.entries) {
        if (!ChargeDecodedBytes(decoded_bytes, entry.tenant_id,
                                entry.object_key, entry.payload)) {
            return Fail(reason, "binary batch decoded strings are too large");
        }
        if (entry.tenant_id == "default") {
            entry_tenants.push_back(0);
        } else {
            auto [it, inserted] =
                tenant_ids.try_emplace(entry.tenant_id, tenants.size() + 1);
            if (inserted) tenants.push_back(entry.tenant_id);
            entry_tenants.push_back(it->second);
        }
    }

    size_t body_bytes =
        VarintBytes(batch.batch_id) + VarintBytes(batch.first_seq) +
        VarintBytes(batch.entries.size()) + VarintBytes(tenants.size());
    for (const auto tenant : tenants)
        body_bytes += VarintBytes(tenant.size()) + tenant.size();
    for (size_t i = 0; i < batch.entries.size(); ++i) {
        const auto& entry = batch.entries[i];
        body_bytes += 1 + VarintBytes(entry_tenants[i]) +
                      VarintBytes(entry.object_key.size()) +
                      entry.object_key.size() +
                      VarintBytes(entry.payload.size()) + entry.payload.size();
    }
    if (body_bytes > kMaxBinaryOpLogBodyBytes) {
        return Fail(reason, "binary batch body is too large");
    }
    std::string body;
    body.reserve(body_bytes);
    AppendVarint(body, batch.batch_id);
    AppendVarint(body, batch.first_seq);
    AppendVarint(body, batch.entries.size());
    AppendVarint(body, tenants.size());
    for (const auto tenant : tenants) {
        if (!AppendString(body, tenant)) {
            return Fail(reason, "binary batch body is too large");
        }
    }
    for (size_t i = 0; i < batch.entries.size(); ++i) {
        const auto& entry = batch.entries[i];
        AppendVarint(body, static_cast<uint8_t>(entry.op_type));
        AppendVarint(body, entry_tenants[i]);
        if (!AppendString(body, entry.object_key) ||
            !AppendString(body, entry.payload)) {
            return Fail(reason, "binary batch body is too large");
        }
    }

    std::string compressed;
    std::string_view stored = body;
    uint8_t flags = 0;
    if (compress && body.size() >= 1024) {
        // Reuse workspace, not compression history. compressCCtx starts an
        // independent frame on every call; the workspace dies with the thread.
        static thread_local std::unique_ptr<ZSTD_CCtx, decltype(&ZSTD_freeCCtx)>
            context(ZSTD_createCCtx(), ZSTD_freeCCtx);
        if (!context)
            return Fail(reason, "oplog compression context allocation failed");
        compressed.resize(ZSTD_compressBound(body.size()));
        const auto size =
            ZSTD_compressCCtx(context.get(), compressed.data(),
                              compressed.size(), body.data(), body.size(), 1);
        if (ZSTD_isError(size)) return Fail(reason, "oplog compression failed");
        if (size <= body.size() - body.size() / 8) {
            compressed.resize(size);
            stored = compressed;
            flags = 1;
        }
    }
    std::string encoded;
    encoded.reserve(kHeaderBytes + stored.size() + kChecksumBytes);
    encoded.append(kMagic);
    encoded.push_back(static_cast<char>(flags));
    AppendU32(encoded, body.size());
    encoded.append(stored);
    AppendU32(encoded, ComputeOpLogChecksum(encoded));
    *output = std::move(encoded);
    return true;
}

bool DecodeBinaryOpLogBatch(std::string_view value, OpLogBatchRecord* batch,
                            std::string* reason) {
    if (reason) reason->clear();
    if (!batch) return Fail(reason, "batch output is null");
    if (value.size() < kHeaderBytes + kChecksumBytes ||
        !value.starts_with(kMagic)) {
        return Fail(reason, "invalid binary batch header or version");
    }
    const auto flags = static_cast<unsigned char>(value[4]);
    const auto body_size = ReadU32(value.substr(5, 4));
    if (flags > 1 || body_size > kMaxBinaryOpLogBodyBytes ||
        value.size() >
            kHeaderBytes + kMaxBinaryOpLogBodyBytes + kChecksumBytes) {
        return Fail(reason, "invalid binary batch flags or size");
    }
    const auto checksum = ReadU32(value.substr(value.size() - kChecksumBytes));
    if (ComputeOpLogChecksum(value.substr(0, value.size() - kChecksumBytes)) !=
        checksum) {
        return Fail(reason, "binary batch checksum mismatch");
    }
    auto body = value.substr(kHeaderBytes,
                             value.size() - kHeaderBytes - kChecksumBytes);
    std::string decompressed;
    if (flags == 1) {
        if (ZSTD_getFrameContentSize(body.data(), body.size()) != body_size ||
            ZSTD_findFrameCompressedSize(body.data(), body.size()) !=
                body.size()) {
            return Fail(reason, "invalid oplog compression frame");
        }
        decompressed.resize(body_size);
        const auto size = ZSTD_decompress(decompressed.data(), body_size,
                                          body.data(), body.size());
        if (ZSTD_isError(size) || size != body_size) {
            return Fail(reason, "oplog decompression failed");
        }
        body = decompressed;
    } else if (body.size() != body_size) {
        return Fail(reason, "binary batch body length mismatch");
    }

    Reader reader(body);
    OpLogBatchRecord decoded;
    decoded.checksum = checksum;
    uint64_t count = 0, tenant_count = 0;
    if (!reader.Varint(decoded.batch_id) || decoded.batch_id == 0 ||
        !reader.Varint(decoded.first_seq) || decoded.first_seq == 0 ||
        !reader.Varint(count) || count == 0 || count > kMaxBinaryOpLogEntries ||
        count - 1 > std::numeric_limits<uint64_t>::max() - decoded.first_seq ||
        !reader.Varint(tenant_count) || tenant_count > count ||
        count > reader.Remaining() / 4) {
        return Fail(reason, "invalid binary batch sequence or count");
    }
    decoded.last_seq = decoded.first_seq + count - 1;
    std::vector<std::string_view> tenants{"default"};
    tenants.reserve(tenant_count + 1);
    for (uint64_t i = 0; i < tenant_count; ++i) {
        std::string_view tenant;
        if (!reader.String(tenant, kMaxBinaryOpLogBodyBytes) ||
            !TenantId(std::string(tenant)).IsValid()) {
            return Fail(reason, "invalid binary batch tenant");
        }
        tenants.push_back(tenant);
    }
    // Every entry needs at least op, tenant, key-length and payload-length.
    if (count > reader.Remaining() / 4) {
        return Fail(reason, "truncated binary batch entries");
    }
    decoded.entries.reserve(count);
    size_t decoded_bytes = 0;
    for (uint64_t i = 0; i < count; ++i) {
        uint64_t op = 0, tenant = 0;
        std::string_view key, payload;
        if (!reader.Varint(op) || op == 0 ||
            op >= static_cast<uint64_t>(OpType::OP_TYPE_MAX) ||
            !reader.Varint(tenant) || tenant >= tenants.size() ||
            !reader.String(key, kMaxOpLogObjectKeySize) ||
            !reader.String(payload, kMaxOpLogPayloadSize)) {
            return Fail(reason, "invalid binary batch entry");
        }
        // Dictionary references can expand a small body into large repeated
        // tenant strings. Bound that expansion as well as decompression.
        if (!ChargeDecodedBytes(decoded_bytes, tenants[tenant], key, payload)) {
            return Fail(reason, "binary batch decoded strings are too large");
        }
        OpLogEntry entry;
        entry.sequence_id = decoded.first_seq + i;
        entry.op_type = static_cast<OpType>(op);
        entry.tenant_id = tenants[tenant];
        entry.object_key = key;
        entry.payload = payload;
        entry.checksum = ComputeOpLogChecksum(payload);
        if (!ValidateOpLogBatchEntry(entry, reason)) return false;
        decoded.entries.push_back(std::move(entry));
    }
    if (reader.Remaining() != 0) {
        return Fail(reason, "trailing binary batch bytes");
    }
    *batch = std::move(decoded);
    return true;
}

}  // namespace mooncake
