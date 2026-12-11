#include "ha/oplog/oplog_batch_codec.h"
#include "ha/oplog/oplog_binary_codec.h"
#include "random.h"

#include <gtest/gtest.h>
#include <zstd.h>

#include <limits>
#include <string>

namespace mooncake::test {
namespace {

OpLogBatchRecord Batch(size_t count = 3, size_t bytes = 128) {
    OpLogBatchRecord batch;
    batch.batch_id = 7;
    batch.first_seq = 9;
    batch.last_seq = 8 + count;
    for (size_t i = 0; i < count; ++i) {
        OpLogEntry entry;
        entry.sequence_id = 9 + i;
        entry.tenant_id = i % 2 ? "tenant" : "default";
        entry.object_key = std::string("key\0", 4) + std::to_string(i);
        for (size_t j = 0; j < bytes; ++j) {
            entry.payload += static_cast<char>(j);
        }
        batch.entries.push_back(std::move(entry));
    }
    return batch;
}

void PutU32(std::string& bytes, size_t offset, uint32_t value) {
    for (size_t i = 0; i < 4; ++i) {
        bytes[offset + i] = static_cast<char>(value & 255);
        value >>= 8;
    }
}

void FixChecksum(std::string& bytes) {
    PutU32(bytes, bytes.size() - 4,
           ComputeOpLogChecksum(
               std::string_view(bytes).substr(0, bytes.size() - 4)));
}

std::string Envelope(std::string body) {
    std::string bytes("MCB2\0\0\0\0\0", 9);
    PutU32(bytes, 5, body.size());
    bytes += body;
    bytes.resize(bytes.size() + 4);
    FixChecksum(bytes);
    return bytes;
}

void ExpectSame(const OpLogBatchRecord& expected,
                const OpLogBatchRecord& actual) {
    EXPECT_EQ(expected.batch_id, actual.batch_id);
    EXPECT_EQ(expected.first_seq, actual.first_seq);
    EXPECT_EQ(expected.last_seq, actual.last_seq);
    ASSERT_EQ(expected.entries.size(), actual.entries.size());
    for (size_t i = 0; i < expected.entries.size(); ++i) {
        EXPECT_EQ(expected.entries[i].sequence_id,
                  actual.entries[i].sequence_id);
        EXPECT_EQ(expected.entries[i].op_type, actual.entries[i].op_type);
        EXPECT_EQ(expected.entries[i].tenant_id, actual.entries[i].tenant_id);
        EXPECT_EQ(expected.entries[i].object_key, actual.entries[i].object_key);
        EXPECT_EQ(expected.entries[i].payload, actual.entries[i].payload);
        EXPECT_TRUE(VerifyOpLogChecksum(actual.entries[i]));
    }
}

class CompactOpLogTest : public testing::TestWithParam<OpLogBatchEncoding> {};

TEST(CompactOpLogCodecTest, PreservesRawWireFormat) {
    // Fixed independent fixture: batch 7, sequence 9, one default-tenant
    // PUT_END, key "k", payload 00 ff, and the little-endian XXH32 envelope
    // checksum.
    const std::string golden(
        "MCB2\0\x0b\0\0\0\x07\x09\x01\0\x01\0\x01k\x02\0\xff\x7c\x3f\x0b\x20",
        24);
    auto input = Batch(1, 0);
    input.entries[0].object_key = "k";
    input.entries[0].payload.assign("\0\xff", 2);
    std::string encoded;
    ASSERT_TRUE(
        EncodeOpLogBatchRecord(input, OpLogBatchEncoding::Binary, &encoded));
    EXPECT_EQ(golden, encoded);
    OpLogBatchRecord decoded;
    ASSERT_TRUE(DecodeOpLogBatchRecord(golden, &decoded));
    ExpectSame(input, decoded);
}

TEST_P(CompactOpLogTest, RoundTripsBinaryDataAndTenants) {
    auto input = Batch(128, 256);
    input.entries[0].payload.clear();
    input.entries[0].op_type = OpType::REMOVE;
    input.entries[1].tenant_id = "tenant-with-long-name";
    input.entries[2].tenant_id = "";  // Preserve v1's accepted representation.
    input.batch_id = UINT64_MAX;
    input.first_seq = UINT64_MAX - 127;
    input.last_seq = UINT64_MAX;
    for (size_t i = 0; i < input.entries.size(); ++i) {
        input.entries[i].sequence_id = input.first_seq + i;
    }
    std::string wire, reason;
    ASSERT_TRUE(EncodeOpLogBatchRecord(input, GetParam(), &wire, &reason))
        << reason;
    OpLogBatchRecord output;
    ASSERT_TRUE(DecodeOpLogBatchRecord(wire, &output, &reason)) << reason;
    ExpectSame(input, output);
    EXPECT_LT(wire.size(), EncodeOpLogBatchRecord(input).size());
}

TEST_P(CompactOpLogTest, RejectsEveryTruncationAndBitCorruption) {
    std::string wire;
    ASSERT_TRUE(EncodeOpLogBatchRecord(Batch(), GetParam(), &wire));
    for (size_t i = 0; i < wire.size(); ++i) {
        auto sentinel = Batch(1, 1);
        const auto original = sentinel;
        EXPECT_FALSE(DecodeOpLogBatchRecord(wire.substr(0, i), &sentinel));
        EXPECT_EQ(original.entries[0].payload, sentinel.entries[0].payload);
        auto corrupt = wire;
        corrupt[i] ^= 1;
        EXPECT_FALSE(DecodeOpLogBatchRecord(corrupt, &sentinel));
        EXPECT_EQ(original.batch_id, sentinel.batch_id);
    }
}

TEST_P(CompactOpLogTest, RejectsOversizedHeaderBeforeAllocation) {
    std::string wire, reason;
    ASSERT_TRUE(EncodeOpLogBatchRecord(Batch(), GetParam(), &wire));
    PutU32(wire, 5, kMaxBinaryOpLogBodyBytes + 1);
    FixChecksum(wire);
    OpLogBatchRecord output;
    EXPECT_FALSE(DecodeOpLogBatchRecord(wire, &output, &reason));
    EXPECT_NE(std::string::npos, reason.find("size"));
}

TEST_P(CompactOpLogTest, RejectsInvalidInputWithoutChangingEncodedOutput) {
    std::string wire = "sentinel";
    auto input = Batch();
    input.entries[1].sequence_id++;
    EXPECT_FALSE(EncodeOpLogBatchRecord(input, GetParam(), &wire));
    EXPECT_EQ("sentinel", wire);
    input = Batch();
    input.entries[0].payload.resize(kMaxOpLogPayloadSize + 1);
    EXPECT_FALSE(EncodeOpLogBatchRecord(input, GetParam(), &wire));
    EXPECT_EQ("sentinel", wire);
}

INSTANTIATE_TEST_SUITE_P(BinaryFormats, CompactOpLogTest,
                         testing::Values(OpLogBatchEncoding::Binary,
                                         OpLogBatchEncoding::BinaryZstd));

TEST(CompactOpLogCodecTest, RejectsMalformedBodyWithValidChecksum) {
    const std::vector<std::string> bodies = {
        std::string("\x81\0\1\1\0\1\0\0\0", 9),  // Noncanonical batch ID.
        std::string(11, '\xff'),                 // Overflowing varint.
        std::string("\1\1\0\0", 4),              // Empty batch.
        std::string("\1\1\1\2\1\0\0\0", 8),      // Too many tenants.
        std::string("\1\1\1\0\1\1\0\0", 8),      // Invalid tenant reference.
        std::string("\1\1\1\0\xff\0\0\0", 8),    // Invalid operation.
        std::string("\1\1\1\0\1\0\5x", 8),       // Truncated key.
        std::string("\1\1\1\0\1\0\0\0x", 9),     // Trailing byte.
        std::string("\1\1\x81\x80\4\0", 6),      // 65,537 entries.
        std::string("\1\1\1\0\1\0\x81\x20", 8),  // Key exceeds 4 KiB.
    };
    for (const auto& body : bodies) {
        OpLogBatchRecord output;
        std::string reason;
        EXPECT_FALSE(DecodeOpLogBatchRecord(Envelope(body), &output, &reason));
        EXPECT_FALSE(reason.empty());
    }
}

TEST(CompactOpLogCodecTest, RejectsSequenceOverflowWithValidChecksum) {
    std::string body(1, '\1');
    body.append(9, '\xff');
    body += '\1';  // first_seq = UINT64_MAX
    body.append("\2\0\1\0\0\0\1\0\0\0", 10);
    OpLogBatchRecord output;
    EXPECT_FALSE(DecodeOpLogBatchRecord(Envelope(body), &output));
}

TEST(CompactOpLogCodecTest, CompressionIsAdaptiveAndFramesAreBounded) {
    std::string small, raw, compressed;
    ASSERT_TRUE(EncodeOpLogBatchRecord(Batch(1, 4),
                                       OpLogBatchEncoding::BinaryZstd, &small));
    EXPECT_EQ(0, small[4]);
    const auto input = Batch(128, 4096);
    ASSERT_TRUE(
        EncodeOpLogBatchRecord(input, OpLogBatchEncoding::Binary, &raw));
    ASSERT_TRUE(EncodeOpLogBatchRecord(input, OpLogBatchEncoding::BinaryZstd,
                                       &compressed));
    ASSERT_EQ(1, compressed[4]);
    EXPECT_LT(compressed.size(), raw.size() / 8);
    OpLogBatchRecord output;
    auto wrong_size = compressed;
    PutU32(wrong_size, 5, 1);
    FixChecksum(wrong_size);
    EXPECT_FALSE(DecodeOpLogBatchRecord(wrong_size, &output));
    auto trailing = compressed;
    trailing.insert(trailing.size() - 4, "garbage");
    FixChecksum(trailing);
    EXPECT_FALSE(DecodeOpLogBatchRecord(trailing, &output));
    const auto frame = compressed.substr(9, compressed.size() - 13);
    trailing = compressed;
    trailing.insert(trailing.size() - 4, frame);
    FixChecksum(trailing);
    EXPECT_FALSE(DecodeOpLogBatchRecord(trailing, &output));
}

TEST(CompactOpLogCodecTest, RejectsUnknownFormatAndNullOutputs) {
    std::string wire;
    ASSERT_TRUE(
        EncodeOpLogBatchRecord(Batch(), OpLogBatchEncoding::Binary, &wire));
    OpLogBatchRecord output;
    for (const size_t offset : {size_t{3}, size_t{4}}) {
        auto changed = wire;
        changed[offset] = 99;
        FixChecksum(changed);
        EXPECT_FALSE(DecodeOpLogBatchRecord(changed, &output));
    }
    EXPECT_FALSE(DecodeOpLogBatchRecord(wire, nullptr));
    EXPECT_FALSE(
        EncodeOpLogBatchRecord(Batch(), OpLogBatchEncoding::Binary, nullptr));
    EXPECT_FALSE(EncodeOpLogBatchRecord(
        Batch(), static_cast<OpLogBatchEncoding>(99), &wire));
}

TEST(CompactOpLogCodecTest, IncompressiblePayloadUsesRawBinary) {
    auto input = Batch(1, 4096);
    RandomEngine random(12345);
    for (auto& byte : input.entries[0].payload) {
        byte = static_cast<char>(randomIndex(256, random));
    }
    std::string raw, adaptive;
    ASSERT_TRUE(
        EncodeOpLogBatchRecord(input, OpLogBatchEncoding::Binary, &raw));
    ASSERT_TRUE(EncodeOpLogBatchRecord(input, OpLogBatchEncoding::BinaryZstd,
                                       &adaptive));
    EXPECT_EQ(raw, adaptive);
}

TEST(CompactOpLogCodecTest, BoundsDictionaryExpansion) {
    // A 1 MiB tenant referenced 65 times would expand past the 64 MiB budget.
    std::string body("\1\1\x41\1\x80\x80\x40", 7);
    body.append(1024 * 1024, 'a');
    for (int i = 0; i < 65; ++i) body.append("\3\1\0\0", 4);
    OpLogBatchRecord output;
    std::string reason;
    EXPECT_FALSE(DecodeOpLogBatchRecord(Envelope(body), &output, &reason));
    EXPECT_NE(std::string::npos, reason.find("decoded strings"));
    EXPECT_TRUE(output.entries.empty());
}

TEST(CompactOpLogCodecTest, EnforcesEntryCountLimit) {
    std::string wire;
    auto batch = Batch(kMaxBinaryOpLogEntries, 0);
    ASSERT_TRUE(
        EncodeOpLogBatchRecord(batch, OpLogBatchEncoding::Binary, &wire));
    OpLogBatchRecord decoded;
    ASSERT_TRUE(DecodeOpLogBatchRecord(wire, &decoded));
    EXPECT_EQ(kMaxBinaryOpLogEntries, decoded.entries.size());
    ++batch.last_seq;
    auto extra = batch.entries.back();
    ++extra.sequence_id;
    batch.entries.push_back(std::move(extra));
    std::string sentinel = "unchanged";
    EXPECT_FALSE(
        EncodeOpLogBatchRecord(batch, OpLogBatchEncoding::Binary, &sentinel));
    EXPECT_EQ("unchanged", sentinel);
}

}  // namespace
}  // namespace mooncake::test
