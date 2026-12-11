#include "ha/oplog/oplog_batch_codec.h"
#include "ha/oplog/oplog_batch_types.h"

#include <gtest/gtest.h>
#include <xxhash.h>

#include <memory>
#include <sstream>
#include <string>
#include <vector>

#if __has_include(<jsoncpp/json/json.h>)
#include <jsoncpp/json/json.h>
#else
#include <json/json.h>
#endif

namespace mooncake::test {

namespace {

OpLogEntry MakeEntry(uint64_t seq, OpType type = OpType::PUT_END,
                     std::string key = "key", std::string payload = "value") {
    OpLogEntry entry;
    entry.sequence_id = seq;
    entry.timestamp_ms = 1234567890;
    entry.op_type = type;
    entry.tenant_id = "tenant";
    entry.object_key = std::move(key);
    entry.payload = std::move(payload);
    entry.checksum = static_cast<uint32_t>(
        XXH32(entry.payload.data(), entry.payload.size(), 0));
    entry.prefix_hash = static_cast<uint32_t>(
        XXH32(entry.object_key.data(), entry.object_key.size(), 0));
    return entry;
}

OpLogBatchRecord MakeBatch(uint64_t batch_id, std::vector<OpLogEntry> entries) {
    OpLogBatchRecord batch;
    batch.batch_id = batch_id;
    batch.entries = std::move(entries);
    batch.first_seq = batch.entries.front().sequence_id;
    batch.last_seq = batch.entries.back().sequence_id;
    return batch;
}

Json::Value ParseJson(const std::string& value) {
    Json::Value root;
    Json::CharReaderBuilder builder;
    std::string errors;
    std::istringstream stream(value);
    EXPECT_TRUE(Json::parseFromStream(builder, stream, &root, &errors))
        << errors;
    return root;
}

std::string WriteJson(const Json::Value& root) {
    Json::StreamWriterBuilder builder;
    builder["indentation"] = "";
    return Json::writeString(builder, root);
}

}  // namespace

TEST(OpLogBatchTypesTest, RejectsEmptyEntries) {
    OpLogBatchRecord batch;
    batch.batch_id = 1;
    batch.first_seq = 1;
    batch.last_seq = 1;

    std::string reason;
    EXPECT_FALSE(ValidateOpLogBatchRecordShape(batch, &reason));
    EXPECT_FALSE(reason.empty());
}

TEST(OpLogBatchTypesTest, RejectsFirstSeqMismatch) {
    auto batch = MakeBatch(1, {MakeEntry(2)});
    batch.first_seq = 1;

    std::string reason;
    EXPECT_FALSE(ValidateOpLogBatchRecordShape(batch, &reason));
    EXPECT_FALSE(reason.empty());
}

TEST(OpLogBatchTypesTest, RejectsLastSeqMismatch) {
    auto batch = MakeBatch(1, {MakeEntry(1)});
    batch.last_seq = 2;

    std::string reason;
    EXPECT_FALSE(ValidateOpLogBatchRecordShape(batch, &reason));
    EXPECT_FALSE(reason.empty());
}

TEST(OpLogBatchTypesTest, RejectsNonContiguousEntrySequence) {
    auto batch = MakeBatch(1, {MakeEntry(1), MakeEntry(3)});
    batch.last_seq = 3;

    std::string reason;
    EXPECT_FALSE(ValidateOpLogBatchRecordShape(batch, &reason));
    EXPECT_FALSE(reason.empty());
}

TEST(OpLogBatchTypesTest, RejectsZeroSchemaVersion) {
    auto batch = MakeBatch(1, {MakeEntry(1)});
    batch.schema_version = 0;

    std::string reason;
    EXPECT_FALSE(ValidateOpLogBatchRecordShape(batch, &reason));
    EXPECT_FALSE(reason.empty());
}

TEST(OpLogBatchTypesTest, AcceptsValidContiguousBatch) {
    auto batch = MakeBatch(1, {MakeEntry(1), MakeEntry(2), MakeEntry(3)});

    std::string reason;
    EXPECT_TRUE(ValidateOpLogBatchRecordShape(batch, &reason));
    EXPECT_TRUE(reason.empty());
}

TEST(OpLogBatchKeyLayoutTest, BuildsPaddedBatchRecordKey) {
    EXPECT_EQ("/oplog/clusterA/batches/00000000000000000001",
              BuildBatchRecordKey("clusterA", 1));
}

TEST(OpLogBatchKeyLayoutTest, BuildsDurablePrefixKey) {
    EXPECT_EQ("/oplog/clusterA/durable_prefix",
              BuildDurablePrefixKey("clusterA"));
}

TEST(OpLogBatchKeyLayoutTest, BuildsProducerViewKey) {
    EXPECT_EQ("/oplog/clusterA/producer_view",
              BuildProducerViewKey("clusterA"));
}

TEST(OpLogBatchKeyLayoutTest, BuildsBatchRangeBounds) {
    auto bounds = BuildBatchRecordRange("clusterA", 7);
    EXPECT_EQ("/oplog/clusterA/batches/00000000000000000008", bounds.begin_key);
    EXPECT_EQ("/oplog/clusterA/batches0", bounds.end_key);
}

TEST(OpLogBatchKeyLayoutTest, MaxBatchRangeIsEmpty) {
    auto bounds = BuildBatchRecordRange("clusterA", UINT64_MAX);
    EXPECT_EQ(bounds.begin_key, bounds.end_key);
}

TEST(OpLogBatchKeyLayoutTest, RejectsInvalidClusterId) {
    std::string reason;
    EXPECT_FALSE(ValidateOpLogBatchClusterId("bad/cluster", &reason));
    EXPECT_FALSE(reason.empty());
    EXPECT_TRUE(BuildBatchRecordKey("bad/cluster", 1).empty());
    EXPECT_TRUE(BuildDurablePrefixKey("bad/cluster").empty());
    EXPECT_TRUE(BuildProducerViewKey("bad/cluster").empty());
    auto bounds = BuildBatchRecordRange("bad/cluster", 1);
    EXPECT_TRUE(bounds.begin_key.empty());
    EXPECT_TRUE(bounds.end_key.empty());
}

TEST(OpLogBatchKeyLayoutTest, NormalizesTrailingSlashClusterId) {
    EXPECT_EQ("/oplog/clusterA/batches/00000000000000000001",
              BuildBatchRecordKey("clusterA/", 1));
}

TEST(OpLogDurablePrefixCodecTest, RoundTripsZeroPrefix) {
    DurablePrefix in;
    auto encoded = EncodeDurablePrefix(in);

    DurablePrefix out;
    std::string reason;
    ASSERT_TRUE(DecodeDurablePrefix(encoded, &out, &reason));
    EXPECT_EQ(in.batch_id, out.batch_id);
    EXPECT_EQ(in.last_seq, out.last_seq);
    EXPECT_TRUE(reason.empty());
}

TEST(OpLogDurablePrefixCodecTest, RoundTripsNonZeroPrefix) {
    DurablePrefix in{.batch_id = 9, .last_seq = 1024};
    auto encoded = EncodeDurablePrefix(in);

    DurablePrefix out;
    std::string reason;
    ASSERT_TRUE(DecodeDurablePrefix(encoded, &out, &reason));
    EXPECT_EQ(in.batch_id, out.batch_id);
    EXPECT_EQ(in.last_seq, out.last_seq);
    EXPECT_TRUE(reason.empty());
}

TEST(OpLogDurablePrefixCodecTest, PreservesCanonicalEncoding) {
    const std::string encoded =
        R"({"batch_id":9,"last_seq":1024,"schema_version":1})";

    DurablePrefix prefix;
    std::string reason;
    ASSERT_TRUE(DecodeDurablePrefix(encoded, &prefix, &reason));
    EXPECT_EQ(encoded, EncodeDurablePrefix(prefix));
    EXPECT_TRUE(reason.empty());
}

TEST(OpLogDurablePrefixCodecTest, IgnoresDetachedProducerViewField) {
    const std::string with_view =
        R"({"batch_id":9,"last_seq":1024,"producer_view_version":7,"schema_version":1})";
    const std::string canonical =
        R"({"batch_id":9,"last_seq":1024,"schema_version":1})";

    DurablePrefix prefix;
    std::string reason;
    ASSERT_TRUE(DecodeDurablePrefix(with_view, &prefix, &reason));
    EXPECT_EQ(canonical, EncodeDurablePrefix(prefix));
    EXPECT_TRUE(reason.empty());
}

TEST(OpLogDurablePrefixCodecTest, IgnoresUnknownFields) {
    DurablePrefix prefix;
    std::string reason;
    ASSERT_TRUE(DecodeDurablePrefix(
        R"({"batch_id":9,"last_seq":1024,"producer_view_version":7,"schema_version":1,"unknown":"ignored"})",
        &prefix, &reason));
    EXPECT_EQ(9u, prefix.batch_id);
    EXPECT_EQ(1024u, prefix.last_seq);
    EXPECT_TRUE(reason.empty());
}

TEST(OpLogDurablePrefixCodecTest, InvalidLastSeqLeavesOutputUnchanged) {
    DurablePrefix prefix{.batch_id = 11, .last_seq = 22};
    std::string reason;
    EXPECT_FALSE(DecodeDurablePrefix(
        R"({"batch_id":9,"last_seq":"invalid","schema_version":1})", &prefix,
        &reason));
    EXPECT_EQ(11u, prefix.batch_id);
    EXPECT_EQ(22u, prefix.last_seq);
    EXPECT_FALSE(reason.empty());
}

TEST(OpLogDurablePrefixCodecTest, RejectsMalformedPayload) {
    DurablePrefix out;
    std::string reason;
    EXPECT_FALSE(DecodeDurablePrefix("{", &out, &reason));
    EXPECT_FALSE(reason.empty());
}

TEST(OpLogDurablePrefixCodecTest, RejectsMalformedTypedFieldsWithoutThrowing) {
    DurablePrefix out;
    std::string reason;
    EXPECT_NO_THROW(EXPECT_FALSE(DecodeDurablePrefix(
        R"({"schema_version":"x","batch_id":"x","last_seq":"x"})", &out,
        &reason)));
    EXPECT_FALSE(reason.empty());
}

TEST(OpLogDurablePrefixCodecTest, RejectsUnsupportedSchemaVersion) {
    DurablePrefix out;
    std::string reason;
    EXPECT_FALSE(DecodeDurablePrefix(
        R"({"schema_version":2,"batch_id":1,"last_seq":1})", &out, &reason));
    EXPECT_FALSE(reason.empty());
}

TEST(OpLogBatchRecordCodecTest, RoundTripsSingleEntryBatch) {
    auto in = MakeBatch(3, {MakeEntry(10)});
    auto encoded = EncodeOpLogBatchRecord(in);

    OpLogBatchRecord out;
    std::string reason;
    ASSERT_TRUE(DecodeOpLogBatchRecord(encoded, &out, &reason));
    EXPECT_EQ(in.batch_id, out.batch_id);
    EXPECT_EQ(in.first_seq, out.first_seq);
    EXPECT_EQ(in.last_seq, out.last_seq);
    ASSERT_EQ(1u, out.entries.size());
    EXPECT_EQ(in.entries[0].sequence_id, out.entries[0].sequence_id);
    EXPECT_EQ(in.entries[0].payload, out.entries[0].payload);
    EXPECT_TRUE(reason.empty());
}

TEST(OpLogBatchRecordCodecTest, EncodesCompactArraySchema) {
    const auto encoded = EncodeOpLogBatchRecord(MakeBatch(
        3,
        {MakeEntry(10, OpType::PUT_END, "key", std::string("\0binary", 7))}));
    const auto root = ParseJson(encoded);

    ASSERT_TRUE(root.isArray());
    ASSERT_EQ(6u, root.size());
    EXPECT_EQ(kOpLogBatchRecordSchemaVersion, root[0].asUInt());
    EXPECT_EQ(3u, root[1].asUInt64());
    EXPECT_EQ(10u, root[2].asUInt64());
    EXPECT_EQ(10u, root[3].asUInt64());
    ASSERT_TRUE(root[4].isArray());
    ASSERT_EQ(1u, root[4].size());
    ASSERT_TRUE(root[4][0].isArray());
    EXPECT_EQ(4u, root[4][0].size());
    EXPECT_EQ(static_cast<uint8_t>(OpType::PUT_END), root[4][0][0].asUInt());
    EXPECT_EQ("tenant", root[4][0][1].asString());
    EXPECT_EQ("key", root[4][0][2].asString());
    EXPECT_EQ("AGJpbmFyeQ==", root[4][0][3].asString());
    EXPECT_EQ(std::string::npos, encoded.find("timestamp_ms"));
    EXPECT_EQ(std::string::npos, encoded.find("prefix_hash"));
    EXPECT_EQ(std::string::npos, encoded.find("sequence_id"));
}

TEST(OpLogBatchRecordCodecTest, RebuildsNonPersistedEntryFields) {
    auto in = MakeBatch(3, {MakeEntry(10)});
    ASSERT_NE(0u, in.entries[0].timestamp_ms);
    ASSERT_NE(0u, in.entries[0].prefix_hash);

    OpLogBatchRecord out;
    std::string reason;
    ASSERT_TRUE(
        DecodeOpLogBatchRecord(EncodeOpLogBatchRecord(in), &out, &reason));
    ASSERT_EQ(1u, out.entries.size());
    EXPECT_EQ(0u, out.entries[0].timestamp_ms);
    EXPECT_EQ(0u, out.entries[0].prefix_hash);
    EXPECT_TRUE(VerifyOpLogChecksum(out.entries[0]));
}

TEST(OpLogBatchRecordCodecTest, RoundTripsMultiEntryBatch) {
    auto in = MakeBatch(
        3, {MakeEntry(10), MakeEntry(11, OpType::REMOVE, "dead-key", "")});
    auto encoded = EncodeOpLogBatchRecord(in);

    OpLogBatchRecord out;
    std::string reason;
    ASSERT_TRUE(DecodeOpLogBatchRecord(encoded, &out, &reason));
    EXPECT_EQ(in.batch_id, out.batch_id);
    EXPECT_EQ(in.first_seq, out.first_seq);
    EXPECT_EQ(in.last_seq, out.last_seq);
    ASSERT_EQ(2u, out.entries.size());
    EXPECT_EQ(in.entries[1].op_type, out.entries[1].op_type);
    EXPECT_EQ(in.entries[1].object_key, out.entries[1].object_key);
    EXPECT_EQ(in.entries[1].payload, out.entries[1].payload);
}

TEST(OpLogBatchRecordCodecTest, RejectsCorruptedChecksum) {
    auto root =
        ParseJson(EncodeOpLogBatchRecord(MakeBatch(3, {MakeEntry(10)})));
    ASSERT_TRUE(root.isArray());
    ASSERT_EQ(6u, root.size());
    root[5] = root[5].asUInt() + 1;

    OpLogBatchRecord out;
    std::string reason;
    EXPECT_FALSE(DecodeOpLogBatchRecord(WriteJson(root), &out, &reason));
    EXPECT_FALSE(reason.empty());
}

TEST(OpLogBatchRecordCodecTest, RejectsMalformedTypedFieldsWithoutThrowing) {
    OpLogBatchRecord out;
    std::string reason;
    EXPECT_NO_THROW(EXPECT_FALSE(
        DecodeOpLogBatchRecord(R"(["x","x","x","x",[],"x"])", &out, &reason)));
    EXPECT_FALSE(reason.empty());
}

TEST(OpLogBatchRecordCodecTest, RejectsWrongElementCount) {
    OpLogBatchRecord out;
    std::string reason;
    EXPECT_FALSE(DecodeOpLogBatchRecord(R"([1,3,10,10,[]])", &out, &reason));
    EXPECT_FALSE(reason.empty());
}

TEST(OpLogBatchRecordCodecTest, RejectsCorruptedSequenceContinuity) {
    auto in = MakeBatch(3, {MakeEntry(10), MakeEntry(11)});
    auto root = ParseJson(EncodeOpLogBatchRecord(in));
    ASSERT_TRUE(root.isArray());
    root[3] = Json::UInt64(12);

    OpLogBatchRecord out;
    std::string reason;
    EXPECT_FALSE(DecodeOpLogBatchRecord(WriteJson(root), &out, &reason));
    EXPECT_FALSE(reason.empty());
}

TEST(OpLogBatchRecordCodecTest, RejectsUnsupportedSchemaVersion) {
    auto root =
        ParseJson(EncodeOpLogBatchRecord(MakeBatch(3, {MakeEntry(10)})));
    ASSERT_TRUE(root.isArray());
    root[0] = kOpLogBatchRecordSchemaVersion + 1;

    OpLogBatchRecord out;
    std::string reason;
    EXPECT_FALSE(DecodeOpLogBatchRecord(WriteJson(root), &out, &reason));
    EXPECT_FALSE(reason.empty());
}

TEST(OpLogBatchRecordCodecTest, RejectsInvalidBase64Payload) {
    auto root =
        ParseJson(EncodeOpLogBatchRecord(MakeBatch(3, {MakeEntry(10)})));
    ASSERT_TRUE(root.isArray());
    root[4][0][3] = "%%%";
    Json::Value checksum_payload(Json::arrayValue);
    for (Json::ArrayIndex i = 0; i < 5; ++i) {
        checksum_payload.append(root[i]);
    }
    const auto serialized = WriteJson(checksum_payload);
    root[5] =
        static_cast<Json::UInt>(XXH32(serialized.data(), serialized.size(), 0));

    OpLogBatchRecord out;
    std::string reason;
    EXPECT_FALSE(DecodeOpLogBatchRecord(WriteJson(root), &out, &reason));
    EXPECT_NE(std::string::npos, reason.find("base64"));
}

// Captured from the v1 codec before the single-serialization optimization.
// This is a wire compatibility fixture, independent of the current encoder.
const std::string kLegacyBatchRecord =
    R"WIRE([1,18446744073709551615,18446744073709551613,18446744073709551615,[[1,"tenant","a\u0000b\"\\\n\t\u0000","AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7PD0+P0BBQkNERUZHSElKS0xNTk9QUVJTVFVWV1hZWltcXV5fYGFiY2RlZmdoaWprbG1ub3BxcnN0dXZ3eHl6e3x9fn+AgYKDhIWGh4iJiouMjY6PkJGSk5SVlpeYmZqbnJ2en6ChoqOkpaanqKmqq6ytrq+wsbKztLW2t7i5uru8vb6/wMHCw8TFxsfIycrLzM3Oz9DR0tPU1dbX2Nna29zd3t/g4eLj5OXm5+jp6uvs7e7v8PHy8/T19vf4+fr7/P3+/w=="],[1,"tenant","\u4e2d\ud83c\udf19","AP8="],[3,"tenant","empty",""]],806984590])WIRE";

TEST(OpLogBatchRecordCodecTest, PreservesLegacyWireBytesAtSequenceLimit) {
    OpLogBatchRecord batch;
    batch.batch_id = UINT64_MAX;
    batch.first_seq = UINT64_MAX - 2;
    batch.last_seq = UINT64_MAX;
    std::string binary;
    for (int c = 0; c < 256; ++c) {
        binary += static_cast<char>(c);
    }
    batch.entries = {
        MakeEntry(batch.first_seq, OpType::PUT_END,
                  std::string("a\0b\"\\\n\t", 8), binary),
        MakeEntry(batch.first_seq + 1, OpType::PUT_END,
                  "\xe4\xb8\xad\xf0\x9f\x8c\x99", std::string("\0\xff", 2)),
        MakeEntry(batch.last_seq, OpType::REMOVE, "empty", ""),
    };

    EXPECT_EQ(kLegacyBatchRecord, EncodeOpLogBatchRecord(batch));
    OpLogBatchRecord decoded;
    std::string reason;
    ASSERT_TRUE(DecodeOpLogBatchRecord(kLegacyBatchRecord, &decoded, &reason))
        << reason;
    EXPECT_EQ(batch.batch_id, decoded.batch_id);
    EXPECT_EQ(batch.first_seq, decoded.first_seq);
    EXPECT_EQ(batch.last_seq, decoded.last_seq);
    ASSERT_EQ(batch.entries.size(), decoded.entries.size());
    for (size_t i = 0; i < batch.entries.size(); ++i) {
        EXPECT_EQ(batch.entries[i].sequence_id, decoded.entries[i].sequence_id);
        EXPECT_EQ(batch.entries[i].object_key, decoded.entries[i].object_key);
        EXPECT_EQ(batch.entries[i].payload, decoded.entries[i].payload);
        EXPECT_EQ(batch.entries[i].op_type, decoded.entries[i].op_type);
        EXPECT_EQ(batch.entries[i].tenant_id, decoded.entries[i].tenant_id);
    }
}

TEST(OpLogBatchRecordCodecTest, AcceptsReformattedLegacyRecord) {
    const auto root = ParseJson(kLegacyBatchRecord);
    Json::StreamWriterBuilder builder;
    builder["indentation"] = "  ";
    const auto formatted = Json::writeString(builder, root);
    ASSERT_NE(kLegacyBatchRecord, formatted);

    OpLogBatchRecord decoded;
    std::string reason;
    ASSERT_TRUE(DecodeOpLogBatchRecord(formatted, &decoded, &reason)) << reason;
    EXPECT_EQ(kLegacyBatchRecord, EncodeOpLogBatchRecord(decoded));
}

TEST(OpLogBatchRecordCodecTest, RejectsCorruptEntryWithoutChangingOutput) {
    auto root = ParseJson(kLegacyBatchRecord);
    root[4][1][2] = "corrupted-key";
    auto output = MakeBatch(9, {MakeEntry(7, OpType::REMOVE, "sentinel", "")});
    std::string reason;
    EXPECT_FALSE(DecodeOpLogBatchRecord(WriteJson(root), &output, &reason));
    EXPECT_NE(std::string::npos, reason.find("checksum"));
    EXPECT_EQ(9u, output.batch_id);
    EXPECT_EQ(7u, output.first_seq);
    EXPECT_EQ(7u, output.last_seq);
    ASSERT_EQ(1u, output.entries.size());
    EXPECT_EQ("sentinel", output.entries[0].object_key);
}

}  // namespace mooncake::test
