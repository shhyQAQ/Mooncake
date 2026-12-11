#include "metadata_store.h"

#include <gtest/gtest.h>

namespace mooncake::test {
namespace {

MetadataPayload Payload() {
    MetadataPayload payload;
    payload.client_id = {123, 456};
    payload.size = 4096;
    payload.group_id = "";
    payload.session_id = "";
    payload.data_type = ObjectDataType::UNKNOWN;
    payload.hard_pinned = false;
    payload.residency_affinity_id = "";
    payload.kv_cache_kind = KVCacheKind::UNSPECIFIED;
    Replica::Descriptor replica;
    replica.id = 42;
    replica.status = ReplicaStatus::COMPLETE;
    replica.descriptor_variant = DiskDescriptor{"/cache/object", 4096};
    payload.replicas.push_back(std::move(replica));
    return payload;
}

TEST(OpLogMetadataPayloadTest, ElidesDefaultsWithoutChangingRestoredState) {
    const auto legacy = Payload();
    const auto legacy_wire = struct_pack::serialize<std::string>(legacy);
    auto current = legacy;
    const auto wire = std::move(current).SerializeForOpLog();
    EXPECT_LT(wire.size(), legacy_wire.size());
    MetadataPayload decoded;
    ASSERT_EQ(struct_pack::errc::ok,
              struct_pack::deserialize_to(decoded, wire));
    EXPECT_EQ(struct_pack::serialize<std::string>(legacy.ToStandbyMetadata()),
              struct_pack::serialize<std::string>(decoded.ToStandbyMetadata()));
    EXPECT_FALSE(decoded.group_id);
    EXPECT_FALSE(decoded.session_id);
    EXPECT_FALSE(decoded.residency_affinity_id);
    EXPECT_FALSE(decoded.hard_pinned);
    EXPECT_FALSE(decoded.object_checksum);
}

TEST(OpLogMetadataPayloadTest, PreservesNonDefaultsAndPresentZeroChecksum) {
    auto original = Payload();
    original.group_id = "group";
    original.session_id = "session";
    original.residency_affinity_id = "affinity";
    original.hard_pinned = true;
    original.data_type = ObjectDataType::KVCACHE;
    original.kv_cache_kind = KVCacheKind::DSA;
    original.object_checksum = 0;
    auto current = original;
    const auto wire = std::move(current).SerializeForOpLog();
    MetadataPayload decoded;
    ASSERT_EQ(struct_pack::errc::ok,
              struct_pack::deserialize_to(decoded, wire));
    EXPECT_EQ(struct_pack::serialize<std::string>(original.ToStandbyMetadata()),
              struct_pack::serialize<std::string>(decoded.ToStandbyMetadata()));
    ASSERT_TRUE(decoded.object_checksum);
    EXPECT_EQ(0u, *decoded.object_checksum);
}

}  // namespace
}  // namespace mooncake::test
