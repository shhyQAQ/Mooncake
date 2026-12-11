#pragma once

#include <string>
#include <string_view>

#include "ha/oplog/oplog_batch_types.h"

namespace mooncake {

inline constexpr size_t kMaxBinaryOpLogBodyBytes = 64 * 1024 * 1024;
inline constexpr size_t kMaxBinaryOpLogEntries = 65536;

bool EncodeBinaryOpLogBatch(const OpLogBatchRecord& batch, bool compress,
                            std::string* output, std::string* reason);
bool DecodeBinaryOpLogBatch(std::string_view value, OpLogBatchRecord* batch,
                            std::string* reason);

}  // namespace mooncake
