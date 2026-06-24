#pragma once
/**
 * iceberg_lite Table — 高级读写 API (C++17)
 *
 * 提供：
 *   - Open(path)           → 加载表（读 metadata.json + manifest + data）
 *   - Create(path, schema) → 创建表
 *   - Append(records)       → 追加数据
 *   - Scan()               → 全表扫描
 */

#include <string>
#include <vector>
#include <variant>

#include "iceberg_lite/metadata.h"
#include "iceberg_lite/s3_io.h"

namespace iceberg_lite {

// ──── 数据值 ────
using Value = std::variant<
    std::nullptr_t,     // NULL
    bool,               // boolean
    int32_t,            // int
    int64_t,            // long
    float,              // float
    double,             // double
    std::string         // string/date/time/timestamp/binary
>;

// ──── 一行记录 ────
struct Record {
    std::vector<Value> values;   // 按 schema 字段顺序
};

// ──── 数据文件信息（从 manifest 中解析） ────
struct DataFile {
    std::string file_path;       // s3://... 或相对路径
    std::string file_format;     // "PARQUET"
    int64_t     record_count = 0;
    int64_t     file_size_bytes = 0;
    // 分区值: key=分区字段名, value=分区值
    std::map<std::string, std::string> partition;
    // 列统计 (lower_bounds, upper_bounds, null_counts 等) — 简单场景省略
};

// ──── IcebergTable ────
class IcebergTable {
public:
    // ──── 工厂方法 ────
    static IcebergTable Open(S3Client& client, const std::string& table_path);
    static IcebergTable Create(S3Client& client,
                                const std::string& table_path,
                                const Schema& schema,
                                const PartitionSpec& partition = PartitionSpec());

    // ──── 读操作 ────
    const TableMetadata& metadata() const { return metadata_; }
    const Schema&        schema() const { return metadata_.CurrentSchema(); }
    const std::vector<DataFile>& data_files() const { return data_files_; }

    // 全表扫描（从 Parquet 文件读取）
    std::vector<Record> ScanAll();
    int64_t             TotalRowCount() const;

    // ──── 写操作 ────
    // 追加一批记录（写入新 Parquet + manifest + metadata）
    void Append(const std::vector<Record>& records);

    // ──── 删除操作 ────
    // 删除满足 filter 的行。filter 是 PyIceberg 可解析的 SQL 字符串，
    // 如 "id == 1" 或 "score < 60 AND name == 'bob'"
    // filter 通过 JSON 字符串传递给 Python 脚本以避免引号注入问题
    void Delete(const std::string& filter);

    // ──── 辅助 ────
    std::string location() const { return metadata_.location; }
    std::string TablePath() const { return table_path_; }

private:
    IcebergTable() = default;

    S3Client*        client_ = nullptr;
    std::string      table_path_;
    TableMetadata    metadata_;
    std::vector<DataFile> data_files_;

    // 内部方法
    void LoadMetadata();
    void LoadManifest();
    void SaveMetadata();
};

}  // namespace iceberg_lite
