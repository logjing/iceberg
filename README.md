# iceberg_lite

轻量级 [Apache Iceberg](https://iceberg.apache.org/) C++17 实现，为 [`~/plugin`](../plugin)（openGauss 的 `iceberg_delta` FDW 插件）提供**把数据写入 S3/MinIO 上 Iceberg 表**的能力。

元数据层（类型系统、Schema、TableMetadata、S3 读写）完全用 C++17 实现，不依赖 JVM；数据层（Parquet 文件的读写、快照提交）通过 `popen` 桥接 Python 的 [PyIceberg](https://py.iceberg.apache.org/) + PyArrow 完成。这样既避开了 C++ 侧集成 Arrow/Parquet 的庞大依赖，又能复用 PyIceberg 对 Iceberg 规范的完整支持。

## 设计思路：为什么分两层

| 层 | 语言 | 职责 | 实现文件 |
|---|---|---|---|
| **元数据层** | 纯 C++17 | 类型系统、Schema/PartitionSpec/SortOrder、TableMetadata/Snapshot 的 JSON 往返、S3/MinIO 对象读写（libcurl + AWS Sig V4） | `src/schema.cc`、`src/metadata.cc`、`src/s3_io.cc` |
| **数据层** | Python 桥接 | Parquet 文件读写、manifest 解析、快照 commit、行级 `delete` | `src/table.cc`（`popen` 调用 PyIceberg/PyArrow/boto3） |

插件 `flush.cpp` 在外表 `INSERT` 截流落湖时调用 `IcebergTable::Open`/`Create`/`Append`/`Delete`，C++ 负责建表元数据和 S3 直连，重量级的 Parquet + snapshot 逻辑交给 Python。

## 目录结构

```
iceberg-lite/
├── CMakeLists.txt
├── README.md                       # 本文件
├── include/iceberg_lite/
│   ├── types.h                     # Iceberg 类型系统（TypeKind + 基本/复合类型）
│   ├── schema.h                    # Schema / PartitionSpec / SortOrder（含 JSON 往返）
│   ├── metadata.h                  # TableMetadata / Snapshot
│   ├── s3_io.h                     # S3Client（libcurl + AWS Sig V4）
│   └── table.h                     # IcebergTable 高级 API（Open/Create/Append/Scan/Delete）
├── src/                            # 对应实现
├── example/demo.cc                 # 用法演示
└── third_party/json.hpp            # nlohmann/json（header-only）
```

## 依赖

### 编译期（C++）

| 依赖 | 来源 | 路径 |
|---|---|---|
| libcurl | binarylibs | `/home/sjl/binarylibs/kernel/dependency/libcurl/comm` |
| OpenSSL (libssl/libcrypto) | binarylibs | `/home/sjl/binarylibs/kernel/dependency/openssl/comm` |
| libuuid | 系统 | `/usr/lib64`、`/usr/include` |
| nlohmann/json | 本仓库自带 | `third_party/json.hpp` |

> 静态库目标文件以 `-fPIC` 编译（CMakeLists 中的 `-O2 -g`），已验证含 GOT/PLT 重定位，可安全链接进插件的 `iceberg_delta.so` 共享库。
> 若手动 `g++` 链接 `libiceberg_lite.a`（绕过插件 Makefile），必须用 binarylibs 的 GCC 10.3 并加 `-D_GLIBCXX_USE_CXX11_ABI=0`，否则因 CXX11 ABI 不一致导致 `undefined reference`。

### 运行期（Python 桥接 —— `table.cc` 用到）

```bash
pip install "pyiceberg[s3fs]" pyarrow boto3
```

**S3 凭据经环境变量传递**：`table.cc` 在 `popen` 执行 Python 子进程前，用 `setenv()` 把当前 `S3Config` 注入进程环境（变量名见下表），Python 脚本从 `os.environ` 读取。凭据**不落盘**到 `/tmp` 脚本、也不进 `argv`/进程列表。`~/.bashrc` 中可设一套默认值（见「二、环境变量」）。

| 环境变量 | 用途 |
|---|---|
| `ICEBERG_S3_ENDPOINT` | MinIO/S3 端点（如 `http://172.168.22.25:19000`） |
| `ICEBERG_S3_BUCKET` | bucket 名（demo/桥接共用；插件侧 bucket 来自外表 option） |
| `ICEBERG_S3_ACCESS_KEY_ID` | Access Key |
| `ICEBERG_S3_SECRET_ACCESS_KEY` | Secret Key |
| `ICEBERG_S3_REGION` | 区域（默认 `us-east-1`） |

> 这套变量名与 `plugin/flush.cpp` 的 `ENV_S3_*` 完全一致：插件对每张外表做三级解析「外表 option > 环境变量 > 报错」，`table.cc` 的桥接复用同名变量，两层互通。

代码中固定使用：

- `pyiceberg.catalog.sql.SqlCatalog`，catalog 持久化在 `sqlite:////tmp/_iceberg_lite_catalog.db`（首次 `register_table` 时自动创建，无需手动初始化）
- 执行脚本临时落盘到 `/tmp/_iceberg_lite_{load_manifest,scan,append,delete}.py`（**仅含逻辑与表路径，不含凭据**）
- Python 头部（读 env、建 catalog/boto3、`_load_or_register`）集中在 `table.cc` 的 `kPyEnvHeader`，四段脚本复用

运行 `IcebergTable::Append`/`ScanAll`/`Delete` 前，本机必须能 `python3` 正常 `import pyiceberg, pyarrow, boto3`。

## 一、单独编译（生成静态库与 demo）

```bash
cd /home/sjl/iceberg-lite
mkdir -p build && cd build
cmake ..
make
```

产物：

- `build/libiceberg_lite.a` —— 静态库，供插件链接
- `build/iceberg_demo` —— `example/demo.cc` 的可执行演示（Schema/JSON 往返 + S3 连接 + 读取远程 Iceberg 表元数据）

运行 demo（需可访问的 MinIO/S3，参考 `example/demo.cc` 中的 endpoint）：

```bash
./iceberg_demo
```

可关闭示例编译：

```bash
cmake .. -DICEBERG_LITE_BUILD_EXAMPLES=OFF
```

## 二、环境变量（`~/.bashrc`）

为 demo 和插件提供默认 S3 凭据，已在 `~/.bashrc` 追加：

```bash
# ── iceberg-lite S3 配置 ──
export ICEBERG_S3_ENDPOINT="http://172.168.22.25:19000"
export ICEBERG_S3_BUCKET="sin"
export ICEBERG_S3_ACCESS_KEY_ID="sin"
export ICEBERG_S3_SECRET_ACCESS_KEY="sinSecretKey12345678"
export ICEBERG_S3_REGION="us-east-1"
```

生效方式：`source ~/.bashrc`（新终端自动加载）。demo 的 `S3Config::FromEnv()` 会优先读这套变量，缺失时回退到 `example/demo.cc` 内置默认值。

## 三、联合编译（与 `~/plugin` 的 `iceberg_delta` 插件一起构建）

这是本仓库的主要用途。流程分两步：**先生成静态库，再让插件 Makefile 链接它**。

### 前置：环境变量

编译/运行依赖 binarylibs 的 GCC 10.3 工具链，`~/.bashrc` 中需有（详见 `~/plugin/BUILD_AND_DEBUG.md`）：

```bash
export LD_LIBRARY_PATH=/home/sjl/binarylibs/buildtools/gcc10.3/gcc/lib64:\
/home/sjl/binarylibs/buildtools/gcc10.3/isl/lib:\
/home/sjl/binarylibs/buildtools/gcc10.3/mpc/lib:\
/home/sjl/binarylibs/buildtools/gcc10.3/mpfr/lib:\
/home/sjl/binarylibs/buildtools/gcc10.3/gmp/lib:$LD_LIBRARY_PATH
```

### 步骤 1：编译 iceberg_lite 静态库

```bash
cd /home/sjl/iceberg-lite
mkdir -p build && cd build && cmake .. && make
# 产物：/home/sjl/iceberg-lite/build/libiceberg_lite.a
```

### 步骤 2：编译插件

插件的 `~/plugin/Makefile` 已经通过两条变量接入本库：

```makefile
ICEBERG_LITE_DIR = /home/sjl/iceberg-lite
BINARYLIBS_DIR    = /home/sjl/binarylibs

# 头文件：iceberg_lite 公共头 + nlohmann/json
PG_CPPFLAGS += -I$(ICEBERG_LITE_DIR)/include
PG_CPPFLAGS += -I$(ICEBERG_LITE_DIR)/third_party
# 头文件：libcurl / openssl
PG_CPPFLAGS += -I$(BINARYLIBS_DIR)/kernel/dependency/libcurl/comm/include
PG_CPPFLAGS += -I$(BINARYLIBS_DIR)/kernel/dependency/openssl/comm/include

# 链接：iceberg_lite 静态库 + libcurl + libssl + libcrypto + libuuid
SHLIB_LINK += $(ICEBERG_LITE_DIR)/build/libiceberg_lite.a
SHLIB_LINK += $(BINARYLIBS_DIR)/kernel/dependency/libcurl/comm/lib/libcurl.so
SHLIB_LINK += $(BINARYLIBS_DIR)/kernel/dependency/openssl/comm/lib/libssl.so
SHLIB_LINK += $(BINARYLIBS_DIR)/kernel/dependency/openssl/comm/lib/libcrypto.so
SHLIB_LINK += -luuid
```

编译插件：

```bash
cd /home/sjl/plugin
make clean && make && make install
```

> `flush.o`（唯一引用 `iceberg_lite/*` 头的翻译单元）用自定义规则单独以 `-std=c++17 -fPIC` 编译，以避开 PGXS 默认 flag 与 openGauss PGXC 头的 C++17 不兼容问题。其余 `.o` 仍走 PGXS。

### 步骤 3：安装 NOT FENCED 函数库

openGauss 的 NOT FENCED 函数需从 `$libdir/proc_srclib/` 加载：

```bash
mkdir -p $GAUSSHOME/lib/postgresql/proc_srclib
ln -sf $GAUSSHOME/lib/postgresql/iceberg_delta.so \
       $GAUSSHOME/lib/postgresql/proc_srclib/iceberg_delta
```

> 内核重新 `make install` 会清空 `lib/postgresql/`，需重做插件 `make install` 与上面的符号链接。

### 一键脚本（汇总）

```bash
#!/bin/bash
set -e
# 1. 静态库
( cd /home/sjl/iceberg-lite && rm -rf build && mkdir build && cmake -S . -B build && cmake --build build )
# 2. 插件
( cd /home/sjl/plugin && make clean && make && make install )
# 3. proc_srclib 软链
mkdir -p "$GAUSSHOME/lib/postgresql/proc_srclib"
ln -sf "$GAUSSHOME/lib/postgresql/iceberg_delta.so" \
       "$GAUSSHOME/lib/postgresql/proc_srclib/iceberg_delta"
```

## API 速览

```cpp
#include "iceberg_lite/s3_io.h"
#include "iceberg_lite/schema.h"
#include "iceberg_lite/table.h"
#include "iceberg_lite/types.h"

using namespace iceberg_lite;

// 1. S3 配置（推荐 S3Config::FromEnv() 读 ~/.bashrc 中的 ICEBERG_S3_* 变量）
iceberg_lite::S3Config conf = iceberg_lite::S3Config::FromEnv();   // 或手动逐字段赋值
S3Config conf;
conf.endpoint   = "http://172.168.22.25:19000";  // MinIO
conf.access_key  = "sin";
conf.secret_key  = "sinSecretKey12345678";
conf.bucket      = "sin";
conf.region      = "us-east-1";
conf.path_style  = true;   // MinIO 必须 path-style

S3Client client(conf);

// 2. 建表 schema
Schema schema({
    std::make_shared<NestedField>(1, "id",    false, IntType::Get()),
    std::make_shared<NestedField>(2, "name",  false, StringType::Get()),
    std::make_shared<NestedField>(3, "score", false, DoubleType::Get()),
});

// 3. 打开或首次创建（plugin flush.cpp 的标准模式）
IcebergTable tbl = [&] {
    try { return IcebergTable::Open(client, "iceberg_warehouse/demo/employees"); }
    catch (...) { return IcebergTable::Create(client, "iceberg_warehouse/demo/employees", schema); }
}();

// 4. 追加（→ PyIceberg 写 Parquet + 新快照）
tbl.Append({
    Record{ {1, std::string("alice"), 95.5} },
    Record{ {2, std::string("bob"),   60.0} },
});

// 5. 全表扫描（→ PyIceberg to_arrow）
for (auto& rec : tbl.ScanAll()) { /* rec.values 按 schema 顺序 */ }

// 6. 行级删除（filter 是 PyIceberg 可解析的 SQL 表达式）
tbl.Delete("score < 60 AND name == 'bob'");
```

`S3Client` 也可单独用于直读对象（不触发 Python），例如读取某个 `*.metadata.json`：

```cpp
std::string meta_json = ReadFileToString(client, "path/to/00001-xxx.metadata.json");
auto table_meta = TableMetadata::FromJson(meta_json);
```

`Value` 用 `std::variant` 表达：`nullptr_t | bool | int32_t | int64_t | float | double | std::string`。

## Python 桥接的工作方式（重要）

`table.cc` 的 `Append`/`ScanAll`/`Delete` 并不直接读写 Parquet，而是：

1. 用 `std::ostringstream` 拼出一段 Python 脚本（含表路径、数据；**不含凭据**——凭据经环境变量传入）；
2. 写到 `/tmp/_iceberg_lite_*.py`；
3. `popen("python3 /tmp/_iceberg_lite_*.py")` 执行，子进程继承当前进程环境变量，脚本从 `os.environ` 读凭据；捕获 stdout；
4. 解析 JSON 输出回填到 C++ 结构。

其中 catalog 固定为 SqlCatalog，SQLite 文件 `/tmp/_iceberg_lite_catalog.db` 由 PyIceberg 在首次 `register_table` 时自动创建，多个进程/表共享。**表若不在 catalog 中（首次 flush 或换了 catalog db），脚本会先 `boto3` 列出 `metadata/` 下最新的 `*.metadata.json` 再 `register_table`。** `boto3` client 与 `SqlCatalog` 的 S3 凭据同样来自环境变量（`kPyEnvHeader` 里的 `_boto()`/`_catalog()`）。

已知约束：

- `Delete` 的 filter 通过 JSON 字符串传给 Python，避免引号注入；空 filter 视为无操作（防止误删全表）。
- C++ 侧在 `Append`/`Delete` 后不主动重载 metadata（依赖下次 `Open` 重新读取）。
- 凭据经 `SetS3Env()` 注入进程环境变量传给子进程，**不落盘、不进 `argv`**；脚本文件 `/tmp/_iceberg_lite_*.py` 只含逻辑与表路径，不含任何凭据明文。
- 插件场景下每张外表的凭据由 `flush.cpp` 解析后经环境变量刷新（`setenv(..., 1)` 覆盖式），多表指向不同 bucket 各取正确值。

## 参考

- Apache Iceberg Spec v2 — Table Metadata: <https://iceberg.apache.org/spec/#table-metadata>
- AWS Signature Version 4: <https://docs.aws.amazon.com/AmazonS3/latest/API/sig-v4-header-based-auth.html>
- 插件编译细节见 `~/plugin/BUILD_AND_DEBUG.md`、`~/plugin/README.md`
