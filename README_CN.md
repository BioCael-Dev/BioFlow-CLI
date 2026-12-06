# BioFlow-CLI

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python](https://img.shields.io/badge/Python-3.9%2B-green.svg)](https://python.org)

**[English Documentation](README.md)**

专业的生物信息学 TUI（终端用户界面）工作流工具，支持完整的中英文国际化。

BioFlow-CLI 为常见的生物信息学任务提供实用的序列处理和环境管理功能，专为交互式使用和自动化脚本设计。

## 开源声明

BioFlow-CLI 是一个基于 **MIT 许可证** 发布的 **开源项目**。

- 您可以在商业或非商业场景中使用、修改和分发此项目。
- 您必须保留原始版权和许可证声明。
- 欢迎通过 Issue 和 Pull Request 提交贡献。

许可证全文：[MIT License](LICENSE)

## 功能特性

- **双模式运行** — 提供交互式 TUI (`bioflow`) 和脚本友好的 CLI (`bioflow ...`)
- **国际化支持** — 完整的中英文本地化；首次运行时选择语言，偏好保存至用户配置目录
- **环境管理器** — 一键检测和安装常用生物工具（FastQC、SAMtools、BCFtools、BWA、minimap2、BLAST+、Trimmomatic、Salmon），通过 Conda 管理
- **序列格式化** — 标准化 FASTA/FASTQ 文件，支持自定义行宽，并使用流式读写降低大文件内存占用
- **批量处理** — 支持目录递归扫描、多进程加速、多文件处理、进度跟踪及统计表格
- **序列比对** — 集成 BWA + SAMtools 完整流程，支持单端/双端输入、建索引、比对、排序、BAM 索引与比对统计
- **长读长质控与比对** — 支持普通或 gzip 压缩的 FASTA/FASTQ，流式统计 read 数、总碱基数、平均读长、N50 与 FASTQ Avg Q/Q20/Q30；使用 minimap2 的 ONT、PacBio HiFi、PacBio CLR preset 生成 BAM、BAI、flagstat 和结构化 JSON 摘要
- **变异检测** — 从参考 FASTA 与坐标排序 BAM 执行 BCFtools mpileup/call，使用 SAMtools 自动准备索引，按 QUAL/深度进行软过滤，并输出原始 BCF、压缩 VCF、Tabix 索引、BCFtools 统计、结构化变异摘要以及项目级 JSON/TSV 样本比较结果
- **BLAST 检索** — 集成 `makeblastdb` + `blastn` 基础核酸检索流程，输出标准 tabular 结果
- **QC 流程** — 集成 FastQC + Trimmomatic 的质量控制流水线，支持单端/双端输入
- **RNA-seq 定量** — 集成 FastQC + Salmon mapping-based 转录本定量，支持单端/双端 reads、自动构建或复用 Salmon 索引，并输出 `quant.sf`、映射指标、lane/replicate 样本设计元数据以及项目级 counts/TPM 矩阵
- **运行检查** — 提供 `bioflow inspect`，可汇总运行状态、关键输出、失败步骤与日志位置
- **HTML 运行报告** — 可将单次或多次工作流运行导出为单文件 HTML 汇总报告，并提供成功率卡片、失败摘要、样本搜索/排序、workflow 指标和结构化 JSON/TSV 汇总
- **项目批量运行** — 提供 `bioflow project`，可在一个 YAML 中混合执行 QC / 比对 / 长读长 / 变异检测 / 检索 / RNA-seq 样本，并生成项目级汇总、workflow 专属导出与 HTML 报告
- **失败诊断** — 为失败的 workflow 提供统一 CLI 诊断输出，包括失败步骤、失败命令、stderr 摘要和日志路径
- **YAML 工作流配置** — 可通过配置文件复用 QC / 比对 / 长读长 / 变异检测 / 检索 / RNA-seq 参数
- **Workflow Manifest** — 内置 manifest 描述 workflow 输入、关键输出、支持的 profile 和配置 schema 校验规则
- **结构化输出** — 支持 `--json` 输出，便于自动化集成和脚本调用
- **标准退出码** — 提供统一的成功 / 参数错误 / 运行时错误 / 依赖缺失状态码

## 工作流目录

通过 `bioflow workflows` 或 TUI 的 **[目录] 工作流能力** 菜单查看全部六类分析工作流。`bioflow workflows rnaseq` 查询单个工作流；`bioflow workflows --json` 和 `bioflow --json workflows` 输出带版本标识 `bioflow.workflow-catalog.v1` 的 JSON 目录。目录查询不运行分析工具，也不检测安装状态；本机工具状态可用 `bioflow env --list` 查看。

`bioflow/registry.py` 中的 manifest 是配置字段、依赖工具、CLI 命令摘要、TUI 菜单标识和报告输出选择的共同来源。六类分析工作流均支持 CLI、TUI、项目 YAML、inspect、resume 和报告。

| 命令 | 输入 / 参考 | 依赖工具 | 关键结果 | 示例配置 |
| --- | --- | --- | --- | --- |
| `qc` | 单端/双端 FASTQ | FastQC、Trimmomatic | 修剪 reads、双端未配对 reads、前后 FastQC | [qc.yml](examples/qc.yml) |
| `align` | 单端/双端 reads + 基因组 FASTA | BWA、SAMtools | 排序 BAM、BAI、flagstat | [align.yml](examples/align.yml) |
| `longread` | 长读长 FASTA/FASTQ + 基因组 FASTA | minimap2、SAMtools | BAM、BAI、flagstat、长度/质量摘要 | [longread.yml](examples/longread.yml) |
| `variant` | 按坐标排序 BAM + 基因组 FASTA | SAMtools、BCFtools | BCF、过滤 VCF.gz、索引、统计与摘要 | [variant.yml](examples/variant.yml) |
| `search` | 查询 FASTA + 核酸数据库 FASTA | makeblastdb、blastn | 命中 TSV 与摘要 | [search.yml](examples/search.yml) |
| `rnaseq` | 单端/双端 FASTQ + 转录本 FASTA 或 Salmon 索引 | FastQC、Salmon | quant.sf、meta_info、摘要、FastQC、索引 | [rnaseq.yml](examples/rnaseq.yml) |

六类工作流均接受 `system`、`conda`、`container` 执行后端。Conda 需要 `conda_env`；容器需要 `container_image`、Docker 或 Apptainer，以及选定环境/镜像中的相应工具。这些是已声明的命令包装能力，不表示所有平台/工具组合均已实测。基础程序要求 Python 3.9+；外部工具和容器运行时须支持所用操作系统。

目录列出标准 profile 名称 `local`、`workstation`、`hpc-slurm`。Profile 记录资源请求，命令仍在当前进程通过所选后端执行；`hpc-slurm` 不提交 Slurm 任务。为保持兼容，仍接受非空的自定义 profile 名称。既有工作流命令、平铺/分组 YAML 配置和旧运行 metadata 继续支持。`seq`、`batch`、`env`、`project`、`inspect`、`report` 属于六类分析 manifest 之外的工具或编排命令。用 `bioflow <command> --help` 查看参数；替换示例输入路径后执行 `bioflow <workflow> --config examples/<workflow>.yml`。混合项目参考 [project.yml](examples/project.yml)。

## 快速开始

### 安全安装（推荐）

```bash
# 下载安装脚本及其校验和
curl -LO https://github.com/BioCael-Dev/BioFlow-CLI/releases/latest/download/install.sh
curl -LO https://github.com/BioCael-Dev/BioFlow-CLI/releases/latest/download/install.sh.sha256

# 运行前验证完整性（平台特定）
# Linux：
sha256sum -c install.sh.sha256

# macOS：
shasum -a 256 -c install.sh.sha256

# Windows（PowerShell）：
# (Get-FileHash install.sh -Algorithm SHA256).Hash -eq (Get-Content install.sh.sha256).Split()[0]

# 如果验证失败，请勿继续 — 重新下载文件

# 运行安装程序（Linux/macOS）
bash install.sh
```

### 其他安装方式

```bash
# 克隆仓库
git clone https://github.com/BioCael-Dev/BioFlow-CLI.git
cd BioFlow-CLI

# 方式 A：使用安装脚本（不验证）
chmod +x install.sh && ./install.sh

# 方式 B：本地开发安装
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
pip install -e .
```

## 项目结构

```
BioFlow-CLI/
├── bioflow/
│   ├── __init__.py        # 包元数据 (版本号等)
│   ├── main.py            # TUI 入口与主菜单
│   ├── cli.py             # 非交互式 CLI 接口
│   ├── i18n.py            # 国际化核心模块
│   ├── env_manager.py     # 生物工具检测与安装
│   ├── bio_tasks.py       # 序列格式化任务逻辑
│   ├── alignment.py       # 序列比对流程
│   ├── longread.py        # minimap2 长读长质控与比对
│   ├── variant.py         # SAMtools + BCFtools 变异检测
│   ├── search.py          # BLAST 检索流程
│   ├── rnaseq.py          # FastQC + Salmon RNA-seq 定量
│   ├── pipeline.py        # QC 流程管理
│   ├── inspect.py         # 运行检查与诊断摘要
│   ├── report.py          # HTML 运行报告导出
│   ├── preflight.py       # 环境预检
│   └── locales/
│       ├── __init__.py    # 语言包注册
│       ├── en.py          # 英文字符串
│       └── zh.py          # 中文字符串
├── install.sh             # 双语安装脚本
├── pyproject.toml         # 构建配置
├── requirements.txt       # 依赖列表
├── examples/              # Workflow 与项目 YAML 示例
├── tests/                 # 自动化回归测试
├── LICENSE                # MIT 许可证
├── README.md              # 英文文档
└── README_CN.md           # 中文文档
```

## 使用说明

BioFlow-CLI 支持 **交互式 TUI 模式** 和 **非交互式 CLI 模式**。

### TUI 模式（交互式）

不带参数启动以进入交互式菜单：

```bash
bioflow
```

首次启动时，会提示您选择语言。选择结果会持久化保存，可随时通过设置菜单更改。

### CLI 模式（非交互式）

使用命令行参数进行自动化和脚本编写：

```bash
# 格式化单文件 FASTA/FASTQ（自动识别）
bioflow seq --input input.fasta --output output.fasta --width 80

# 批量格式化多个文件
bioflow batch --input-dir ./data --output-dir ./formatted --pattern "*.fasta" --width 80

# 带递归扫描的批量处理
bioflow batch -i ./data -o ./formatted -p "*.fastq" -r -w 60

# 使用 4 个工作进程加速批量处理
bioflow batch -i ./data -o ./formatted -p "*.fastq" -r --workers 4

# 运行单端 QC 流程，并指定统一运行目录
bioflow qc --input reads.fastq --outdir runs/qc-001 --adapter adapters.fa --minlen 36

# 运行双端 QC 流程
bioflow qc --input-r1 reads_1.fastq --input-r2 reads_2.fastq --outdir runs/qc-pe-001 --adapter adapters.fa --minlen 36

# 从配置文件运行 QC 流程
bioflow qc --config examples/qc.yml

# 以 conda 执行后端运行 QC
bioflow qc --input reads.fastq --profile workstation --backend conda --conda-env bioflow-env --threads 4 --memory 8G --queue short --time-limit 02:00:00

# 恢复中断的 QC 流程
bioflow qc --input reads.fastq --outdir runs/qc-001 --resume

# 运行单端序列比对流程
bioflow align --ref ref.fa --input reads.fastq --outdir runs/align-001 --output aligned.bam --threads 4

# 运行双端序列比对流程
bioflow align --ref ref.fa --input-r1 reads_1.fastq --input-r2 reads_2.fastq --outdir runs/align-pe-001 --output aligned.bam --threads 4

# 从配置文件运行序列比对流程
bioflow align --config examples/align.yml

# 以 conda 执行后端运行比对流程
bioflow align --ref ref.fa --input reads.fastq --threads 4 --profile workstation --backend conda --conda-env bioflow-env --memory 16G --queue short --time-limit 04:00:00

# 恢复中断的比对流程
bioflow align --ref ref.fa --input reads.fastq --outdir runs/align-001 --resume

# 运行 Oxford Nanopore 长读长质控与比对
bioflow longread --ref ref.fa --input nanopore_reads.fastq.gz --outdir runs/longread-001 --preset map-ont --threads 8 --sample-id sample-long

# 从配置文件运行 PacBio HiFi 长读长比对
bioflow longread --config examples/longread.yml --preset map-hifi

# 校验输入哈希、preset、输出和执行环境后恢复长读长运行
bioflow longread --ref ref.fa --input nanopore_reads.fastq.gz --outdir runs/longread-001 --resume

# 从坐标排序 BAM 检测并过滤变异
bioflow variant --ref ref.fa --bam aligned.sorted.bam --outdir runs/variant-001 --output sample.vcf.gz --min-qual 20 --min-depth 5 --threads 4 --sample-id sample-a

# 从配置文件运行变异检测
bioflow variant --config examples/variant.yml

# 校验参考/BAM 哈希、过滤参数、输出和执行环境后恢复变异检测
bioflow variant --ref ref.fa --bam aligned.sorted.bam --outdir runs/variant-001 --resume

# 运行 BLAST 核酸检索
bioflow search --db ref.fa --query query.fa --outdir runs/search-001 --output hits.tsv --evalue 1e-5 --max-target-seqs 20

# 仅展示前 3 个摘要命中
bioflow search --db ref.fa --query query.fa --output hits.tsv --top 3

# 从配置文件运行 BLAST 检索
bioflow search --config examples/search.yml

# 以 container 执行后端运行 BLAST 检索
bioflow search --db ref.fa --query query.fa --profile local --backend container --container-image ghcr.io/biocael-dev/bioflow-cli:latest --threads 2 --memory 4G

# 从转录组 FASTA 构建 Salmon 索引并运行双端 RNA-seq 定量
bioflow rnaseq --transcriptome transcripts.fa --input-r1 reads_1.fastq --input-r2 reads_2.fastq --outdir runs/rnaseq-001 --threads 8 --sample-id sample-a --group control --condition untreated --lane L001 --replicate 1

# 使用已有 Salmon 索引运行单端 RNA-seq 定量
bioflow rnaseq --index salmon-index --input reads.fastq --outdir runs/rnaseq-002 --library-type A

# 从配置文件运行 RNA-seq
bioflow rnaseq --config examples/rnaseq.yml

# 恢复中断的 RNA-seq 运行
bioflow rnaseq --transcriptome transcripts.fa --input reads.fastq --outdir runs/rnaseq-001 --resume

# 从单个 YAML 运行项目级批处理
bioflow project --config examples/project.yml

# 某个样本失败后继续后续样本
bioflow project --config examples/project.yml --continue-on-error

# 用 CLI 覆盖项目级默认执行参数
bioflow project --config examples/project.yml --profile workstation --backend conda --conda-env bioflow-env --threads 8 --memory 32G --queue short --time-limit 08:00:00

# 恢复中断的 BLAST 检索
bioflow search --db ref.fa --query query.fa --outdir runs/search-001 --resume

# 为单次运行导出 HTML 报告
bioflow report --input runs/qc-001 --output qc-report.html

# 为目录下多次运行导出 MultiQC 风格汇总 HTML 报告和结构化汇总
bioflow report --input runs --output runs-report.html --summary-json summary.json --summary-tsv summary.tsv --title "BioFlow 运行汇总"

# 检查运行目录状态、关键输出和日志路径
bioflow inspect --input runs/qc-001

# JSON 模式运行检查
bioflow --json inspect --input runs/qc-001

# 检查时同时显示最新 stderr 摘要
bioflow inspect --input runs/qc-001 --show-log tail

# 列出生物工具安装状态
bioflow env --list

# 安装指定工具
bioflow env --install fastqc
bioflow env --install salmon
bioflow env --install minimap2
bioflow env --install bcftools

# JSON 输出（便于自动化集成）
bioflow --json seq --input reads.fastq
bioflow --json batch -i ./data -o ./formatted
```

#### 退出码

| 代码 | 含义 |
|---|---|
| `0` | 成功 |
| `1` | 运行时错误（如：解析失败、遇错中断） |
| `2` | 参数错误（如：文件/目录不存在、无效宽度） |
| `3` | 依赖缺失（如：Conda、BWA、SAMtools 等未安装） |

#### 输出流

- **stdout**：结果数据和 JSON 输出（用于管道传输）
- **stderr**：进度消息、警告和错误信息

#### 检索结果摘要

- `bioflow search --top N` 可控制摘要展示的 Top hits 数量
- JSON 模式现包含 `summary.best_hit`、`summary.top_hits` 和聚合统计字段
- 原始 BLAST tabular 结果仍会写入 TSV 输出文件

#### YAML 工作流配置

- `bioflow qc --config qc.yml`
- `bioflow align --config align.yml`
- `bioflow search --config search.yml`
- `bioflow rnaseq --config rnaseq.yml`
- `bioflow longread --config longread.yml`
- `bioflow variant --config variant.yml`
- `bioflow project --config project.yml`
- 参数优先级为：CLI 显式参数 > YAML 配置 > 内置默认值
- `qc`、`align` 与 `rnaseq` 支持二选一输入方式：`input` 或 `input_r1` + `input_r2`
- `rnaseq` 必须且只能使用一种 Salmon 参考来源：`transcriptome` 或 `index`
- RNA-seq 可选记录 `sample_id`、`group`、`condition`、`lane` 和正整数 `replicate` 实验设计元数据
- 使用 `group` 或 `condition` 时必须同时提供两者
- 项目启用 RNA-seq group/condition 设计后，每个 RNA-seq 样本都必须提供这两个字段
- `longread` 需要一个参考 FASTA 和一个 FASTA/FASTQ reads 文件；`preset` 可选 `map-ont`、`map-hifi` 或 `map-pb`
- `variant` 需要一个参考 FASTA 和一个坐标排序 BAM；`caller` 使用 `bcftools`，`min_qual` 与 `min_depth` 用于标记 `LowQual` 软过滤记录
- `input` 不能与 `input_r1` / `input_r2` 混用
- workflow 与 project YAML 会在执行前按内置 workflow manifest 进行校验
- manifest 驱动的 schema 校验可提前发现未知字段、类型错误、非正数参数和 workflow 特定必填字段缺失
- `qc`、`align`、`longread`、`variant`、`search`、`rnaseq` 配置还支持执行元数据字段：`profile`、`threads`、`memory`、`queue`、`time_limit`、`backend`、`conda_env`、`container_image`
- `project` 配置可选顶层 `project:` 段，并支持 `outdir`、`continue_on_error`、`report_title`、`profile`、`threads`、`memory`、`queue`、`time_limit`、`backend`、`conda_env`、`container_image`、`samples`
- `samples` 中每个条目都必须包含 `sample_id`、`workflow` 以及对应 workflow 的必需字段
- 项目级执行字段会默认继承到样本级，样本级显式配置可覆盖项目默认值
- `project` 样本执行现在也会真正走和直接运行 workflow 相同的 backend wrapper
- 示例模板已放在 `examples/`

#### 工作流输出目录规范

- `qc`、`align`、`longread`、`variant`、`search`、`rnaseq` 统一使用标准运行目录布局
- 可通过 `--outdir` 指定运行根目录；未指定时会在输入文件旁自动创建 `qc_run`、`align_run`、`longread_run`、`variant_run`、`search_run` 或 `rnaseq_run`
- 每次运行都会生成 `logs/`、`results/`、`tmp/` 和 `metadata.json`
- `bioflow project` 会在项目根目录下生成按样本划分的运行目录，例如 `001-sample-qc-qc`
- 项目级运行还会额外生成 `project_summary.json`、`summary.json`、`summary.tsv` 和 `project_report.html`
- 包含 RNA-seq 样本的项目还会输出 `counts_matrix.tsv`（Salmon `NumReads`）、`tpm_matrix.tsv`（Salmon `TPM`）和 `sample_metadata.tsv`；矩阵只纳入成功且可解析的 Salmon 运行，元数据表保留失败、缺失结果和未运行样本
- 包含变异样本的项目还会输出 `variant_summary.json` 和 `variant_summary.tsv`，记录稳定的样本级指标、项目分类总计、失败/缺失/未运行诊断、参考基因组一致性分组以及可用于后续合并的 VCF/索引元数据
- `variant_summary.json` 使用 `bioflow.variant-summary.v1` schema；样本记录及对应 TSV 会稳定保留样本/状态、参考哈希、caller/过滤参数、VCF/索引、变异分类、平均 QUAL、合并候选状态和诊断字段
- `project_summary.json` 会在 `variant` 区块公开同一份数据，并提供 `project_counts`、样本记录及队列级 `reference_groups` / `merge_inputs` 契约
- `metadata.json` 现在额外记录 `metadata_schema_version`、输入文件大小 / 修改时间 / sha256、运行环境、工具版本和失败摘要
- `metadata.json` 现在还会写入统一的 `execution` 区块，记录 `profile`、`backend`、`conda_env`、`container_image`、资源请求参数和参数来源
- 每个 workflow step 现在还会记录 backend、原始命令、最终解析命令和环境指纹
- 双端 `qc` 会额外记录 `trimmed_r1`、`trimmed_r2`、`unpaired_r1`、`unpaired_r2`
- 双端 `align` 会记录 `input_r1`、`input_r2`、`bam`、`bai` 以及成对比对统计
- `rnaseq` 会记录包含 lane/replicate 的样本设计、FastQC/Salmon 步骤、`quant.sf`、Salmon 元数据、映射指标和转录本丰度摘要
- `longread` 会把输入格式、读长/N50、FASTQ 质量指标与比对指标分开记录，并保存 minimap2 preset、BAM/BAI/flagstat、QC 摘要和综合摘要路径
- `variant` 会记录参考/BAM 校验和、caller 与过滤参数、原始/解析命令、原始 BCF、过滤 VCF、Tabix 索引、BCFtools 统计和结构化变异指标
- 若运行失败，诊断日志会保留在 `logs/` 目录中，便于排错

#### 恢复执行与检查点

- `bioflow qc --resume`、`bioflow align --resume`、`bioflow longread --resume`、`bioflow variant --resume`、`bioflow search --resume`、`bioflow rnaseq --resume` 可从最近一次有效检查点恢复执行
- 已完成且输出有效的步骤会自动复用
- resume 判断除了检查产物是否存在，也会校验 metadata 步骤状态和关键输出描述字段
- resume 现在还会比较 execution 环境指纹；如果 profile、backend、环境或资源参数变化，将强制重算
- 长读长 resume 还会比较参考文件与 reads 的哈希、minimap2 preset 和 sample id，变化时不会复用旧产物
- 变异检测 resume 会比较参考/BAM 哈希、caller、过滤阈值、sample id、输出和执行环境，再决定是否复用各步骤
- 缺失或损坏的中间结果会被识别并重新计算
- TUI 模式下检测到可恢复运行目录时会给出恢复提示

#### 执行后端

- `system`：直接在宿主机执行工具
- `conda`：使用 `conda run -n <env>` 包装工具调用
- `container`：使用 `docker run` 或 `apptainer exec` 包装工具调用
- `metadata.json` 会同时保留原始工具命令和最终解析后的后端命令

#### 运行检查

- `bioflow inspect --input <run_dir>` 可输出运行状态、关键输出、失败步骤和日志路径
- `bioflow inspect --input <run_dir> --show-log tail` 可同时输出 stderr 最后若干行，便于快速排障
- `bioflow --json inspect --input <run_dir>` 可输出结构化诊断结果，便于脚本集成
- 旧版运行目录仍可读取，不要求必须包含所有新字段

#### 失败诊断

- 失败的 `qc`、`align`、`longread`、`variant`、`search`、`rnaseq` 会输出统一 CLI 诊断块
- 诊断块包含失败步骤、失败命令、stdout/stderr 日志路径和 stderr 摘要
- backend 感知的预检现在还能区分缺工具、缺 conda runtime、缺 conda 环境、缺 container runtime 或缺 container image
- 同一份诊断信息也会写入 `metadata.json` 的 `failure_details`

#### HTML 报告导出

- 任一运行的 `metadata.json` 无法读取时，整份报告会失败（退出码 1），并指出对应运行目录和原因；修复或移除该运行后重试。`project_summary.json` 无法读取时只打印警告，报告仍会生成
- `bioflow report --input <run_dir>` 可基于 `metadata.json` 导出单次运行报告
- `bioflow report --input <parent_dir>` 会扫描其一级子目录并合并多次运行结果
- `bioflow report --summary-json summary.json --summary-tsv summary.tsv` 可导出供下游脚本读取的聚合结果
- 生成的报告现在包含成功率卡片、失败摘要、样本搜索、运行排序、workflow/status 筛选、运行导航，以及按 workflow 提取的指标摘要
- QC 报告会汇总 trimmed 输出和 FastQC 结果目录
- align 报告会汇总 BAM / BAI / flagstat 输出以及关键比对指标
- search 报告会汇总 TSV / summary 输出、命中数和最佳命中
- RNA-seq 报告会汇总 `quant.sf`、Salmon 元数据、映射率、映射片段数和表达转录本数
- 长读长报告会独立汇总 BAM / BAI / flagstat、read 数、总碱基数、平均读长、N50、FASTQ 质量和比对率，不与短读长指标混用
- 变异检测报告会汇总原始 BCF、过滤及索引后的 VCF、BCFtools 统计、变异总数、PASS 数和 SNP/INDEL 数
- 项目级 RNA-seq 报告还会展示样本设计分组、counts/TPM 矩阵入口、样本元数据以及失败或缺失定量结果提示
- 项目级变异报告还会展示分类总计、可搜索的样本 PASS/filtered/SNP/INDEL/MNP 对比表、摘要导出入口、结果诊断和队列参考基因组一致性状态
- TUI 主菜单也已提供报告导出入口

#### 批量并发

- `bioflow batch --workers N` 可启用多进程批量格式化
- 默认值为 `1`
- 在多核机器上处理大量文件时可适当提高并发数

### 配置文件位置

| 操作系统 | 路径 |
|---|---|
| macOS | `~/Library/Application Support/bioflow/config.json` |
| Linux | `~/.config/bioflow/config.json`（或 `$XDG_CONFIG_HOME/bioflow/`） |
| Windows | `%APPDATA%\bioflow\config.json` |

## 输出数据契约

| 输出 | 版本与兼容性 |
| --- | --- |
| 运行目录的 `metadata.json` | `metadata_schema_version` 标识文件格式（`bioflow.metadata.v1`）。`version` 记录生成该运行结果的 BioFlow-CLI 版本。旧 metadata 可以缺少 schema 标识和可选区块。 |
| 报告导出 | `summary.json` 使用 `bioflow.summary.v1`。TSV 使用同一组运行指标，列顺序固定。TSV 单元格中的对象和数组是 JSON 字符串。缺失的标量在 JSON 中为 `null`、在 TSV 中留空，实测零值为 `0`。 |
| 项目导出 | `project_summary.json` 包含各工作流汇总。变异比较 JSON 使用 `bioflow.variant-summary.v1`，并提供对应的 TSV。既有 JSON 字段与 TSV 列可继续读取。 |

- 机器输出中的比对率和质量比例为 0 到 1 的数值，报告可将其显示为百分比。读长和 N50 的单位为碱基。
- RNA-seq 矩阵按转录本排列，列按项目顺序排列纳入的样本。counts 取 Salmon 的 `NumReads` 估计值，可以有小数。TPM 取 Salmon 的 `TPM`。已纳入样本缺少某个转录本时按零填充。失败、定量结果不可用和未运行的样本在诊断中列出。解释矩阵时应保留运行 metadata 中的样本 ID 和转录本参考或索引输入。
- 变异统计以 VCF 记录为单位。每条记录计入一个分类，非符号 ALT 只要存在与参考不同的长度便计入 INDEL。符号 ALT 和跨位点缺失计入 other。多等位统计与这些分类重叠。PASS 统计包含 FILTER 为 `PASS` 和 `.` 的记录。平均 QUAL 纳入有数值 QUAL 的记录，包括已过滤的记录。无数值 QUAL 时 JSON 为 `null`，TSV 留空。项目比较保留样本 ID、参考路径和已记录的参考 SHA256。
- CLI 退出码 `0` 表示命令完成，`1` 表示运行失败，`2` 表示输入或参数错误，`3` 表示缺少依赖。工作流启动后失败时，`--json` 返回包含预期 metadata 路径和可用诊断信息的错误对象。`inspect` 返回 `0` 表示成功读取目录，工作流结果应查看返回的运行状态。配置为出错后继续的项目会在结果中列出失败样本。

## 开发

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e .[dev]
```

## 项目状态

当前开发版本：**v1.1.4**

## 许可证

本项目基于 MIT 许可证开源。详见 [LICENSE](LICENSE)。
