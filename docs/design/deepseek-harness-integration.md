# 集成 WeKnora 到 DeepSeek Harness 设计文档

状态：已实现，对应插件 `packages/dsh-weknora`（`@wxg-prc-cpg/dsh-weknora`）。日期：2026-12-22。

相关实现与文档：

- [packages/dsh-weknora](../../packages/dsh-weknora/README_CN.md)
- [DeepSeek Harness 插件使用文档](../../website-docs/05-clients/08-deepseek-harness.md)
- [API 契约夹具](../../packages/dsh-weknora/test/fixtures/api-contract.json)

## 1. 背景与目标

DeepSeek Harness（以下简称 dsh）是运行 Agent 的宿主环境。它自带的 `grep`、`glob` 只能查看工作区文件，`web_search` 只能访问互联网，本身不具备组织知识库的检索、向量召回或 RAG 能力。WeKnora 提供知识库管理、混合检索、文档解析与切片、带引用的问答等能力，但缺少与 dsh 的直接集成。

本集成的目标是把 WeKnora 的知识能力作为 dsh 工具暴露给 Agent，使 Agent 能在回答和任务执行过程中：

1. 列举当前凭据可见的知识库；
2. 混合检索知识库片段，并将原文、得分和来源交还给 Agent 自行推理；
3. 在命中文档后按顺序读取整篇文档，支持分页；
4. 将跨多篇文档的综合问题委托给 WeKnora 服务端回答，并返回引用、会话 ID 与服务端工具调用。

同时满足以下非功能要求：

- **只读、最小权限**：不提供入库、修改分块、删除知识库等写操作；
- **证据优先**：默认让 Agent 基于原文推理，服务端成稿答案仅作为补充手段；
- **上下文可控**：对片段、文档正文和引用做显式预算截断，截断状态对模型可见；
- **错误可理解**：面向模型的错误说明应指出参数或权限问题，而不是裸露传输层异常；
- **零运行时依赖**：插件只依赖 dsh 暴露的工具注册契约，不绑定 harness 内部包版本；
- **双侧契约防漂移**：插件与 WeKnora 服务端任一侧的接口变更都能在 CI 中被发现。

## 2. 范围与非目标

### 2.1 范围内

- 以 dsh 插件形式接入一个或多个 WeKnora 部署；
- 提供 `list_knowledge_bases`、`search`、`read_document`、`ask` 四个工具；
- 支持 API Key、平台级 Key + 租户 ID 两种鉴权方式；
- 支持配置默认知识库范围、自定义 Agent、超时、结果数量和片段字符预算；
- 支持引用中的文件资源链接在 dsh 中直接展示；
- 提供单元测试、API 契约测试和 dsh 内端到端集成测试。

### 2.2 非目标

- 不实现知识库写入、文档上传、切片编辑或删除；
- 不在 dsh 侧重新实现向量检索、重排或 RAG 流水线；
- 不替代 WeKnora 的模型配置、权限体系和 Agent 配置；
- 不引入 MCP 桥接层；
- 不修改 dsh 本身，不依赖未公开的 harness 内部模块。

## 3. 总体架构

插件运行在 dsh 进程内，通过 Cordis 的生命周期挂载，向 dsh 的工具注册表注册普通工具定义对象；工具执行时直接调用 WeKnora 的 REST/SSE 接口。

```mermaid
flowchart LR
    User[用户] --> DSH[DeepSeek Harness]
    DSH --> LLM[模型]
    LLM -->|工具调用| Plugin[dsh-weknora 插件]
    Plugin -->|HTTP JSON / SSE| API[WeKnora API]
    API --> KB[(知识库/向量与全文索引)]
    API --> Model[WeKnora 侧模型]
    API --> Session[(WeKnora 会话)]
```

### 3.1 组件职责

| 组件 | 职责 |
|---|---|
| `src/index.ts` | 插件入口：声明 `inject = ['tools']`，校验配置，创建客户端并注册工具 |
| `src/config.ts` | 配置结构、默认值、加载期校验与规范化 |
| `src/client.ts` | WeKnora REST/SSE 客户端：鉴权头、超时、错误归一化、资源链接回退、SSE 解析 |
| `src/tools.ts` | 四个工具的参数 Schema、执行逻辑、作用域解析、结果投影 |
| `src/render.ts` | 工具返回值到模型可读文本的纯函数投影与截断工具 |
| `src/harness.ts` | 插件所依赖的 dsh 工具契约的结构化类型声明，避免运行时依赖 |

插件通过 `ctx.tools.register(definition)` 注册工具，每个注册都作为 Cordis effect，卸载或重配置插件时可自动撤销工具，无需重启进程。

## 4. 工具设计

### 4.1 工具清单

工具名统一由 `toolPrefix` 加后缀组成，默认前缀为 `weknora`。

| 工具 | 对应 WeKnora 接口 | 用途 |
|---|---|---|
| `weknora_list_knowledge_bases` | `GET /knowledge-bases` | 列出当前凭据可见的知识库及 ID |
| `weknora_search` | `POST /knowledge-search` + `GET /knowledge/search` | 混合检索片段，同时按名称匹配文档 |
| `weknora_read_document` | `GET /chunks/:knowledge_id` + `GET /knowledge/:id` | 按顺序拼回整篇文档正文，支持分页 |
| `weknora_ask` | `POST /sessions`、`POST /knowledge-chat/:id` 或 `POST /agent-chat/:id` | 由 WeKnora 服务端生成带引用的答案，可续接会话 |

### 4.2 `weknora_search`

**输入参数**

- `query`（必填）：自然语言查询；
- `knowledge_base_ids`：限定知识库；
- `knowledge_ids`：限定具体文档；
- `max_results`：返回片段数，上限受配置 `maxResults` 约束。

**执行流程**

1. 解析检索范围（见 §5）。
2. 并行发起两个请求：
   - `POST /knowledge-search` 做向量 + 关键词混合检索；
   - `GET /knowledge/search?keyword=&limit=` 按标题/文件名查找文档。
3. 第二个请求属于增强能力，失败时静默降级为空列表，不影响主要检索结果。
4. 对命中片段按 `maxChunkChars` 截断，并输出 `rank`、`chunk_id`、`knowledge_id`、`document`、`chunk_index`、`score`、`content`、`truncated`。
5. 按名称命中的文档仅在调用范围内保留，并排除已被片段命中的文档，避免重复。

**设计要点**

- 检索结果返回原文而非模型摘要，使 Agent 的结论可审计；
- 同时匹配片段内容与文档名称，解决“某文档正文用词与标题不同”导致按名称找不到的问题；
- 每条命中都携带 `knowledge_id`，供 Agent 继续调用 `read_document`。

### 4.3 `weknora_read_document`

**输入参数**

- `knowledge_id`（必填）；
- `page`：从 1 开始，默认 1，最大 10000；
- `page_size`：默认 20，最大 100。

**执行流程**

1. 调用 `GET /chunks/:knowledge_id` 获取分页切片；
2. 第一页额外调用 `GET /knowledge/:id` 获取标题和摘要（`description`），失败时降级为空元数据；
3. 按 `chunk_index` 排序后用空行拼回正文；
4. 正文截断预算为 `maxChunkChars × max(1, min(实际切片数, 10))`；
5. 返回分页信息、`has_more`、`truncated`、标题和摘要。

**设计要点**

- 检索给出的是碎片，读到命中片段后通常需要上下文；按文档读取补齐这一缺口；
- 第一页即给出标题与摘要，避免 Agent 为了判断文档是否相关而翻页到底；
- 摘要和正文均为上下文，不是载荷，元数据获取失败不应阻止正文返回。

### 4.4 `weknora_ask`

**输入参数**

- `query`（必填）；
- `knowledge_base_ids`：限定检索范围；
- `agent_id`：指定自定义 Agent，走服务端 ReAct 流水线；
- `session_id`：续接已有 WeKnora 会话；
- `web_search`：允许 WeKnora 侧同时进行网络搜索（受部署能力限制）。

**执行流程**

1. 未提供 `session_id` 时，先 `POST /sessions` 创建会话，标题为 `dsh: <截断到 60 字符的问题>`；
2. 根据是否指定 `agent_id` 选择：
   - 无 `agent_id`：`POST /knowledge-chat/:sessionId`（RAG 流水线）；
   - 有 `agent_id`：`POST /agent-chat/:sessionId`（Agent 流水线，请求体带 `agent_id` 与 `agent_enabled: true`）；
3. 以 `text/event-stream` 读取应答，解析 `answer`、`references`、`tool_call`、`error`、`complete` 等事件；
4. 只有在收到 `complete` 事件后才返回答案；流提前中断视为失败，避免把不完整答案当作完整结论交给模型；
5. 引用数量受 `maxResults` 限制，引用片段内容按 `maxChunkChars` 截断；
6. 返回答案、引用、服务端工具调用名称、实际会话 ID 与流水线类型。

**设计要点**

- `ask` 在 WeKnora 服务端再运行一次模型，适合跨多篇文档的综合问题；工具描述中明确引导模型优先使用更快的 `search`；
- 会话是 WeKnora 侧的真实副作用：问答会记录在 WeKnora 会话历史中，但不会修改知识库内容；
- 返回 `session_id`，支持多轮追问；
- 设置自定义 Agent 时，范围解析交给服务端 Agent 的知识库选择模式；插件不会主动填满所有可见知识库，避免覆盖 Agent 自身配置。若配置了默认 `knowledgeBaseIds` 或调用显式传入，则按显式范围传递。

### 4.5 `weknora_list_knowledge_bases`

返回当前凭据可见的知识库 `id`、`name`、`description` 和总数。工具描述明确说明 `search` 已默认覆盖全部可见知识库，仅在需要汇报可用范围或缩小后续检索范围时使用，减少不必要的模型往返。

## 5. 检索范围解析

范围解析顺序如下：

1. 调用参数中显式传入的 `knowledge_base_ids`；
2. 配置中的默认 `knowledgeBaseIds`；
3. 若调用仅通过 `knowledge_ids` 限定文档，则无需再解析知识库范围；
4. 否则调用 `GET /knowledge-bases` 解析当前凭据可见的全部知识库 ID。

解析结果按进程缓存（共享同一个 Promise），`search` 与 `ask` 复用；请求失败时清除缓存，下次调用可重试。

**原因**

- `POST /knowledge-search` 在未指定范围时会直接拒绝；
- RAG 问答在未指定范围时会“没有检索到任何内容”却仍生成答案；
- 让模型先挑知识库往往不可靠，因为知识库命名可能缺乏区分度；共享向量存储时扇出到全部可见知识库成本可控。

## 6. WeKnora API 映射与鉴权

### 6.1 接口映射

| 插件操作 | 方法与路径（相对 `/api/v1`） | 关键请求字段 |
|---|---|---|
| 列出知识库 | `GET /knowledge-bases` | — |
| 混合检索 | `POST /knowledge-search` | `query`、`knowledge_base_ids`、`knowledge_ids` |
| 按名称查找文档 | `GET /knowledge/search` | `keyword`、`limit` |
| 文档元数据 | `GET /knowledge/:id` | — |
| 文档切片 | `GET /chunks/:knowledge_id` | `page`、`page_size` |
| 创建会话 | `POST /sessions` | `title` |
| RAG 问答 | `POST /knowledge-chat/:session_id` | `query`、`channel: "api"`、`knowledge_base_ids`、`web_search_enabled` |
| Agent 问答 | `POST /agent-chat/:session_id` | 同上，另加 `agent_id`、`agent_enabled: true` |

响应按 WeKnora 的统一信封解析：`data` 为主体，分页接口额外读取 `total`、`page`、`page_size`。

### 6.2 鉴权

- API Key 通过 `X-API-Key` 头发送；
- 平台级 API Key 需要配置 `tenantId`，通过 `X-Tenant-ID` 选择工作空间；
- `list`、`search`、`read_document` 需要 `retrieve` 能力；
- `ask` 需要 `chat` 能力。

插件自身不存储或校验权限，最终访问控制由 WeKnora 服务端按 Key 的能力和资源授权执行。

## 7. 资源链接与引用图片

默认 `resourceUrls: public`，所有请求附带 `resource_urls=public`，要求 WeKnora 将片段/引用中的 `resource://` 句柄转换为可直接加载的 HTTP(S) 链接，以便 dsh 网页端渲染 Markdown 图片。

若限定知识库范围的 API Key 请求 `resource_urls=public` 时收到 403，且错误信息表明与 `resource_urls=public` 有关，客户端会：

1. 将本次请求切换为 `handle` 模式重试一次；
2. 在当前客户端实例中保持 `handle` 模式，避免后续调用重复触发 403。

该回退同时适用于普通 JSON 请求和 `ask` 的 SSE 请求。`handle` 模式保留内部 `resource://` 引用，需由具备相应访问能力的客户端解析。

## 8. 配置设计

配置来自 dsh profile 的 Cordis patch 行；插件自带 `cordis.patch.yml` 读取环境变量作为默认值：

| 环境变量 | 配置字段 |
|---|---|
| `WEKNORA_BASE_URL` | `baseUrl` |
| `WEKNORA_API_KEY` | `apiKey` |
| `WEKNORA_KNOWLEDGE_BASE_IDS` | `knowledgeBaseIds`（逗号分隔） |
| `WEKNORA_AGENT_ID` | `agentId` |
| `WEKNORA_RESOURCE_URLS` | `resourceUrls` |

| 字段 | 默认值 | 说明 |
|---|---|---|
| `baseUrl` | `http://localhost:8080/api/v1` | 缺少 `/api/v1` 时自动补全，仅允许 http/https |
| `apiKey` | 未设置 | `X-API-Key` |
| `tenantId` | 未设置 | `X-Tenant-ID` |
| `knowledgeBaseIds` | `[]` | 默认知识库范围；为空时解析全部可见知识库 |
| `agentId` | 未设置 | `ask` 使用自定义 Agent 流水线 |
| `maxResults` | `8` | 检索结果与引用条数上限 |
| `maxChunkChars` | `1200` | 单片段/引用字符预算 |
| `requestTimeoutMs` | `30000` | 检索、读文档等非流式请求超时 |
| `chatTimeoutMs` | `300000` | `ask` 流式回答超时 |
| `resourceUrls` | `public` | `public` 或 `handle` |
| `toolPrefix` | `weknora` | 工具名前缀，须匹配 `^[a-z][a-z0-9_]*$` |
| `tools.*` | 全部 `true` | 各工具注册开关，至少保留一个 |

**设计要点**

- 配置在插件加载阶段一次性校验并汇总所有错误，而不是等模型首次调用工具才暴露；
- `tools.*` 允许按场景裁剪工具，减少 prompt 占用；
- 多部署场景通过多行插件配置 + 不同 `toolPrefix` 实现，例如 `internal_kb_search` 与 `public_kb_search`；
- patch 行是对整块 `config` 的替换，覆盖时需保留所需字段。

## 9. 错误处理、超时与上下文治理

### 9.1 错误处理

- 非 2xx 响应统一转换为 `WeknoraApiError`，包含 HTTP 状态码和 WeKnora 返回的错误原因；错误信息中不包含 API Key；
- 非 JSON 响应、传输失败、流中断均转换为带上下文的信息；
- SSE 中服务端的 `error` 事件直接抛出错误，避免模型收到静默空答案；
- 面向模型的参数错误（如缺少 `query`、凭据看不到任何知识库）在插件侧提前抛出，错误文本指出应修正的参数或凭据范围；
- 元数据查询和按名称检索属于增强能力，失败时降级，不阻断主流程。

### 9.2 超时与取消

- 每个请求同时受 harness 传入的 `AbortSignal` 和配置超时约束（`AbortSignal.any` + 超时信号）；
- 非流式请求使用 `requestTimeoutMs`，`ask` 使用更长的 `chatTimeoutMs`，因为服务端包含模型调用与工具执行时间；
- harness 取消调用时，错误信息区分为“被取消”或“超时”。

### 9.3 上下文治理

- 检索片段、文档正文、引用片段均按字符预算截断；
- 截断通过 `truncated: true` 或渲染文本中的 `(passage truncated)`、`(content truncated)` 明确告知模型；
- 长文档通过 `page`/`has_more` 提示继续翻页；
- 工具返回同时提供规范化的结构化值和 `output.render` 投影，模型看到精简文本，需要时仍可从结构化值中获得完整字段。

## 10. 安全与数据流

1. 凭据只存在于 dsh 插件配置或进程环境变量中，仅通过请求头发送给配置的 WeKnora 地址；
2. 插件不提供任何写入知识库的工具，最小权限只需 `retrieve`（`ask` 另需 `chat`）；
3. 平台级 Key 通过 `tenantId` 限定工作空间；
4. 知识库内容会作为工具结果进入 dsh 会话并发送给模型，需遵循部署自身的模型与数据合规策略；
5. `weknora_ask` 会在 WeKnora 侧创建会话和消息记录，调用方需知晓这一服务端副作用；
6. 可选 `web_search` 会把检索意图转发给 WeKnora，由部署决定是否允许；
7. 日志只记录已注册工具名和目标地址，不记录 Key 或知识内容。

## 11. 兼容性与契约测试

dsh 处于 developer preview，接口可能发生破坏性变更。插件采取以下策略：

- 在 `src/harness.ts` 中只声明所用到的结构性类型，不引入任何运行时依赖；shipped 代码仅向 `ctx.tools.register()` 传递普通对象；
- 使用 `test/fixtures/api-contract.json` 记录插件发出的每一个 WeKnora 调用及读取的响应字段；
- 插件侧 `test/contract.test.mjs` 断言实现仍只发出这些调用；
- WeKnora 侧 `contract/contract_test.go` 用真实的 Go 请求结构体以 `DisallowUnknownFields` 解码插件请求体，并断言响应仍提供契约字段；
- 任一侧字段或路径改名，CI 失败而不是在用户 Agent 中运行期失败。

已针对 dsh `0.1.0-rc.8` 与 WeKnora `0.8.0` 验证；无界面端到端测试使用 dsh `0.2.2-rc.5`、模拟 WeKnora 后端和确定性模型。

## 12. 测试策略

| 层次 | 覆盖内容 |
|---|---|
| 配置单元测试 | 默认值、URL 规范化、非法字段收集、工具开关、前缀校验 |
| 客户端单元测试 | 请求头、查询参数、超时/取消、错误解析、SSE 组装、403 资源模式回退 |
| 工具单元测试 | 范围解析与缓存、结果投影、截断标记、`ask` 会话与流水线选择、按名称匹配降级 |
| 契约测试 | 插件发出的调用与夹具一致；WeKnora 服务端接受请求并提供读取字段 |
| 端到端测试 | 将插件装入临时 dsh profile，使用 mock WeKnora 与确定性 OpenAI 兼容模型，断言 harness 真实调用工具且答案来自工具返回内容 |

端到端测试需要带 zstd 的 Node（≥22.15 或 ≥24）以及 PATH 上的 pnpm ≥ 10，用于 dsh 会话持久化和 `dsh plugin add`；插件自身仅要求 Node ≥ 20.11。

## 13. 备选方案与设计取舍

| 方案 | 结论 | 原因 |
|---|---|---|
| 复用 WeKnora MCP Server | 未采用 | 原生插件可直接定义工具 Schema、输出投影和截断策略，减少协议桥接依赖，且能精确映射到现有 REST/SSE 能力 |
| 只提供 `ask` 工具 | 未采用 | 服务端成稿答案缺少可审计证据且延迟高；`search` + `read_document` 让 Agent 自己推理更透明 |
| 只提供检索类工具 | 未采用 | 跨多篇文档的综合问题需要多轮检索，`ask` 可一次委派给 WeKnora 的 RAG/Agent 流水线 |
| 模型显式选择知识库 | 未采用为默认 | 知识库命名往往不足以区分，且未选范围会导致检索被拒或空答；默认解析全部可见知识库更稳定 |
| 每次调用重新列出知识库 | 未采用 | 增加往返延迟；按进程缓存并在失败时清除足够 |
| 流式把答案增量交给模型 | 未采用 | 工具调用契约返回完整结果；先完整接收并校验 `complete` 可避免半截答案被误用 |
| 返回 `resource://` 句柄 | 仅回退时使用 | dsh 只能渲染 HTTP(S) 图片，默认请求 `public` 直链 |

## 14. 已知限制与后续演进

- **只读**：当前不提供文档上传、切片编辑、知识库管理等写工具；如需写入应另行设计权限与审批模型；
- **范围缓存**：解析出的全部知识库列表在每个 dsh 进程内只解析一次，运行期间新建的知识库需要重启/重载插件才能进入默认范围；
- **服务端会话副作用**：`ask` 会写入 WeKnora 会话历史，不适合要求完全无状态的调用场景；
- **答案非流式透传**：`ask` 在插件内完整缓冲 SSE 后一次性返回，长回答的首字延迟等于完整生成耗时；
- **dsh 兼容性**：dsh 仍在快速演进，工具定义契约变化时需要同步更新 `harness.ts` 与测试；
- **资源链接依赖部署配置**：`public` 直链需要 WeKnora 部署配置可访问的外链地址，否则只能回退到内部句柄。
