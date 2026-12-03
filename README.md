# OpenAI Normalizer

一个 Go 编写的小型反向代理，延迟发送 OpenAI Compatible SSE 响应，避免上游空 assistant 保活帧让客户端过早进入回复状态。支持 Chat Completions、Responses 和 HTTP / SOCKS5 出站代理。

## 构建与运行

需要 Go 1.24 或更新版本。

```sh
go build -o openai-normalizer .
./openai-normalizer -upstream https://provider.example/v1
```

客户端将 API base URL 配置为 `http://127.0.0.1:8080`，请求 `/chat/completions` 将转发到 `https://provider.example/v1/chat/completions`。也可以将上游配置为域名根路径，并让客户端携带 `/v1`；两边的路径会拼接，请勿重复配置 `/v1`。

客户端照常提供 Authorization；代理不存储 API key。请求方法、请求体、查询参数及业务头由 Go 反向代理转发。不会自动添加转发头，不自动重试或跟随重定向。HTTP 逐跳头、Host 和传输分块按反代协议处理。

```sh
# HTTP 代理，HTTPS 上游使用 CONNECT
./openai-normalizer -upstream https://provider.example/v1 \
  -proxy http://127.0.0.1:7890

# SOCKS5，由代理解析上游域名
./openai-normalizer -upstream https://provider.example/v1 \
  -proxy socks5h://user:password@127.0.0.1:1080
```

支持 `http://`、`https://`、`socks5://`、`socks5h://`。`socks5` 本地解析域名，按顺序尝试解析出的地址；`socks5h` 由代理解析。SOCKS 默认端口为 1080。URL 凭据中的特殊字符需百分号编码。代理密码不写入日志。TLS 使用系统信任库并正常校验证书。

可使用 `NORMALIZER_UPSTREAM` 和 `NORMALIZER_PROXY` 环境变量；命令行参数优先。未指定代理时直连，不读取 `HTTP_PROXY` / `HTTPS_PROXY` / `ALL_PROXY`。

## 参数

| 参数 | 默认值 | 含义 |
| --- | --- | --- |
| `-listen` | `127.0.0.1:8080` | 监听地址 |
| `-upstream` | 环境变量 | 上游 API 前缀，必填 |
| `-proxy` | 环境变量或空 | 出站代理 URL |
| `-max-buffer-bytes` | `8388608` | 每请求原始缓存及解码后累计字节上限 |
| `-max-total-buffer-bytes` | `134217728` | 所有请求保留的原始缓存总预算 |
| `-max-wait` | `0s` | 等待有效输出的总时限，0 不限制 |

连接超时 30 秒、TLS 握手超时 10 秒、上游响应头超时 60 秒。流生成没有总超时。空保活不会重置 `-max-wait`。下游及中间网关的首字节超时需要覆盖等待时间。下游取消会取消上游读取。

## 响应规则

仅对路径以 `/chat/completions` 或 `/responses` 结尾、状态为 2xx、内容类型为 `text/event-stream` 的响应应用闸门。其他响应直接转发。

1. 收到上游响应后，暂存响应头和原始响应体。
2. 空 `content`、角色、ID、usage、生命周期事件、SSE 注释等继续缓存。
3. 正文、推理文本、拒绝文本、工具名称或参数、已支持的多模态输出载荷非空时，原样释放全部缓存，然后透传。空格与换行也算非空。
4. 出字前出现 `event: error`、有效顶层 `error` 或 Responses `response.failed` 时，丢弃该错误事件之前的全部缓存，从错误事件开始转发。上游 HTTP 状态保持不变，包括 HTTP 200 的流内错误。
5. `[DONE]`、Responses `response.completed` / `response.incomplete` 正常终止会释放空结果。Chat 在 EOF 时，所有已出现的 choice 都有非空 `finish_reason` 也视为正常结束；单独一个 choice 完成不会提前放行。
6. 放行前意外断连返回 502，超过等待时限返回 504，超过缓存限制返回 502。错误体为包含 `error.type: proxy_error` 和稳定 `error.code` 的 JSON。放行后所有流内业务错误照常透传；传输错误中止连接。

例如以下包始终缓存，直到后续有效输出、明确错误或正常终止：

```text
data: {"choices":[{"delta":{"content":"","role":"assistant"},"finish_reason":null,"index":0}],"created":1234567890,"id":"...","model":"...","object":"chat.completion.chunk"}
```

未知 JSON 字段和无法解析的完整 SSE 事件不触发放行；正常结束时仍原样转发。解析以完整 SSE 事件为单位，支持跨网络包、跨 UTF-8 字节、多行 data、LF 与 CRLF。事件必须以空行结束。

Chat 支持 `content`、`reasoning_content`、`reasoning`、`refusal`、`tool_calls`、旧版 `function_call` 和 audio 数据。Responses 支持文本、推理/摘要、拒绝、函数参数、音频增量以及完整 message / reasoning / function_call item。未知提供商私有字段将等待后续已知输出或完成事件。

压缩 SSE 支持 gzip 和 zlib 格式的 deflate，解压仅用于判断；正常释放保留原始压缩字节。丢弃压缩前缀后，错误及后续流改以解压内容返回，并移除失效的长度、编码和摘要头。其他 SSE 编码返回 502；非目标接口的编码不受此限制。代理不会自行添加 `Accept-Encoding`。

全局预算计算保留的原始响应字节，持续到缓存发送完毕或连接关闭；解析器的解码缓冲另受每请求上限限制。因此全局预算不是进程 RSS 的硬上限。放行后的流式转发遵守下游背压。

日志只包含启动配置（不含代理凭据）、闸门释放原因、等待时长、缓存大小和本地错误代码，不记录正文或鉴权头。SIGINT / SIGTERM 会停止接收新请求，最多等待现有请求 10 秒后关闭连接。

## 验证

按项目要求不添加单元测试。基础检查：

```sh
go build ./...
go vet ./...
```
