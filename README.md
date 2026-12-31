# audio2text_realtime

实时语音识别

服务A：一个 websocket 中转服务，把客户端连接到火山引擎实时语音识别（websocket）。

## 工作方式

```
客户端 ──(ws, X-Api-Key: 自定义身份串)──▶ 服务A ──(ws, X-Api-Key: 配置中的 api_key)──▶ 火山引擎实时语音识别
```

- 客户端必须携带 `X-Api-Key: <自定义身份字符串>`，用于识别调用方身份（缺失返回 `401`）。
- 服务A 连接上游时，自动把 `X-Api-Key` 替换为配置文件中的 `doubao.realtime.api_key`。
- 其他请求头（如 `X-Api-Resource-Id`、`X-Api-App-Key` 等）、查询参数、子协议（`Sec-WebSocket-Protocol`）、以及双向消息（二进制音频帧 / 文本 JSON 帧）全部透传。
- 上游地址的路径取自配置的 `ws_url`，客户端连接路径随意；客户端 URL 上的查询参数会追加到上游 URL 的查询参数后。
- 上游握手失败（如 401）时，状态码、响应体和响应头（如 `X-Tt-Logid`）会原样返回给客户端。
- **音频转码（代理逻辑的一部分）**：客户端 `session.create` 中 `format.type` 为 `pcm` 时完全透传；为其他格式（`webm`/`wav`/`mp3`/`ogg`/`m4a` 等）时，服务A 会启动 `ffmpeg` 把客户端 `input_audio_buffer.append` 中的音频解码为 PCM16 单声道（目标采样率为 `session.create` 中的 `rate`），将 `session.create` 改写为 `pcm` 后发给上游，并把解码后的 PCM 按 40ms 一帧、实时节奏发送给上游。客户端只需原样发送音频文件字节。

## 配置

配置文件默认 `config.yaml`（见 `config.example.yaml`）：

```yaml
server:
  listen: ":8080"
  ffmpeg: "ffmpeg"   # 客户端上传非 PCM 音频时用于转码，默认 "ffmpeg"

doubao:
  realtime:
    ws_url: "wss://openspeech.bytedance.com/api/v3/speech-to-text/realtime"
    api_key: "your-volcengine-api-key"
```

## 运行

```bash
go run ./cmd/server -config config.yaml
# 或编译
go build -o bin/server ./cmd/server
./bin/server -config config.yaml
```

## 运行测试

```bash
go test ./...
```

测试使用本地模拟的上游 websocket 服务，验证了 `X-Api-Key` 替换、请求头/查询参数/子协议透传、双向消息转发以及关闭与错误传播。

## 客户端示例

客户端连接服务A时传入自己的 `X-Api-Key` 和火山引擎需要的其他参数/请求头，例如：

```go
header := http.Header{}
header.Set("X-Api-Key", "my-user-id")                 // 自定义身份串
header.Set("X-Api-Resource-Id", "volc.bigasr.sauc.duration")

conn, _, err := websocket.DefaultDialer.Dial(
    "ws://127.0.0.1:8080/?model=bigmodel&sample_rate=16000",
    header,
)
```

之后按照火山引擎实时语音识别的协议发送音频事件、接收识别结果即可。

## 流程测试工具

`cmd/testclient` 连接服务A（默认 `ws://127.0.0.1:8080/`），按实时语音识别协议从创建会话开始，执行**正常退出流程**：

1. 携带 `X-Api-Key`（自定义身份串）连接服务A，服务A 转发上游时替换为配置中的 `api_key`
2. 发送 `session.create`，等待 `session.created`
3. 发送 `input_audio_buffer.append`：PCM 格式由客户端按实时节奏发送；非 PCM 格式（如 WebM）直接发送原始文件字节，由服务A 用 ffmpeg 解码为 PCM16 并按实时节奏转发
4. `manual` 手动分句模式下，在 `session.close` 前发送 `input_audio_buffer.commit`（非 PCM 转码会话中，代理会先排空已解码 PCM 再转发 commit；仅支持在音频末尾提交一次）
5. 发送 `session.close`，停止上传并继续接收识别结果，直到收到 `session.closed`
6. 收到 `session.closed` 后发送 WebSocket 正常关闭帧（code 1000）并退出

任何阶段出错、收到 `session.failed`、超时未收到 `session.closed` 或连接异常断开，都会以非 0 状态码退出。

先启动服务A，再运行测试工具：

```bash
go run ./cmd/server -config config.yaml

# 默认：2 秒静音、VAD 分句、实时节奏
go run ./cmd/testclient

# 用真实语音测试识别结果：支持 WebM/WAV/MP3/OGG/PCM 等
# 客户端直接发送原始文件字节，非 PCM 格式由服务A 用 ffmpeg 转码为 PCM16
go run ./cmd/testclient -audio speech.wav
go run ./cmd/testclient -audio test6.webm

# 手动分句（发送 commit 后 close）
go run ./cmd/testclient -turn-detection manual

# 不限速发送（适合快速验证流程）
go run ./cmd/testclient -speed 0 -seconds 1
```

常用参数：

| 参数 | 默认值 | 说明 |
|---|---|---|
| `-url` | `ws://127.0.0.1:8080/` | 服务A 地址 |
| `-identity` | `test-client` | 客户端 `X-Api-Key` 身份串 |
| `-audio` | 空（生成静音） | 音频文件：WebM/WAV/MP3/OGG/M4A/PCM 等，非 PCM 由服务A 转码 |
| `-format` | 按扩展名推断 | 音频格式（`webm`/`wav`/`mp3`/`ogg`/`pcm` 等） |
| `-seconds` | `2.0` | 未指定音频时生成的静音时长 |
| `-rate` | `16000` | 采样率（PCM 实际采样率 / 服务A 转码目标采样率） |
| `-model` | `seed-asr-realtime-2.5-261225` | 识别模型 |
| `-delay` | `high` | 延迟档位 `low`/`medium`/`high` |
| `-mode` | `transcribe` | 识别模式 `transcribe`/`smart` |
| `-turn-detection` | `vad` | 分句模式 `vad`/`manual` |
| `-silence-ms` | `800` | VAD 静音分句时长 |
| `-manual-commit` | `true` | `manual` 模式下关闭前是否发送 `commit` |
| `-chunk-ms` | `40` | PCM 每包音频时长（建议 20~100）；非 PCM 由服务A 按 40ms 帧转发 |
| `-speed` | `1.0` | PCM 发送速率倍率，`1`=实时，`0`=不限速（非 PCM 由服务A 控制节奏） |
| `-timeout` | `30s` | 握手及等待 `session.created`/`session.closed` 的超时 |
