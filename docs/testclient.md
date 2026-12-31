# 测试程序构建与运行指南

`cmd/testclient` 是服务A 的端到端流程测试工具。它连接服务A（默认 `ws://127.0.0.1:8080/doubao/api/v3/speech-to-text/realtime`），按实时语音识别（Realtime）协议从创建会话开始，支持一次传入一个或多个音频，所有音频都成功转出文字后按正常流程关闭会话。

## 1. 前置条件

1. 服务A 已启动（见 `docs/server.md`），默认监听 `:8080`
2. 若测试 WebM/WAV/MP3/OGG 等非 PCM 音频，服务端需可用 ffmpeg（服务端配置 `websocket.ffmpeg`）
3. 测试音频文件：WAV（16-bit 单声道）、raw PCM（s16le 单声道）、WebM、MP3、OGG、M4A 等
4. 构建测试工具需要 Go 1.19 及以上

## 2. 构建

在项目根目录执行：

```bash
go build -o bin/testclient ./cmd/testclient
```

也可以不编译直接运行：

```bash
go run ./cmd/testclient -h
```

## 3. 测试的会话流程

1. 携带 `X-Api-Key`（`-identity`，默认 `test-client`）连接服务A；服务A 转发上游时替换为配置中的 `api_key`
2. 发送 `session.create`，等待 `session.created`
3. 逐包发送 `input_audio_buffer.append`
   - PCM：客户端按实时节奏发送（`-speed` 可调，每包 `-chunk-ms` 毫秒）
   - 非 PCM（WebM/WAV/MP3/OGG 等）：客户端直接发送文件原始字节，由服务A 用 ffmpeg 解码为 PCM16 并按实时节奏转发
4. 单音频：`manual` 分句模式且 `-manual-commit=true` 时，在 `session.close` 前发送 `input_audio_buffer.commit`
5. 多音频（同一会话内依次发送）：
   - 自动切换为 `manual` 分句模式
   - 每个音频发送完后发送 `input_audio_buffer.commit`，并等待该音频的 `conversation.item.input_audio_transcription.completed` 返回**非空文字**
   - 只有所有音频都成功转出文字后，才发送 `session.close`
   - 任一音频超时、结果为空或出错时立即中止：**不发送 `session.close`**，以非 0 状态退出
6. 发送 `session.close`，继续接收剩余结果直到收到 `session.closed`
7. 发送 WebSocket 正常关闭帧（code 1000）并退出

注意：同一会话内不能混用 `pcm` 与非 `pcm` 格式（工具会在连接前报错退出）。

## 4. 快速开始

```bash
# 1) 启动服务A（另开终端）
./bin/audio2text-server -config config.yaml

# 2) 默认：2 秒静音，pcm，VAD 分句，实时节奏
./bin/testclient

# 3) 单个音频（格式按扩展名自动推断）
./bin/testclient -audio demo_audio_to_word/test6.webm

# 4) 多个音频：同一会话内依次识别，全部成功出文字后才关闭会话
./bin/testclient -audio a.webm -audio b.wav
./bin/testclient a.webm b.wav c.mp3

# 5) 手动分句（单音频时发送 commit 后 close；多音频自动使用 manual 分段）
./bin/testclient -turn-detection manual -audio a.wav

# 6) 快速流程验证：不限速发送，1 秒静音
./bin/testclient -speed 0 -seconds 1
```

## 5. 参数说明

| 参数 | 默认值 | 说明 |
|---|---|---|
| `-url` | `ws://127.0.0.1:8080/doubao/api/v3/speech-to-text/realtime` | 服务A websocket 地址 |
| `-identity` | `test-client` | 客户端 `X-Api-Key` 身份串（服务A 日志中用于识别调用方） |
| `-audio` | 空（生成静音） | 音频文件路径，可重复指定多个；也支持写在命令末尾的位置参数 |
| `-format` | 按扩展名推断 | 强制指定所有音频格式（`webm`/`wav`/`mp3`/`ogg`/`pcm` 等） |
| `-rate` | `16000` | 采样率（范围 1~192000）：PCM 实际采样率 / 服务A 转码输出目标采样率 / 生成静音采样率 |
| `-seconds` | `2.0` | 未指定任何音频时生成的静音时长（秒，范围 (0, 300]） |
| `-model` | `seed-asr-realtime-2.5-261225` | 识别模型 |
| `-delay` | `high` | 延迟档位 `low` / `medium` / `high` |
| `-mode` | `transcribe` | 识别模式 `transcribe` / `smart` |
| `-turn-detection` | `vad` | 分句模式 `vad` / `manual`；多音频时自动切到 `manual` |
| `-silence-ms` | `800` | VAD 静音分句时长（毫秒） |
| `-manual-commit` | `true` | 单音频 `manual` 模式下，`session.close` 前是否发送 commit |
| `-chunk-ms` | `40` | PCM 每包时长（毫秒，范围 1~60000，建议 20~100）；非 PCM 由服务A 固定按 40ms PCM 帧转发 |
| `-speed` | `1.0` | PCM 发送速率倍率：`1`=实时，`0`=不限速（非 PCM 由服务A 控制节奏） |
| `-timeout` | `30s` | 握手及等待 `session.created` / 每个音频识别结果 / `session.closed` 的超时 |

查看帮助：

```bash
./bin/testclient -h
```

## 6. 输出与退出码

成功示例（多音频）：

```
===== 会话测试结果 =====
session_id: sess_20261231xxxxxxxx
inputs: 2
[1] a.webm (format=webm, bytes=74875, chunks=19)
    transcript: 第一段识别文本
[2] b.wav (format=wav, bytes=32044, chunks=8)
    transcript: 第二段识别文本
total_audio_bytes: 106919, total_chunks_sent: 27
total_transcripts: 2
elapsed: 9.532s
result: OK (all audios transcribed, then normal exit: session.create -> session.created -> audio -> commit/... -> session.close -> session.closed -> ws close 1000)
```

- 退出码 `0`：所有音频都成功识别出文字，且会话按正常流程关闭
- 退出码 `1`：任一阶段失败，日志会以 `TEST FAILED after ...: <原因>` 说明原因，例如：
  - 服务A 返回 `401`（缺少 `X-Api-Key`）、`404`（路径不匹配）
  - `session.create rejected: ...` / `session failed: ...`
  - `timeout waiting for transcription.completed for audio "xxx"`（某个音频未识别出结果）
  - `audio "xxx": transcription completed but text is empty`（识别结果为空）
  - `timeout waiting for session.closed`
  - `cannot mix pcm and non-pcm audio formats in one session`

## 7. 常见使用场景

```bash
# 指定其他服务地址与身份
./bin/testclient -url ws://192.168.1.10:8080/doubao/api/v3/speech-to-text/realtime -identity user-a -audio a.webm

# 长音频：适当增大等待超时
./bin/testclient -timeout 120s -audio long.mp3

# 指定模型/延迟/模式
./bin/testclient -model seed-asr-realtime-2.0 -delay medium -mode transcribe -audio a.wav

# 批量测试多个文件（每个音频各自在内部分段等待结果）
./bin/testclient -audio 1.webm -audio 2.webm -audio 3.webm
```

## 8. 排查建议

| 现象 | 原因 / 处理 |
|---|---|
| `dial ...: status=404` | `-url` 的路径与服务端 `websocket.path` 不一致 |
| `dial ...: status=401` | 未带 `X-Api-Key`？测试工具默认已带 `-identity`；若自定义客户端需自行携带 |
| `server error ... transcode_error` | 服务端 ffmpeg 不可用或音频无法解码；检查服务端 ffmpeg 配置与音频文件格式 |
| 等待识别结果超时 | 检查服务端日志、上游 `api_key`/网络；或增大 `-timeout` |
| `cannot mix pcm and non-pcm` | 多音频时全部用 PCM，或全部用压缩格式；不支持混用 |
| 识别文本为空 | 测试音频可能是静音或无有效语音；换用包含语音的音频文件 |
| 服务端日志无连接 | 确认服务A 已启动并监听配置端口（默认 8080） |
