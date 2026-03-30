#CODEX로 개발된 코드입니다.

# FastAPI + gRPC Webcam Streaming Test

`uv` virtual environment based Python sample for testing real-time webcam transfer between client and server over gRPC, with FastAPI hosting the server process.

## What it does

- The client captures frames from your laptop webcam.
- Each frame is JPEG-encoded and streamed to the server over gRPC.
- The FastAPI server process starts a background gRPC receiver, decodes the frames, measures transfer latency, and saves the session into `received/`.
- The FastAPI HTTP endpoints expose health and recent session metadata.
- The client opens a local preview window so you can check your own camera feed and stop with a button.
- If video writer initialization fails, the server falls back to saving JPG frames.

## Quick start

```powershell
uv venv .venv
uv sync
uv run proto-gen
uv run video-server --host 0.0.0.0 --port 50051 --http-host 0.0.0.0 --http-port 8000
uv run video-client --camera-index 0 --server localhost:50051 --fps 15 --width 640 --height 480

# 360p 60fps streaming
uv run video-client --camera-index 0 --server localhost:50051 --fps 60 --width 640 --height 360
```

Stop the client with `Ctrl+C`, or use `--duration-sec` for a fixed-length run.

## Webcam test options

```powershell
uv run video-client --camera-index 0 --fps 20 --width 1280 --height 720 --jpeg-quality 85
uv run video-client --camera-index 1 --server 192.168.0.10:50051 --duration-sec 10
uv run video-server --host 0.0.0.0 --port 50051 --http-port 8000 --output-dir .\received --ack-every 5 --codec MJPG
uv run video-client --camera-index 0 --server localhost:50051 --no-ui
```

## HTTP endpoints

- `GET /health` returns FastAPI process health and the active gRPC listen address.
- `GET /sessions` returns recent gRPC receive session summaries.
- `GET /sessions/{session_id}` returns one receive session.

## Synthetic validation mode

If you want to validate the transport path without opening a real webcam:

```powershell
uv run video-client --synthetic --duration-sec 5 --fps 10 --width 640 --height 480
```

## Notes

- Generated protobuf files are placed under `src/video_grpc_test/generated/`.
- The gRPC receiver listens on port `50051` by default, while FastAPI HTTP listens on port `8000`.
- The FastAPI health check is available at `http://<server-ip>:8000/health`.
- The recent session list is available at `http://<server-ip>:8000/sessions`.
- The server stores recordings under `received/` as `.avi` by default.
- ACK logs include per-frame latency and rolling average latency so you can judge real-time behavior quickly.
- The client preview window includes a `Stop Streaming` button and closing the window also ends the stream.
