from __future__ import annotations

import argparse
import asyncio
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
import re
from threading import Lock
import time
from typing import Any

import cv2
from fastapi import FastAPI
from fastapi import HTTPException
import grpc
import numpy as np
import uvicorn

from video_grpc_test.generated import video_stream_pb2
from video_grpc_test.generated import video_stream_pb2_grpc


@dataclass(slots=True)
class SessionState:
    session_id: str
    source_name: str
    output_path: Path
    frames_dir: Path | None
    frame_size: tuple[int, int]
    fps: float
    writer: cv2.VideoWriter | None
    started_at_ms: int
    updated_at_ms: int
    total_bytes: int = 0
    total_frames: int = 0
    last_sequence: int = 0
    latency_sum_ms: float = 0.0
    completed: bool = False
    final_message: str = "receiving"

    @property
    def avg_latency_ms(self) -> float:
        return self.latency_sum_ms / self.total_frames if self.total_frames else 0.0

    def to_summary(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "source_name": self.source_name,
            "output_path": str(self.output_path),
            "frame_size": {
                "width": self.frame_size[0],
                "height": self.frame_size[1],
            },
            "fps": self.fps,
            "total_bytes": self.total_bytes,
            "total_frames": self.total_frames,
            "last_sequence": self.last_sequence,
            "avg_latency_ms": round(self.avg_latency_ms, 2),
            "completed": self.completed,
            "final_message": self.final_message,
            "started_at_ms": self.started_at_ms,
            "updated_at_ms": self.updated_at_ms,
        }


class SessionRegistry:
    def __init__(self) -> None:
        self._sessions: dict[str, dict[str, Any]] = {}
        self._lock = Lock()

    def upsert(self, state: SessionState) -> None:
        with self._lock:
            self._sessions[state.session_id] = state.to_summary()

    def list_sessions(self) -> list[dict[str, Any]]:
        with self._lock:
            sessions = list(self._sessions.values())
        sessions.sort(key=lambda item: item["updated_at_ms"], reverse=True)
        return sessions

    def get_session(self, session_id: str) -> dict[str, Any] | None:
        with self._lock:
            session = self._sessions.get(session_id)
        return dict(session) if session is not None else None

    def session_count(self) -> int:
        with self._lock:
            return len(self._sessions)

    def active_session_count(self) -> int:
        with self._lock:
            return sum(1 for item in self._sessions.values() if not item["completed"])


def sanitize_name(value: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", value).strip("._")
    return cleaned or "stream"


def decode_frame(encoded: bytes) -> np.ndarray:
    buffer = np.frombuffer(encoded, dtype=np.uint8)
    frame = cv2.imdecode(buffer, cv2.IMREAD_COLOR)
    if frame is None:
        raise RuntimeError("Failed to decode JPEG frame")
    return frame


def open_video_writer(
    output_path: Path,
    codec: str,
    fps: float,
    frame_size: tuple[int, int],
) -> cv2.VideoWriter | None:
    writer = cv2.VideoWriter(
        str(output_path),
        cv2.VideoWriter_fourcc(*codec),
        fps,
        frame_size,
    )
    if writer.isOpened():
        return writer

    writer.release()
    return None


class VideoTransferService(video_stream_pb2_grpc.VideoTransferServiceServicer):
    def __init__(
        self,
        output_dir: Path,
        ack_every: int,
        codec: str,
        default_fps: float,
        registry: SessionRegistry,
    ) -> None:
        self.output_dir = output_dir
        self.ack_every = max(1, ack_every)
        self.codec = codec
        self.default_fps = max(1.0, default_fps)
        self.registry = registry

    def initialize_session(
        self,
        frame_msg: video_stream_pb2.VideoFrame,
        frame: np.ndarray,
    ) -> SessionState:
        safe_session = sanitize_name(frame_msg.session_id)
        safe_source = sanitize_name(frame_msg.source_name or "webcam")
        stem = f"{safe_session}_{safe_source}"
        output_path = self.output_dir / f"{stem}.avi"
        fps = frame_msg.fps if frame_msg.fps > 0 else self.default_fps
        height, width = frame.shape[:2]
        writer = open_video_writer(
            output_path=output_path,
            codec=self.codec,
            fps=fps,
            frame_size=(width, height),
        )

        frames_dir: Path | None = None
        if writer is None:
            frames_dir = self.output_dir / f"{stem}_frames"
            frames_dir.mkdir(parents=True, exist_ok=True)
            output_path = frames_dir

        now_ms = int(time.time() * 1000)
        return SessionState(
            session_id=frame_msg.session_id,
            source_name=frame_msg.source_name or "webcam",
            output_path=output_path,
            frames_dir=frames_dir,
            frame_size=(width, height),
            fps=fps,
            writer=writer,
            started_at_ms=now_ms,
            updated_at_ms=now_ms,
        )

    def persist_frame(self, state: SessionState, sequence: int, frame: np.ndarray) -> None:
        expected_width, expected_height = state.frame_size
        if frame.shape[1] != expected_width or frame.shape[0] != expected_height:
            frame = cv2.resize(frame, (expected_width, expected_height))

        if state.writer is not None:
            state.writer.write(frame)
            return

        if state.frames_dir is None:
            raise RuntimeError("No output location configured for received frames")

        image_path = state.frames_dir / f"frame_{sequence:06d}.jpg"
        ok = cv2.imwrite(str(image_path), frame)
        if not ok:
            raise RuntimeError(f"Failed to write frame image: {image_path}")

    def record_progress(self, state: SessionState, latency_ms: float, message: str) -> None:
        state.updated_at_ms = int(time.time() * 1000)
        state.latency_sum_ms += latency_ms
        state.final_message = message
        self.registry.upsert(state)

    def finalize(self, state: SessionState, message: str) -> None:
        state.completed = True
        state.updated_at_ms = int(time.time() * 1000)
        state.final_message = message
        self.registry.upsert(state)

    async def StreamVideo(self, request_iterator, context):
        state: SessionState | None = None

        try:
            async for frame_msg in request_iterator:
                frame = decode_frame(frame_msg.data)

                if state is None:
                    self.output_dir.mkdir(parents=True, exist_ok=True)
                    state = self.initialize_session(frame_msg=frame_msg, frame=frame)
                    self.registry.upsert(state)
                    print(
                        f"[grpc] started session={state.session_id} "
                        f"source={state.source_name} -> {state.output_path}"
                    )

                self.persist_frame(state=state, sequence=frame_msg.sequence, frame=frame)

                state.total_bytes += len(frame_msg.data)
                state.total_frames += 1
                state.last_sequence = frame_msg.sequence
                latency_ms = max(0.0, time.time() * 1000 - frame_msg.captured_at_ms)
                progress_message = (
                    "transfer complete" if frame_msg.is_last else "frame received"
                )
                self.record_progress(state=state, latency_ms=latency_ms, message=progress_message)

                should_ack = (frame_msg.sequence % self.ack_every == 0) or frame_msg.is_last
                if should_ack:
                    if frame_msg.is_last:
                        self.finalize(state=state, message="transfer complete")

                    yield video_stream_pb2.StreamStatus(
                        session_id=state.session_id,
                        received_sequence=frame_msg.sequence,
                        total_bytes=state.total_bytes,
                        server_time_ms=int(time.time() * 1000),
                        completed=frame_msg.is_last,
                        message=progress_message,
                        total_frames=state.total_frames,
                        latency_ms=latency_ms,
                        avg_latency_ms=state.avg_latency_ms,
                        output_path=str(state.output_path),
                    )

                if frame_msg.is_last:
                    print(
                        f"[grpc] completed session={state.session_id} "
                        f"frames={state.total_frames} "
                        f"bytes={state.total_bytes} "
                        f"saved={state.output_path}"
                    )

            if state is not None and not state.completed:
                self.finalize(state=state, message="stream closed by client")
                yield video_stream_pb2.StreamStatus(
                    session_id=state.session_id,
                    received_sequence=state.last_sequence,
                    total_bytes=state.total_bytes,
                    server_time_ms=int(time.time() * 1000),
                    completed=True,
                    message="stream closed by client",
                    total_frames=state.total_frames,
                    latency_ms=0.0,
                    avg_latency_ms=state.avg_latency_ms,
                    output_path=str(state.output_path),
                )
                print(
                    f"[grpc] closed session={state.session_id} "
                    f"frames={state.total_frames} saved={state.output_path}"
                )

        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if state is not None:
                self.finalize(state=state, message=f"error: {exc}")
            await context.abort(grpc.StatusCode.INTERNAL, str(exc))
        finally:
            if state is not None and state.writer is not None:
                state.writer.release()


def build_grpc_server(
    args: argparse.Namespace,
    registry: SessionRegistry,
) -> tuple[grpc.aio.Server, str]:
    server = grpc.aio.server()
    service = VideoTransferService(
        output_dir=args.output_dir,
        ack_every=args.ack_every,
        codec=args.codec,
        default_fps=args.default_fps,
        registry=registry,
    )
    video_stream_pb2_grpc.add_VideoTransferServiceServicer_to_server(service, server)

    listen_addr = f"{args.host}:{args.port}"
    server.add_insecure_port(listen_addr)
    return server, listen_addr


def create_app(args: argparse.Namespace) -> FastAPI:
    registry = SessionRegistry()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        grpc_server, grpc_listen_addr = build_grpc_server(args=args, registry=registry)
        app.state.grpc_server = grpc_server
        app.state.grpc_listen_addr = grpc_listen_addr
        app.state.registry = registry
        app.state.output_dir = str(args.output_dir.resolve())

        await grpc_server.start()
        print(f"[http] listening on {args.http_host}:{args.http_port}")
        print(f"[grpc] listening on {grpc_listen_addr}")
        print(f"[grpc] output dir: {args.output_dir.resolve()}")
        try:
            yield
        finally:
            await grpc_server.stop(grace=3)
            await grpc_server.wait_for_termination(timeout=3)

    app = FastAPI(
        title="Video gRPC Receiver",
        version="0.1.0",
        lifespan=lifespan,
    )

    @app.get("/")
    async def root() -> dict[str, Any]:
        return {
            "service": "video-grpc-receiver",
            "grpc_listen_addr": app.state.grpc_listen_addr,
            "health_url": "/health",
            "sessions_url": "/sessions",
        }

    @app.get("/health")
    async def health() -> dict[str, Any]:
        return {
            "status": "ok",
            "grpc_listen_addr": app.state.grpc_listen_addr,
            "output_dir": app.state.output_dir,
            "session_count": registry.session_count(),
            "active_session_count": registry.active_session_count(),
        }

    @app.get("/sessions")
    async def list_sessions() -> dict[str, Any]:
        return {"items": registry.list_sessions()}

    @app.get("/sessions/{session_id}")
    async def get_session(session_id: str) -> dict[str, Any]:
        session = registry.get_session(session_id)
        if session is None:
            raise HTTPException(status_code=404, detail="Session not found")
        return session

    return app


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="FastAPI host process with a background gRPC webcam receiver"
    )
    parser.add_argument("--host", default="0.0.0.0", help="Host to bind the gRPC server")
    parser.add_argument("--port", type=int, default=50051, help="Port to bind the gRPC server")
    parser.add_argument(
        "--http-host",
        default="0.0.0.0",
        help="Host to bind the FastAPI HTTP server",
    )
    parser.add_argument(
        "--http-port",
        type=int,
        default=8000,
        help="Port to bind the FastAPI HTTP server",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("received"),
        help="Directory where received video files are saved",
    )
    parser.add_argument(
        "--ack-every",
        type=int,
        default=5,
        help="Send a gRPC acknowledgement every N frames",
    )
    parser.add_argument(
        "--codec",
        default="MJPG",
        help="OpenCV fourcc codec used for AVI recording",
    )
    parser.add_argument(
        "--default-fps",
        type=float,
        default=15.0,
        help="Fallback fps when the client does not provide one",
    )
    parser.add_argument(
        "--log-level",
        default="info",
        choices=["critical", "error", "warning", "info", "debug", "trace"],
        help="uvicorn log level",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    app = create_app(args)
    uvicorn.run(
        app,
        host=args.http_host,
        port=args.http_port,
        log_level=args.log_level,
    )


if __name__ == "__main__":
    main()
