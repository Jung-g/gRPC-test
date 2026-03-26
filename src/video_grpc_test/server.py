from __future__ import annotations

import argparse
import asyncio
from dataclasses import dataclass
from pathlib import Path
import re
import time

import cv2
import grpc
import numpy as np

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
    total_bytes: int = 0
    total_frames: int = 0
    last_sequence: int = 0
    latency_sum_ms: float = 0.0
    completed: bool = False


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
    def __init__(self, output_dir: Path, ack_every: int, codec: str, default_fps: float) -> None:
        self.output_dir = output_dir
        self.ack_every = max(1, ack_every)
        self.codec = codec
        self.default_fps = max(1.0, default_fps)

    def initialize_session(self, frame_msg: video_stream_pb2.VideoFrame, frame: np.ndarray) -> SessionState:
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

        return SessionState(
            session_id=frame_msg.session_id,
            source_name=frame_msg.source_name or "webcam",
            output_path=output_path,
            frames_dir=frames_dir,
            frame_size=(width, height),
            fps=fps,
            writer=writer,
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

    async def StreamVideo(self, request_iterator, context):
        state: SessionState | None = None

        try:
            async for frame_msg in request_iterator:
                frame = decode_frame(frame_msg.data)

                if state is None:
                    self.output_dir.mkdir(parents=True, exist_ok=True)
                    state = self.initialize_session(frame_msg=frame_msg, frame=frame)
                    print(
                        f"[server] started session={state.session_id} "
                        f"source={state.source_name} -> {state.output_path}"
                    )

                if state is None:
                    raise RuntimeError("Session initialization failed")

                self.persist_frame(state=state, sequence=frame_msg.sequence, frame=frame)

                state.total_bytes += len(frame_msg.data)
                state.total_frames += 1
                state.last_sequence = frame_msg.sequence
                latency_ms = max(0.0, time.time() * 1000 - frame_msg.captured_at_ms)
                state.latency_sum_ms += latency_ms
                avg_latency_ms = state.latency_sum_ms / state.total_frames

                should_ack = (frame_msg.sequence % self.ack_every == 0) or frame_msg.is_last
                if should_ack:
                    completed = frame_msg.is_last
                    if completed:
                        state.completed = True
                    yield video_stream_pb2.StreamStatus(
                        session_id=state.session_id,
                        received_sequence=frame_msg.sequence,
                        total_bytes=state.total_bytes,
                        server_time_ms=int(time.time() * 1000),
                        completed=completed,
                        message=(
                            "transfer complete"
                            if frame_msg.is_last
                            else "frame received"
                        ),
                        total_frames=state.total_frames,
                        latency_ms=latency_ms,
                        avg_latency_ms=avg_latency_ms,
                        output_path=str(state.output_path),
                    )

                if frame_msg.is_last:
                    print(
                        f"[server] completed session={state.session_id} "
                        f"frames={state.total_frames} "
                        f"bytes={state.total_bytes} "
                        f"saved={state.output_path}"
                    )

            if state is not None and not state.completed:
                avg_latency_ms = state.latency_sum_ms / max(1, state.total_frames)
                yield video_stream_pb2.StreamStatus(
                    session_id=state.session_id,
                    received_sequence=state.last_sequence,
                    total_bytes=state.total_bytes,
                    server_time_ms=int(time.time() * 1000),
                    completed=True,
                    message="stream closed by client",
                    total_frames=state.total_frames,
                    latency_ms=0.0,
                    avg_latency_ms=avg_latency_ms,
                    output_path=str(state.output_path),
                )
                print(
                    f"[server] closed session={state.session_id} "
                    f"frames={state.total_frames} saved={state.output_path}"
                )

        except asyncio.CancelledError:
            raise
        except Exception as exc:
            await context.abort(grpc.StatusCode.INTERNAL, str(exc))
        finally:
            if state is not None and state.writer is not None:
                state.writer.release()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="gRPC real-time webcam streaming test server"
    )
    parser.add_argument("--host", default="0.0.0.0", help="Host to bind")
    parser.add_argument("--port", type=int, default=50051, help="Port to bind")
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
        help="Send an acknowledgement every N frames",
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
    return parser.parse_args()


async def serve(args: argparse.Namespace) -> None:
    server = grpc.aio.server()
    service = VideoTransferService(
        output_dir=args.output_dir,
        ack_every=args.ack_every,
        codec=args.codec,
        default_fps=args.default_fps,
    )
    video_stream_pb2_grpc.add_VideoTransferServiceServicer_to_server(service, server)

    listen_addr = f"{args.host}:{args.port}"
    server.add_insecure_port(listen_addr)
    await server.start()
    print(f"[server] listening on {listen_addr}")
    print(f"[server] output dir: {args.output_dir.resolve()}")
    await server.wait_for_termination()


def main() -> None:
    args = parse_args()
    asyncio.run(serve(args))


if __name__ == "__main__":
    main()
