from __future__ import annotations

import argparse
import asyncio
import math
import time
from uuid import uuid4

import cv2
import grpc
import numpy as np

from video_grpc_test.generated import video_stream_pb2
from video_grpc_test.generated import video_stream_pb2_grpc
from video_grpc_test.preview import PreviewWindow


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="gRPC real-time webcam streaming test client"
    )
    parser.add_argument(
        "--camera-index",
        type=int,
        default=0,
        help="Webcam index to open",
    )
    parser.add_argument(
        "--server",
        default="localhost:50051",
        help="Target gRPC server address",
    )
    parser.add_argument(
        "--width",
        type=int,
        default=640,
        help="Requested capture width",
    )
    parser.add_argument(
        "--height",
        type=int,
        default=480,
        help="Requested capture height",
    )
    parser.add_argument(
        "--fps",
        type=float,
        default=15.0,
        help="Target frames per second",
    )
    parser.add_argument(
        "--jpeg-quality",
        type=int,
        default=85,
        help="JPEG encoding quality from 0 to 100",
    )
    parser.add_argument(
        "--duration-sec",
        type=float,
        default=0.0,
        help="Optional capture duration in seconds, 0 means run until Ctrl+C",
    )
    parser.add_argument(
        "--synthetic",
        action="store_true",
        help="Send synthetic frames instead of opening a real webcam",
    )
    parser.add_argument(
        "--session-id",
        default=None,
        help="Optional session identifier",
    )
    parser.add_argument(
        "--source-name",
        default=None,
        help="Optional source label recorded by the server",
    )
    parser.add_argument(
        "--no-ui",
        action="store_true",
        help="Disable the local preview window",
    )
    return parser.parse_args()


def open_camera(camera_index: int, width: int, height: int, fps: float) -> cv2.VideoCapture:
    capture = cv2.VideoCapture(camera_index, cv2.CAP_DSHOW)
    if not capture.isOpened():
        capture.release()
        capture = cv2.VideoCapture(camera_index)

    if not capture.isOpened():
        raise RuntimeError(f"Unable to open webcam index {camera_index}")

    capture.set(cv2.CAP_PROP_FRAME_WIDTH, width)
    capture.set(cv2.CAP_PROP_FRAME_HEIGHT, height)
    capture.set(cv2.CAP_PROP_FPS, fps)
    return capture


def encode_jpeg(frame: np.ndarray, quality: int) -> bytes:
    ok, encoded = cv2.imencode(
        ".jpg",
        frame,
        [int(cv2.IMWRITE_JPEG_QUALITY), quality],
    )
    if not ok:
        raise RuntimeError("Failed to JPEG-encode frame")
    return encoded.tobytes()


def build_synthetic_frame(
    width: int,
    height: int,
    sequence: int,
    started_at: float,
) -> np.ndarray:
    frame = np.zeros((height, width, 3), dtype=np.uint8)
    frame[:, :] = (20, 24, 28)

    rect_w = max(80, width // 5)
    rect_h = max(60, height // 5)
    x = (sequence * 9) % max(1, width - rect_w)
    y = (sequence * 5) % max(1, height - rect_h)
    cv2.rectangle(frame, (x, y), (x + rect_w, y + rect_h), (40, 190, 255), -1)

    elapsed = time.perf_counter() - started_at
    cv2.putText(
        frame,
        "grpc webcam synthetic feed",
        (20, 40),
        cv2.FONT_HERSHEY_SIMPLEX,
        0.8,
        (255, 255, 255),
        2,
    )
    cv2.putText(
        frame,
        f"seq={sequence}",
        (20, 85),
        cv2.FONT_HERSHEY_SIMPLEX,
        0.8,
        (160, 255, 160),
        2,
    )
    cv2.putText(
        frame,
        f"elapsed={elapsed:.2f}s",
        (20, 130),
        cv2.FONT_HERSHEY_SIMPLEX,
        0.8,
        (160, 220, 255),
        2,
    )
    return frame


def resolve_source_name(args: argparse.Namespace) -> str:
    return args.source_name or (
        "synthetic"
        if args.synthetic
        else f"webcam{args.camera_index}"
    )


def create_preview(args: argparse.Namespace, session_id: str) -> PreviewWindow | None:
    if args.no_ui:
        return None

    try:
        return PreviewWindow(
            title=f"gRPC Webcam Client - {resolve_source_name(args)} ({session_id})"
        )
    except Exception as exc:
        print(f"[client] preview UI unavailable, continuing headless: {exc}")
        return None


async def frame_stream(
    args: argparse.Namespace,
    session_id: str,
    preview: PreviewWindow | None,
    shared_status: dict[str, str],
):
    sequence = 0
    started_at = time.perf_counter()
    frame_interval = 1.0 / max(args.fps, 0.1)
    max_frames = 0
    if args.duration_sec > 0:
        max_frames = max(1, math.ceil(args.duration_sec * args.fps))

    source_name = resolve_source_name(args)
    capture: cv2.VideoCapture | None = None

    try:
        if not args.synthetic:
            capture = await asyncio.to_thread(
                open_camera,
                args.camera_index,
                args.width,
                args.height,
                args.fps,
            )

        next_tick = time.perf_counter()
        while True:
            sequence += 1

            if args.synthetic:
                frame = build_synthetic_frame(
                    width=args.width,
                    height=args.height,
                    sequence=sequence,
                    started_at=started_at,
                )
            else:
                if capture is None:
                    raise RuntimeError("Webcam capture is not initialized")
                ok, frame = await asyncio.to_thread(capture.read)
                if not ok or frame is None:
                    raise RuntimeError("Failed to capture frame from webcam")

            if preview is not None:
                preview.update_frame(frame, shared_status["text"])

            captured_at_ms = int(time.time() * 1000)
            frame_height, frame_width = frame.shape[:2]
            payload = await asyncio.to_thread(
                encode_jpeg,
                frame,
                max(0, min(args.jpeg_quality, 100)),
            )
            stop_requested = preview.stop_requested if preview is not None else False
            is_last = (max_frames > 0 and sequence >= max_frames) or stop_requested

            yield video_stream_pb2.VideoFrame(
                session_id=session_id,
                source_name=source_name,
                sequence=sequence,
                captured_at_ms=captured_at_ms,
                data=payload,
                is_last=is_last,
                width=frame_width,
                height=frame_height,
                encoding="jpeg",
                fps=args.fps,
            )

            if is_last:
                break

            next_tick += frame_interval
            delay = next_tick - time.perf_counter()
            if delay > 0:
                await asyncio.sleep(delay)
            else:
                next_tick = time.perf_counter()
    finally:
        if capture is not None:
            await asyncio.to_thread(capture.release)


async def run_client(args: argparse.Namespace) -> None:
    session_id = args.session_id or uuid4().hex[:12]
    preview = create_preview(args=args, session_id=session_id)
    shared_status = {
        "text": (
            f"session={session_id} "
            f"source={resolve_source_name(args)} "
            f"waiting for server ack..."
        )
    }

    try:
        async with grpc.aio.insecure_channel(args.server) as channel:
            stub = video_stream_pb2_grpc.VideoTransferServiceStub(channel)
            started_at = time.perf_counter()
            async for status in stub.StreamVideo(
                frame_stream(
                    args=args,
                    session_id=session_id,
                    preview=preview,
                    shared_status=shared_status,
                )
            ):
                elapsed_ms = (time.perf_counter() - started_at) * 1000
                shared_status["text"] = (
                    f"session={status.session_id} "
                    f"seq={status.received_sequence} "
                    f"frames={status.total_frames} "
                    f"latency={status.latency_ms:.1f} ms "
                    f"avg={status.avg_latency_ms:.1f} ms"
                )
                if preview is not None:
                    preview.set_status(shared_status["text"])
                    preview.process_events()
                print(
                    "[client] ack "
                    f"session={status.session_id} "
                    f"seq={status.received_sequence} "
                    f"frames={status.total_frames} "
                    f"bytes={status.total_bytes} "
                    f"latency_ms={status.latency_ms:.1f} "
                    f"avg_latency_ms={status.avg_latency_ms:.1f} "
                    f"completed={status.completed} "
                    f"elapsed_ms={elapsed_ms:.1f}"
                )
    finally:
        if preview is not None:
            preview.close()

    print(
        f"[client] finished session={session_id} "
        f"source={resolve_source_name(args)}"
    )


def main() -> None:
    args = parse_args()
    asyncio.run(run_client(args))


if __name__ == "__main__":
    main()
