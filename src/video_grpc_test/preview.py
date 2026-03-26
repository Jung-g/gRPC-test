from __future__ import annotations

import tkinter as tk
from tkinter import ttk

import cv2
import numpy as np
from PIL import Image
from PIL import ImageTk


class PreviewWindow:
    def __init__(self, title: str) -> None:
        self.root = tk.Tk()
        self.root.title(title)
        self.root.geometry("760x640")
        self.root.minsize(520, 420)
        self.root.protocol("WM_DELETE_WINDOW", self.request_stop)

        self.stop_requested = False
        self.closed = False
        self._photo: ImageTk.PhotoImage | None = None

        container = ttk.Frame(self.root, padding=12)
        container.pack(fill="both", expand=True)

        self.video_label = ttk.Label(container)
        self.video_label.pack(fill="both", expand=True)

        self.status_var = tk.StringVar(value="Initializing webcam preview...")
        status_label = ttk.Label(
            container,
            textvariable=self.status_var,
            anchor="w",
            justify="left",
        )
        status_label.pack(fill="x", pady=(10, 10))

        stop_button = ttk.Button(
            container,
            text="Stop Streaming",
            command=self.request_stop,
        )
        stop_button.pack(anchor="e")

    def request_stop(self) -> None:
        self.stop_requested = True
        self.set_status("Stopping stream...")

    def set_status(self, text: str) -> None:
        if not self.closed:
            self.status_var.set(text)

    def update_frame(self, frame: np.ndarray, status_text: str) -> None:
        if self.closed:
            return

        rgb_frame = cv2.cvtColor(frame, cv2.COLOR_BGR2RGB)
        image = Image.fromarray(rgb_frame)
        image.thumbnail((720, 480))
        self._photo = ImageTk.PhotoImage(image=image)
        self.video_label.configure(image=self._photo)
        self.set_status(status_text)
        self.process_events()

    def process_events(self) -> None:
        if self.closed:
            return

        try:
            self.root.update_idletasks()
            self.root.update()
        except tk.TclError:
            self.closed = True
            self.stop_requested = True

    def close(self) -> None:
        if self.closed:
            return

        try:
            self.root.destroy()
        except tk.TclError:
            pass
        finally:
            self.closed = True
