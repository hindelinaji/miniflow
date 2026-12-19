"""Streaming consumer lifecycle helpers."""


class ConsumerLifecycle:
    def __init__(self, stop_event=None):
        import threading
        self.stop_event = stop_event or threading.Event()

    def stop(self):
        self.stop_event.set()

    def is_stopping(self):
        return self.stop_event.is_set()
