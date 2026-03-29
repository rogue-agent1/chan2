#!/usr/bin/env python3
"""Go-style channels."""
import threading, queue

class Channel:
    def __init__(self, capacity=0):
        self._queue = queue.Queue(maxsize=max(1, capacity))
        self._closed = False
        self._lock = threading.Lock()

    def send(self, value):
        if self._closed: raise ChannelClosed("send on closed channel")
        self._queue.put(value)

    def recv(self, timeout=None):
        if self._closed and self._queue.empty():
            raise ChannelClosed("recv on closed channel")
        try:
            return self._queue.get(timeout=timeout)
        except queue.Empty:
            if self._closed: raise ChannelClosed("recv on closed channel")
            raise TimeoutError("channel recv timeout")

    def close(self):
        with self._lock:
            self._closed = True

    @property
    def closed(self):
        return self._closed

    def __iter__(self):
        while True:
            try: yield self.recv(timeout=0.1)
            except (ChannelClosed, TimeoutError):
                if self._closed and self._queue.empty(): break

    def __len__(self):
        return self._queue.qsize()

class ChannelClosed(Exception):
    pass

def select(*channels, timeout=None):
    """Wait for first available message from any channel."""
    end = None
    if timeout is not None:
        import time
        end = time.monotonic() + timeout
    while True:
        for i, ch in enumerate(channels):
            try:
                val = ch.recv(timeout=0.01)
                return i, val
            except (TimeoutError, ChannelClosed):
                pass
        if end and __import__('time').monotonic() >= end:
            raise TimeoutError("select timeout")

if __name__ == "__main__":
    ch = Channel(5)
    ch.send(42)
    print(ch.recv())

def test():
    ch = Channel(5)
    ch.send(1); ch.send(2)
    assert ch.recv() == 1
    assert ch.recv() == 2
    assert len(ch) == 0
    # Close
    ch.close()
    assert ch.closed
    try: ch.send(3); assert False
    except ChannelClosed: pass
    # Iterator with threading
    ch2 = Channel(10)
    results = []
    def producer():
        for i in range(5): ch2.send(i)
        ch2.close()
    t = threading.Thread(target=producer)
    t.start()
    for val in ch2:
        results.append(val)
    t.join()
    assert results == [0, 1, 2, 3, 4]
    # Select
    a, b = Channel(5), Channel(5)
    b.send("from_b")
    idx, val = select(a, b, timeout=1)
    assert idx == 1 and val == "from_b"
    print("  chan2: ALL TESTS PASSED")
