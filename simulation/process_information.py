import os
import psutil


def get_memory_usage_info() -> str:
    """Get current memory usage information for debugging"""
    try:
        process = psutil.Process(os.getpid())
        memory_info = process.memory_info()
        memory_mb = memory_info.rss / 1024 / 1024
        return f"Memory usage: {memory_mb:.1f} MB"
    except Exception as e:
        return f"Memory monitoring error: {e}"
