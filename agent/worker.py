"""Load generators, run as child processes so they never block the server's event loop.

  worker.py cpu <seconds>                     fixed work units; reports throughput and stalls
  worker.py mem <total_mb> <step_mb> <pause_ms> <hold_s>   allocate + touch pages; reports per-step latency
  worker.py unit <n>                          run n work units and exit (stands in for a short tool call)
"""
import json, os, resource, sys, time


def unit():
    x = 1
    for i in range(20000):
        x = (x * 1103515245 + i) & 0xFFFFFFFF
    return x


def emit(**kw):
    print(json.dumps({"t": time.time(), **kw}), flush=True)


def cpu(seconds):
    end, bucket = time.time() + seconds, 0.5
    while time.time() < end:
        start = last = time.time()
        c0, n, worst = time.process_time(), 0, 0.0
        while last - start < bucket:
            unit()
            now = time.time()
            worst, last, n = max(worst, now - last), now, n + 1
        emit(kind="cpu", pid=os.getpid(), units=n, wall=last - start, cpu=time.process_time() - c0, worst_ms=worst * 1000)


def mem(total, step, pause, hold):
    import numpy as np
    held, got = [], 0
    while got < total:
        t = time.perf_counter()
        a = np.empty(step << 20, dtype=np.uint8)
        a[::4096] = 1
        held.append(a)
        got += step
        emit(kind="mem", mb=got, step_ms=(time.perf_counter() - t) * 1000)
        time.sleep(pause / 1000)
    t = time.perf_counter()
    for a in held:
        a[::4096] += 1
    emit(kind="mem_retouch", mb=got, ms=(time.perf_counter() - t) * 1000)
    time.sleep(hold)
    emit(kind="mem_done", mb=got)


if __name__ == "__main__":
    # Prefer killing load over the server that holds every chat of this user.
    if os.environ.get("PROTECT", "1") == "1":
        with open("/proc/self/oom_score_adj", "w") as f:
            f.write("1000")
    if os.environ.get("NICE"):
        os.nice(int(os.environ["NICE"]))
    if os.environ.get("LIMIT_MB"):  # fail this task alone instead of exhausting the whole microVM
        resource.setrlimit(resource.RLIMIT_AS, (int(os.environ["LIMIT_MB"]) << 20,) * 2)
    mode, args = sys.argv[1], [float(a) for a in sys.argv[2:]]
    if mode == "cpu":
        cpu(args[0])
    elif mode == "mem":
        mem(int(args[0]), int(args[1]), args[2], args[3])
    else:
        t = time.perf_counter()
        for _ in range(int(args[0])):
            unit()
        emit(kind="unit", ms=(time.perf_counter() - t) * 1000)
