"""一组进程占用的内存（PSS）：python3 pss.py 进程号文件

vmia 的每个客体进程对应两个共用地址空间的宿主机进程，各自的 PSS 完全相同，只能算一次，
所以用 kcmp 去重。直接把 PSS 相加会多算一倍。
"""
import ctypes
import sys

SYS_KCMP, KCMP_VM = {"x86_64": 312, "aarch64": 272}[__import__("platform").machine()], 1
libc = ctypes.CDLL(None, use_errno=True)


def same_memory(a, b):
    result = libc.syscall(SYS_KCMP, a, b, KCMP_VM, 0, 0)
    if result < 0:
        raise OSError(ctypes.get_errno(), "kcmp")
    return result == 0


counted, total = [], 0
for pid in map(int, open(sys.argv[1]).read().split()):
    if any(same_memory(pid, other) for other in counted):
        continue
    counted.append(pid)
    with open(f"/proc/{pid}/smaps_rollup") as rollup:
        total += next(int(line.split()[1]) for line in rollup if line.startswith("Pss:"))
print(f"{total // 1024} MB in {len(counted)} address spaces")
