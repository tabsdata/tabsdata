#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import os
import sys

PR_SET_DUMPABLE = 4


# Every explorer process runs as one user, so on Linux a call could otherwise
# read another explorer process's /proc/<pid>/environ, mem and fd, and the
# service token or another call's secrets with them. A process that is not
# dumpable keeps them from every process without CAP_SYS_PTRACE, which the
# explorer's containers drop. Starting a program resets the flag, so the
# service and each worker set it themselves.
def hide_from_other_processes() -> None:
    if sys.platform != "linux":
        return
    import ctypes

    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(PR_SET_DUMPABLE, 0, 0, 0, 0) != 0:
        number = ctypes.get_errno()
        raise OSError(number, f"prctl(PR_SET_DUMPABLE): {os.strerror(number)}")
