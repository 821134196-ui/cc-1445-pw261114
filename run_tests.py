#!/usr/bin/env python3 -I
"""测试入口:以隔离模式运行全部单元测试。

用法: python3 -I run_tests.py [-v]
"""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

if __name__ == "__main__":
    loader = unittest.TestLoader()
    suite = loader.discover(start_dir=os.path.join(
        os.path.dirname(os.path.abspath(__file__)), "tests"))
    runner = unittest.TextTestRunner(
        verbosity=2 if "-v" in sys.argv else 1)
    result = runner.run(suite)
    sys.exit(0 if result.wasSuccessful() else 1)
