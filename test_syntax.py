#!/usr/bin/env python
# Test script to verify Python 2/3 compatibility

import sys

# Test basic syntax
print("Python version:", sys.version)

# Test string formatting
test_string = "Hello {name}".format(name="World")
print(test_string)

# Test f-strings (Python 3 only)
if sys.version_info[0] >= 3:
    name = "World"
    test_fstring = f"Hello {name}"
    print(test_fstring)
else:
    print("f-strings not available in Python 2")

print("Syntax test passed!")