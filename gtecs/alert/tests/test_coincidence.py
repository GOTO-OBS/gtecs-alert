#!/usr/bin/env python3
"""A simple test script for GOTO-alert."""

import importlib.resources

from gtecs.alert import handler, notices

path = importlib.resources.files("gtecs.alert.data")
p1 = path.joinpath("test_notices/Fermi/730284696-GBM_FIN_POS-GRB_240222A.json")
p2 = path.joinpath("test_notices/Swift/1216804-BAT_GRB_POS-GRB_240222A.json")
p3 = path.joinpath("test_notices/GECAM/297-FLT-GRB_240222A.json")
with importlib.resources.as_file(p1) as filepath1:
    n1 = notices.Notice.from_file(filepath1)
with importlib.resources.as_file(p2) as filepath2:
    n2 = notices.Notice.from_file(filepath2)
with importlib.resources.as_file(p3) as filepath3:
    n3 = notices.Notice.from_file(filepath3)
assert n3.strategy_dict is not None
n3.strategy_dict["min_tile_prob"] = 0.001  # To ensure tiles are actually selected

print("~~~~~~")
print(n1)
handler.handle_notice(n1, send_messages=False)
print("~~~~~~")
print(n2)
handler.handle_notice(n2, send_messages=False)
print("~~~~~~")
print(n3)
handler.handle_notice(n3, send_messages=False)
print("~~~~~~")
