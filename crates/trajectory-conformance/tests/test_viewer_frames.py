import unittest

from stage_l import frame_intervals_us


class FrameIntervalsTest(unittest.TestCase):
    def test_exact_budget_and_overrun_at_nonzero_clock_origin(self):
        timestamps = [2048.0, 2064.8, 2081.601, 2115.001]
        self.assertGreater(timestamps[1] - timestamps[0], 16.8)
        self.assertEqual(frame_intervals_us(timestamps), [16800, 16801, 33400])
