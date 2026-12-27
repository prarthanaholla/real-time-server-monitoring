import numpy as np

from monitoring_pipeline.evaluate import caught, high_counts, inject


def test_high_readings_are_counted_per_window():
    high = np.zeros((10, 1), dtype=bool)
    high[[0, 1, 6]] = True
    # Windows cover readings 0-5, 2-7 and 4-9.
    assert high_counts(high)[:, 0].tolist() == [2, 1, 1]


def test_fault_is_caught_only_by_overlapping_windows_with_enough_readings():
    high = np.zeros((40, 2), dtype=bool)
    high[10:13, 0] = True  # three high readings on the first server
    counts = high_counts(high)
    assert caught(counts, [(10, 0)], readings=3, needed=3) == 1
    assert caught(counts, [(10, 0)], readings=3, needed=4) == 0
    assert caught(counts, [(10, 1)], readings=3, needed=1) == 0  # another server
    assert caught(counts, [(25, 0)], readings=3, needed=1) == 0  # another time


def test_injected_faults_change_only_the_chosen_readings():
    original = np.zeros((200, 3))
    changed, faults = inject(original, 100, 6, 5, np.random.default_rng(0))
    assert len(faults) == 5
    assert (original == 0).all()
    assert (changed != 0).sum() == 5 * 6
    for start, server in faults:
        assert ((changed[start:start + 6, server] >= 80)
                & (changed[start:start + 6, server] <= 200)).all()
