from tradelake.report import sparkline


def test_sparkline_needs_two_points():
    assert sparkline([]) == ""
    assert sparkline([1.0]) == ""


def test_sparkline_colour_follows_direction_and_scales_to_box():
    up = sparkline([1.0, 2.0, 3.0], width=100, height=10)
    down = sparkline([3.0, 2.0, 1.0], width=100, height=10)
    assert "#15803d" in up and "#b91c1c" in down
    # first point is the minimum -> bottom of the box; last is the max -> top
    assert 'points="0.0,10.0 50.0,5.0 100.0,0.0"' in up


def test_sparkline_flat_series_does_not_divide_by_zero():
    assert "points=" in sparkline([5.0, 5.0, 5.0])
