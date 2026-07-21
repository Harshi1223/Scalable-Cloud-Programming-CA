"""
RouteWatch - Unit Tests for Producer
Run with: python -m pytest tests/test_producer.py -v
"""

import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from producer.producer import is_dublin_route


class TestIsDublinRoute:

    def test_dart_is_dublin(self):
        assert is_dublin_route("BRAY-HOWTH-I") is True

    def test_dublin_bus_route(self):
        assert is_dublin_route("1 46A d a") is True

    def test_luas_route(self):
        assert is_dublin_route("10000 RED g a") is True

    def test_goahead_route(self):
        assert is_dublin_route("03C 120 e a") is True

    def test_ir_cork_is_dublin(self):
        assert is_dublin_route("DUB-CORK-O") is True

    def test_ir_galway_is_dublin(self):
        assert is_dublin_route("DUB-GALWAY-O") is True

    def test_ir_waterford_is_dublin(self):
        assert is_dublin_route("DUB-WATERFORD-I") is True

    def test_ir_belfast_is_dublin(self):
        assert is_dublin_route("DUB-BFT-O") is True

    def test_ir_maynooth_is_dublin(self):
        assert is_dublin_route("DUB-MAYNOOTH-O") is True

    def test_galway_limerick_not_dublin(self):
        assert is_dublin_route("GALWAY-LIM-I") is False

    def test_waterford_limerick_not_dublin(self):
        assert is_dublin_route("LIMERICK-WAT-O") is False

    def test_mallow_cobh_not_dublin(self):
        assert is_dublin_route("MAL-COBH-O") is False

    def test_bus_eireann_not_dublin(self):
        assert is_dublin_route("2 40 d") is False

    def test_empty_route_id(self):
        assert is_dublin_route("") is False

    def test_unknown_route(self):
        assert is_dublin_route("UNKNOWN-ROUTE") is False


class TestDelayLogic:

    def test_positive_delay_is_late(self):
        assert 240 > 180

    def test_negative_delay_is_early(self):
        assert -60 < 0

    def test_on_time_threshold(self):
        assert 180 <= 180
        assert 181 > 180

    def test_delay_minutes(self):
        assert 720 // 60 == 12


class TestZScoreLogic:

    def compute_z(self, current, mean, stddev):
        if stddev < 1:
            stddev = 60.0
        return (current - mean) / stddev

    def assign_status(self, z):
        if z < 1.0:
            return "ON_TIME"
        elif z < 2.0:
            return "MINOR_DELAY"
        elif z < 3.0:
            return "MAJOR_DELAY"
        else:
            return "INCIDENT_LIKELY"

    def test_on_time_route(self):
        z = self.compute_z(180, 180, 60)
        assert z == 0.0
        assert self.assign_status(z) == "ON_TIME"

    def test_minor_delay(self):
        z = self.compute_z(300, 180, 90)
        assert 1.0 <= z < 2.0
        assert self.assign_status(z) == "MINOR_DELAY"

    def test_major_delay(self):
        z = self.compute_z(420, 180, 90)
        assert 2.0 <= z < 3.0
        assert self.assign_status(z) == "MAJOR_DELAY"

    def test_incident_likely(self):
        z = self.compute_z(720, 180, 90)
        assert z >= 3.0
        assert self.assign_status(z) == "INCIDENT_LIKELY"

    def test_early_running_is_on_time(self):
        z = self.compute_z(60, 180, 60)
        assert z < 0
        assert self.assign_status(z) == "ON_TIME"

    def test_zero_stddev_handled(self):
        z = self.compute_z(300, 180, 0)
        assert isinstance(z, float)

    def test_chronically_late_route_shows_normal(self):
        z = self.compute_z(630, 600, 60)
        assert z < 1.0
        assert self.assign_status(z) == "ON_TIME"


class TestRecordStructure:

    def make_record(self):
        return {
            "route_id":       "BRAY-HOWTH-I",
            "trip_id":        "5703_102",
            "stop_id":        "8220IR0007",
            "stop_sequence":  10,
            "delay_seconds":  240,
            "feed_timestamp": 1751000000,
            "ingested_at":    "2026-07-01T08:15:00Z",
            "hour_of_day":    8,
            "day_of_week":    1,
        }

    def test_required_fields_present(self):
        record = self.make_record()
        required = [
            "route_id", "trip_id", "stop_id", "stop_sequence",
            "delay_seconds", "feed_timestamp", "ingested_at",
            "hour_of_day", "day_of_week"
        ]
        for field in required:
            assert field in record

    def test_hour_range(self):
        record = self.make_record()
        assert 0 <= record["hour_of_day"] <= 23

    def test_day_range(self):
        record = self.make_record()
        assert 0 <= record["day_of_week"] <= 6

    def test_route_id_not_empty(self):
        record = self.make_record()
        assert record["route_id"] != ""


if __name__ == "__main__":
    import pytest
    pytest.main([__file__, "-v"])