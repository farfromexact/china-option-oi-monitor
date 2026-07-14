from __future__ import annotations

from datetime import date, datetime

import pandas as pd
import pytest

import china_option_monitor as monitor


def make_row(**overrides):
    row = {
        "code": "TEST-C-110",
        "name": "测试购110",
        "exchange": "SSE",
        "asset_class": "etf",
        "product": "510000",
        "underlying_code": "510000",
        "expiry_group": "510000-2026-08-01",
        "option_type": "CALL",
        "strike": 110.0,
        "days_left": 20,
        "last": 1.0,
        "open_interest": 10_000.0,
        "volume": 5_000.0,
        "daily_oi_change": None,
        "underlying_price": 100.0,
        "spot_source": "test",
        "source": "test",
    }
    row.update(overrides)
    return row


def make_metric(entry=None, **overrides):
    metric = make_row(
        trade_date="2026-07-15",
        session_id="day-am1-2026-07-15",
        window_seconds=300,
        previous_oi=10_000.0,
        open_interest=10_400.0,
        delta_oi=400.0,
        delta_volume=900.0,
        moneyness=0.10,
        state_entry=entry or {"samples": [], "deltas": [100.0] * 20, "cold_hits": 0},
    )
    metric.update(overrides)
    return metric


def test_parse_future_option_code_supports_standard_and_series_codes():
    assert monitor.parse_future_option_code("IO2607-C-4700") == {
        "product": "IO",
        "underlying_code": "IO2607",
        "option_type": "CALL",
    }
    assert monitor.parse_future_option_code("ag2608P15000")["option_type"] == "PUT"
    assert monitor.parse_future_option_code("c2609msc2320")["option_type"] == "CALL"
    assert monitor.parse_future_option_code("SR611MSP4900")["option_type"] == "PUT"


def test_logical_trade_context_keeps_night_session_on_same_trade_day():
    before_midnight = datetime(2026, 7, 14, 23, 0, tzinfo=monitor.BEIJING_TZ)
    after_midnight = datetime(2026, 7, 15, 1, 0, tzinfo=monitor.BEIJING_TZ)
    assert monitor.logical_trade_context(before_midnight) == (
        "2026-07-15",
        "night-2026-07-15",
    )
    assert monitor.logical_trade_context(after_midnight) == (
        "2026-07-15",
        "night-2026-07-15",
    )


def test_friday_night_rolls_to_monday():
    friday_night = datetime(2026, 7, 17, 23, 0, tzinfo=monitor.BEIJING_TZ)
    trade_day, session = monitor.logical_trade_context(friday_night)
    assert trade_day == "2026-07-20"
    assert session == "night-2026-07-20"


def test_financial_morning_session_does_not_stop_at_commodity_break():
    before_break = datetime(2026, 7, 15, 10, 14, tzinfo=monitor.BEIJING_TZ)
    during_break = datetime(2026, 7, 15, 10, 20, tzinfo=monitor.BEIJING_TZ)
    assert monitor.logical_trade_context(before_break)[1] == "day-am-2026-07-15"
    assert monitor.logical_trade_context(during_break)[1] == "day-am-2026-07-15"
    assert monitor.is_monitoring_time(during_break)


@pytest.mark.parametrize(
    ("option_type", "strike", "spot", "expected"),
    [("CALL", 110, 100, 0.10), ("PUT", 90, 100, 0.10), ("CALL", 90, 100, -0.10)],
)
def test_option_moneyness(option_type, strike, spot, expected):
    assert monitor.option_moneyness(option_type, strike, spot) == pytest.approx(expected)


def test_build_window_metrics_seeds_then_uses_five_minute_delta():
    state = monitor.empty_state()
    first_time = datetime(2026, 7, 15, 9, 30, tzinfo=monitor.BEIJING_TZ)
    row = make_row(quote_epoch=first_time.timestamp())
    first_metrics, first_stats = monitor.build_window_metrics(
        [row], state, first_time, "2026-07-15", "day-am1-2026-07-15"
    )
    assert first_metrics == []
    assert first_stats["seeded"] == 1

    second_time = datetime(2026, 7, 15, 9, 35, 1, tzinfo=monitor.BEIJING_TZ)
    second = make_row(
        quote_epoch=second_time.timestamp(),
        open_interest=10_400,
        volume=5_900,
    )
    metrics, _ = monitor.build_window_metrics(
        [second], state, second_time, "2026-07-15", "day-am1-2026-07-15"
    )
    assert len(metrics) == 1
    assert metrics[0]["delta_oi"] == 400
    assert metrics[0]["delta_volume"] == 900


def test_same_vendor_timestamp_is_not_appended_or_reconfirmed():
    state = monitor.empty_state()
    first_time = datetime(2026, 7, 15, 9, 30, tzinfo=monitor.BEIJING_TZ)
    row = make_row(quote_epoch=first_time.timestamp())
    monitor.build_window_metrics(
        [row], state, first_time, "2026-07-15", "day-am-2026-07-15"
    )
    later_local_time = datetime(2026, 7, 15, 9, 36, tzinfo=monitor.BEIJING_TZ)
    metrics, stats = monitor.build_window_metrics(
        [row], state, later_local_time, "2026-07-15", "day-am-2026-07-15"
    )
    assert metrics == []
    assert stats["duplicate_quotes"] == 1
    assert len(state["contracts"]["TEST-C-110"]["samples"]) == 1


def test_post_alert_low_is_tracked_while_contract_is_near_otm():
    now = datetime(2026, 7, 15, 10, 0, tzinfo=monitor.BEIJING_TZ)
    state = monitor.empty_state()
    state["contracts"]["TEST-C-110"] = {
        "samples": [],
        "deltas": [],
        "cold_hits": 0,
        "last_alert_trade_date": "2026-07-15",
        "post_alert_min_oi": 1_000.0,
    }
    near_itm = make_row(
        strike=99.0,
        underlying_price=100.0,
        open_interest=500.0,
        quote_epoch=now.timestamp(),
    )
    metrics, _ = monitor.build_window_metrics(
        [near_itm], state, now, "2026-07-15", "day-am-2026-07-15"
    )
    assert metrics == []
    assert state["contracts"]["TEST-C-110"]["post_alert_min_oi"] == 500.0


def test_warm_baseline_alerts_on_confirmed_opening_share():
    target = make_metric()
    peers = [target]
    for index in range(7):
        peers.append(
            make_metric(
                entry={"samples": [], "deltas": [], "cold_hits": 0},
                code=f"PEER-{index}",
                strike=111 + index,
                delta_oi=20.0,
                delta_volume=100.0,
                previous_oi=1_000.0,
                open_interest=1_020.0,
            )
        )
    now = datetime(2026, 7, 15, 9, 36, tzinfo=monitor.BEIJING_TZ)
    alerts = monitor.classify_anomalies(peers, now)
    assert any(alert["code"] == "TEST-C-110" for alert in alerts)


def test_oi_increase_larger_than_volume_is_rejected():
    entry = {"samples": [], "deltas": [3.0, 4.0], "cold_hits": 0}
    metric = make_metric(entry=entry, delta_oi=100.0, delta_volume=50.0)
    alerts = monitor.classify_anomalies(
        [metric], datetime(2026, 7, 15, 9, 36, tzinfo=monitor.BEIJING_TZ)
    )
    assert alerts == []
    assert entry["deltas"] == [3.0, 4.0]


def test_cold_start_requires_two_confirmations_unless_extreme():
    entry = {"samples": [], "deltas": [], "cold_hits": 0}
    metric = make_metric(
        entry=entry,
        code="M2609-C-3500",
        name="豆粕购3500",
        exchange="DCE",
        asset_class="commodity",
        product="M",
        expiry_group="M2609",
        strike=3500,
        underlying_price=3200,
        previous_oi=100,
        open_interest=130,
        delta_oi=30,
        delta_volume=60,
        moneyness=0.09375,
    )
    first = monitor.classify_anomalies(
        [metric], datetime(2026, 7, 15, 21, 6, tzinfo=monitor.BEIJING_TZ)
    )
    second = monitor.classify_anomalies(
        [metric], datetime(2026, 7, 15, 21, 7, tzinfo=monitor.BEIJING_TZ)
    )
    assert first == []
    assert len(second) == 1
    assert second[0]["severity"] == "NORMAL"


def test_same_severity_is_suppressed_during_cooldown_but_upgrade_passes():
    entry = {}
    now = datetime(2026, 7, 15, 10, 0, tzinfo=monitor.BEIJING_TZ).timestamp()
    assert monitor.should_emit_alert(entry, "NORMAL", 1_000, 200, 200, "2026-07-15", now)
    assert not monitor.should_emit_alert(entry, "NORMAL", 1_300, 300, 200, "2026-07-15", now + 60)
    assert monitor.should_emit_alert(entry, "HIGH", 1_300, 300, 200, "2026-07-15", now + 120)


def test_sina_etf_parser_uses_volume_and_amount_indices(monkeypatch):
    values = ["0"] * 51
    values[2] = "0.1234"
    values[5] = "566"
    values[7] = "2.7000"
    values[32] = "2026-07-15 10:00:00"
    values[36] = "510050"
    values[37] = "50ETF购7月2700"
    values[40] = "0.1111"  # low price, not volume
    values[41] = "327"
    values[42] = "1020155.00"
    payload = f'var hq_str_CON_OP_10011799="{",".join(values)}";'.encode("gbk")

    class FakeResponse:
        content = payload

        @staticmethod
        def raise_for_status():
            return None

    monkeypatch.setattr(monitor.requests, "get", lambda *args, **kwargs: FakeResponse())
    rows, error = monitor._fetch_sina_etf_batch(
        [
            {
                "code": "10011799",
                "name": "50ETF购7月2700",
                "exchange": "SSE",
                "asset_class": "etf",
                "product": "510050",
                "underlying_code": "510050",
                "expiry_group": "510050-2026-07-22",
                "option_type": "CALL",
                "strike": 2.7,
                "days_left": 7,
            }
        ]
    )
    assert error is None
    assert rows[0]["volume"] == 327
    assert rows[0]["amount"] == 1_020_155


def test_sse_universe_ignores_future_effective_contracts():
    frame = pd.DataFrame(
        [
            {
                "合约编码": "10000001",
                "合约交易代码": "510050C2607M03000",
                "合约简称": "今天生效",
                "标的券名称及代码": "50ETF(510050)",
                "类型": "认购",
                "行权价": 3.0,
                "到期日": "20260722",
                "开始日期": "20260714",
            },
            {
                "合约编码": "10000002",
                "合约交易代码": "510050C2607M03100",
                "合约简称": "明天生效",
                "标的券名称及代码": "50ETF(510050)",
                "类型": "认购",
                "行权价": 3.1,
                "到期日": "20260722",
                "开始日期": "20260715",
            },
        ]
    )
    rows = monitor._normalize_sse_universe(frame, date(2026, 7, 14))
    assert [row["code"] for row in rows] == ["10000001"]
