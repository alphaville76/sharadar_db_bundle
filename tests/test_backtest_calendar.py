import pandas as pd
from exchange_calendars import get_calendar

from sharadar.data.sql_lite_daily_pricing import SQLiteDailyBarReader
from sharadar.util.run_algo import daily_backtest_calendar


def test_daily_backtest_calendar_is_right_sided():
    left = get_calendar('XNYS', start=pd.Timestamp('2020-01-02'))
    right = daily_backtest_calendar(left)
    assert right.side == 'right'
    # A daily bar stamped at the session close belongs to that same session.
    close = right.session_close(pd.Timestamp('2024-03-11'))
    assert right.minute_to_session(close) == pd.Timestamp('2024-03-11')
    assert daily_backtest_calendar(right) is right


def test_reader_trading_calendar_override(tmp_path):
    cal = daily_backtest_calendar(get_calendar('XNYS', start=pd.Timestamp('2020-01-02')))
    reader = SQLiteDailyBarReader(str(tmp_path / 'prices.sqlite'))
    reader.trading_calendar = cal
    assert reader.trading_calendar is cal
