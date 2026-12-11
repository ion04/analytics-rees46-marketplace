"""Seven-day rolling-origin backtest of two daily GMV forecasts."""

import csv
from datetime import date, timedelta
from statistics import mean

HORIZON = 7
BACKTEST_START = date(2020, 2, 16)


def forecast_report(csv_path, manifest):
    with csv_path.open(encoding="utf-8", newline="") as stream:
        series = {
            date.fromisoformat(row["day"]): (float(row["gmv"]), int(row["purchases"]))
            for row in csv.DictReader(stream)
        }

    start = date.fromisoformat(manifest["observation_start"])
    end = date.fromisoformat(manifest["observation_end_exclusive"])
    days = [start + timedelta(days=index) for index in range((end - start).days)]
    if not series or set(series) - set(days):
        raise ValueError("CSV с GMV пуст или содержит дни за границами наблюдения.")
    history = [series.get(day, (0.0, 0)) for day in days]
    backtest = []
    for origin in range(days.index(BACKTEST_START), len(days) - HORIZON + 1):
        previous_week = [gmv for gmv, _ in history[origin - HORIZON:origin]]
        trailing_mean = mean(previous_week)
        for offset in range(HORIZON):
            day_index = origin + offset
            actual, purchases = history[day_index]
            weekly = previous_week[offset]
            backtest.append({
                "forecast_start": days[origin].isoformat(),
                "day": days[day_index].isoformat(),
                "lead": offset + 1,
                "actual": actual,
                "purchases": purchases,
                "moving_average": trailing_mean,
                "weekly_naive": weekly,
                "moving_average_error": abs(actual - trailing_mean),
                "weekly_naive_error": abs(actual - weekly),
            })
    if not backtest:
        raise ValueError("Недостаточно истории для проверки прогноза.")

    errors = {
        method: mean(row[f"{method}_error"] for row in backtest)
        for method in ("moving_average", "weekly_naive")
    }
    winner = min(errors, key=errors.get)
    last_week = backtest[-HORIZON:]
    worst = max(backtest, key=lambda row: row[f"{winner}_error"])
    recent = [value for value, _ in history[-HORIZON:]]
    next_week = [
        {
            "day": (end + timedelta(days=offset)).isoformat(),
            "moving_average": mean(recent),
            "weekly_naive": recent[offset],
        }
        for offset in range(HORIZON)
    ]
    return {
        "horizon": HORIZON,
        "forecast_starts": sorted({row["forecast_start"] for row in backtest}),
        "mae": errors,
        "mae_by_lead": [
            {
                "lead": lead,
                **{method: mean(row[f"{method}_error"] for row in backtest if row["lead"] == lead)
                   for method in errors},
            }
            for lead in range(1, HORIZON + 1)
        ],
        "winner": winner,
        "worst_error": worst,
        "last_week": last_week,
        "next_week": next_week,
        "daily": [{"day": day.isoformat(), "gmv": gmv, "purchases": purchases}
                  for day, (gmv, purchases) in zip(days, history)],
    }
