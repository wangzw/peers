package relay

import "time"

// quotaLimit is the effective traffic quota of one relay user.
type quotaLimit struct {
	quota  int64
	period QuotaPeriod
}

// quotaLimitOf returns the normalized quota limit of l: a negative quota is
// zero and an unknown period is a month.
func quotaLimitOf(l Limits) quotaLimit {
	q := quotaLimit{quota: l.Quota, period: l.QuotaPeriod}
	if q.quota < 0 {
		q.quota = 0
	}
	switch q.period {
	case QuotaPeriodDay, QuotaPeriodWeek, QuotaPeriodMonth:
	default:
		q.period = QuotaPeriodMonth
	}
	return q
}

// periodBounds returns the start of the calendar period that contains now and
// the start of the next period, both in UTC. A day starts at 00:00, a week on
// Monday 00:00 and a month on the first day 00:00.
func periodBounds(period QuotaPeriod, now time.Time) (start, resets time.Time) {
	t := now.UTC()
	switch period {
	case QuotaPeriodDay:
		start = time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
		resets = start.AddDate(0, 0, 1)
	case QuotaPeriodWeek:
		sinceMonday := (int(t.Weekday()) + 6) % 7
		start = time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC).AddDate(0, 0, -sinceMonday)
		resets = start.AddDate(0, 0, 7)
	default:
		start = time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, time.UTC)
		resets = start.AddDate(0, 1, 0)
	}
	return start, resets
}
