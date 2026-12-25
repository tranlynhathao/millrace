// Package schedule reads cron expressions: when something is due, in the time
// zone its author meant.
package schedule

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/robfig/cron/v3"
)

// Timetable is the moments a cron expression names in a time zone.
type Timetable struct {
	spec cron.Schedule
	loc  *time.Location
	// hourly is set when the hour is not named, as in "*/10 * * * *". Such a
	// timetable follows elapsed time through a clock change.
	hourly bool
}

// Parse reads the five fields of cron (minute, hour, day of month, month, day
// of week) or one of @hourly, @daily, @weekly, @monthly and @yearly, in an IANA
// time zone such as Europe/London. An empty zone is UTC.
//
// A time of day that a clock change skips does not happen that day, and one
// that comes twice happens once.
func Parse(expr, zone string) (Timetable, error) {
	var none Timetable
	if zone == "" {
		zone = "UTC"
	}
	loc, err := time.LoadLocation(zone)
	if err != nil || zone == "Local" {
		return none, fmt.Errorf("%q is not a time zone; use a name such as Europe/London or UTC", zone)
	}
	if len(expr) > 100 || strings.Contains(expr, "TZ=") || strings.HasPrefix(expr, "@every") {
		return none, errors.New("cron is five fields or @hourly, @daily, @weekly, @monthly, @yearly; " +
			"the time zone is given on its own")
	}
	spec, err := cron.ParseStandard("CRON_TZ=" + zone + " " + expr)
	if err != nil {
		return none, fmt.Errorf("cron %q: %w", expr, err)
	}
	fields := strings.Fields(expr)
	t := Timetable{spec, loc, expr == "@hourly" || len(fields) == 5 && strings.HasPrefix(fields[1], "*")}
	if t.Next(time.Now()).IsZero() {
		return none, fmt.Errorf("cron %q never comes", expr)
	}
	return t, nil
}

// Next is the first moment after the given one, in UTC, or zero when there is
// none.
func (t Timetable) Next(after time.Time) time.Time {
	for {
		n := t.spec.Next(after)
		if n.IsZero() || t.hourly || !t.repeated(n) {
			return n.UTC()
		}
		after = n
	}
}

// repeated reports whether the clock showed this time of day once already,
// before it was set back.
func (t Timetable) repeated(at time.Time) bool {
	wall := func(at time.Time) string { return at.In(t.loc).Format("2006-01-02 15:04") }
	// Clocks are set back by an hour, and on Lord Howe Island by half.
	return wall(at) == wall(at.Add(-time.Hour)) || wall(at) == wall(at.Add(-30*time.Minute))
}

// Upcoming lists the n moments after the given one.
func (t Timetable) Upcoming(after time.Time, n int) []time.Time {
	out := make([]time.Time, 0, n)
	for range n {
		if after = t.Next(after); after.IsZero() {
			break
		}
		out = append(out, after)
	}
	return out
}

// mostMissed bounds the walk over moments that passed while nothing ran.
const mostMissed = 100_000

// Due is what to do when the moment waited for, waited, is not after now. All
// the moments that passed become one start: the latest of them, with how many
// came before it, and the moment to wait for next.
func (t Timetable) Due(waited, now time.Time) (due time.Time, missed int, next time.Time) {
	due = waited.UTC()
	for missed < mostMissed {
		n := t.Next(due)
		if n.IsZero() || n.After(now) {
			break
		}
		due, missed = n, missed+1
	}
	return due, missed, t.Next(now)
}
