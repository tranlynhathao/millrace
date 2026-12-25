package schedule

import (
	"testing"
	"time"
)

func at(s string) time.Time {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return t
}

func TestParse(t *testing.T) {
	for _, good := range []string{"* * * * *", "0 6 * * 1-5", "*/15 8-18 * * *", "@daily", "@hourly"} {
		if _, err := Parse(good, "Asia/Ho_Chi_Minh"); err != nil {
			t.Errorf("%q: %v", good, err)
		}
	}
	for _, bad := range [][2]string{
		{"", "UTC"}, {"* * * *", "UTC"}, {"0 0 30 2 *", "UTC"}, {"@every 1s", "UTC"}, {"CRON_TZ=UTC * * * * *", "UTC"},
		{"60 * * * *", "UTC"}, {"* * * * *", "Mars/Olympus"}, {"* * * * *", "Local"},
	} {
		if _, err := Parse(bad[0], bad[1]); err == nil {
			t.Errorf("%q in %q was accepted", bad[0], bad[1])
		}
	}
}

// Six in the morning is six on the wall clock, summer and winter.
func TestTimeZonesAndClockChanges(t *testing.T) {
	daily, err := Parse("0 6 * * *", "Europe/London")
	if err != nil {
		t.Fatal(err)
	}
	for after, want := range map[string]string{
		"2027-01-10T00:00:00Z": "2027-01-10T06:00:00Z",
		"2027-07-10T00:00:00Z": "2027-07-10T05:00:00Z",
	} {
		if got := daily.Next(at(after)); !got.Equal(at(want)) {
			t.Errorf("after %s: %s, want %s", after, got, want)
		}
	}
	// On 28 March 2027 London's clocks jump from 01:00 to 02:00.
	skipped, err := Parse("30 1 * * *", "Europe/London")
	if err != nil {
		t.Fatal(err)
	}
	got := skipped.Upcoming(at("2027-03-27T00:00:00Z"), 2)
	if !got[0].Equal(at("2027-03-27T01:30:00Z")) || !got[1].Equal(at("2027-03-29T00:30:00Z")) {
		t.Errorf("around the jump: %v", got)
	}
	// On 31 October 2027 they fall back, and 01:30 comes twice.
	got = skipped.Upcoming(at("2027-10-30T12:00:00Z"), 2)
	if !got[0].Equal(at("2027-10-31T00:30:00Z")) || !got[1].Equal(at("2027-11-01T01:30:00Z")) {
		t.Errorf("around the fall: %v", got)
	}
	// A timetable that names no hour runs in the repeated hour as in any other.
	quarter, err := Parse("*/30 * * * *", "Europe/London")
	if err != nil {
		t.Fatal(err)
	}
	got = quarter.Upcoming(at("2027-10-31T00:00:00Z"), 3)
	for i, want := range []string{"2027-10-31T00:30:00Z", "2027-10-31T01:00:00Z", "2027-10-31T01:30:00Z"} {
		if !got[i].Equal(at(want)) {
			t.Errorf("half-hourly through the fall: %v", got)
		}
	}
}

func TestMissedMomentsBecomeOneStart(t *testing.T) {
	hourly, err := Parse("@hourly", "UTC")
	if err != nil {
		t.Fatal(err)
	}
	due, missed, next := hourly.Due(at("2027-01-01T03:00:00Z"), at("2027-01-01T07:20:00Z"))
	if !due.Equal(at("2027-01-01T07:00:00Z")) || missed != 4 || !next.Equal(at("2027-01-01T08:00:00Z")) {
		t.Errorf("due %s, missed %d, next %s", due, missed, next)
	}
	due, missed, next = hourly.Due(at("2027-01-01T03:00:00Z"), at("2027-01-01T03:00:00Z"))
	if !due.Equal(at("2027-01-01T03:00:00Z")) || missed != 0 || !next.Equal(at("2027-01-01T04:00:00Z")) {
		t.Errorf("on time: due %s, missed %d, next %s", due, missed, next)
	}
}
