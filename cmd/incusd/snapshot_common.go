package main

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/adhocore/gronx"

	localUtil "github.com/lxc/incus/v7/internal/server/util"
	"github.com/lxc/incus/v7/shared/util"
)

// SnapshotScheduleAliases contains the mapping of scheduling aliases to cron syntax
// including placeholders for scheduled time obfuscation.
var SnapshotScheduleAliases = map[string]string{
	"@hourly":   "%s * * * *",
	"@daily":    "%s %s * * *",
	"@midnight": "%s 0 * * *",
	"@weekly":   "%s %s * * 0",
	"@monthly":  "%s %s 1 * *",
	"@annually": "%s %s 1 1 *",
	"@yearly":   "%s %s 1 1 *",
	"@never":    "",
}

// snapshotPeriod holds the scheduled times that a run of a snapshot task looks at.
type snapshotPeriod struct {
	after   time.Time // End of the period of the last run.
	through time.Time // End of the current minute, as a snapshot is taken in the minute before its scheduled time.
}

// newSnapshotPeriod returns the period of a run starting now. It relies on the elapsed time since the last run because the clock may have been changed.
func newSnapshotPeriod(now time.Time, elapsed time.Duration) snapshotPeriod {
	return snapshotPeriod{after: endOfMinute(now.Add(-elapsed)), through: endOfMinute(now)}
}

// isDue returns whether the schedule has a time in the current minute, or else one missed by the last run that no snapshot was taken for since.
func (p snapshotPeriod) isDue(spec string, subjectID int64, lastSnapshot func() (time.Time, error)) (bool, error) {
	current := p.through.Add(-time.Minute)
	if !p.after.After(current) && snapshotIsScheduled(spec, subjectID, current, p.through) {
		return true, nil
	}

	if !p.after.Before(current) || !snapshotIsScheduled(spec, subjectID, p.after, current) {
		return false, nil
	}

	last, err := lastSnapshot()
	if err != nil {
		return false, err
	}

	// The schedule is in local time, unlike the dates of the database.
	covered := endOfMinute(last.In(current.Location()))

	return snapshotIsScheduled(spec, subjectID, covered, current), nil
}

func endOfMinute(t time.Time) time.Time {
	return t.Truncate(time.Minute).Add(time.Minute)
}

// snapshotIsScheduled returns whether the schedule has a time later than after, up to and including through.
func snapshotIsScheduled(spec string, subjectID int64, after time.Time, through time.Time) bool {
	for _, curSpec := range buildCronSpecs(spec, subjectID) {
		next, err := gronx.NextTickAfter(curSpec, after, false)
		if err == nil && !next.After(through) {
			return true
		}
	}

	return false
}

func buildCronSpecs(spec string, subjectID int64) []string {
	var result []string

	if strings.Contains(spec, ", ") {
		for _, curSpec := range util.SplitNTrimSpace(spec, ",", -1, true) {
			entry := getCronSyntax(curSpec, subjectID)
			if entry != "" {
				result = append(result, entry)
			}
		}
	} else {
		entry := getCronSyntax(spec, subjectID)
		if entry != "" {
			result = append(result, entry)
		}
	}

	return result
}

func getCronSyntax(spec string, subjectID int64) string {
	alias, isAlias := SnapshotScheduleAliases[strings.ToLower(spec)]
	if isAlias {
		if alias == "@never" {
			return ""
		}

		obfuscatedMinute, obfuscatedHour := getObfuscatedTimeValuesForSubject(subjectID)

		if strings.Count(alias, "%s") > 1 {
			return fmt.Sprintf(alias, obfuscatedMinute, obfuscatedHour)
		}

		return fmt.Sprintf(alias, obfuscatedMinute)
	}

	return spec
}

func getObfuscatedTimeValuesForSubject(subjectID int64) (string, string) {
	minuteResult := "0"
	hourResult := "0"

	minSequence, minSequenceErr := localUtil.GenerateSequenceInt64(0, 60, 1)
	minValue, minErr := localUtil.GetStableRandomInt64FromList(subjectID, minSequence)
	if minErr == nil && minSequenceErr == nil {
		minuteResult = strconv.FormatInt(minValue, 10)
	}

	hourSequence, hourSequenceErr := localUtil.GenerateSequenceInt64(0, 24, 1)
	hour, hourErr := localUtil.GetStableRandomInt64FromList(subjectID, hourSequence)
	if hourErr == nil && hourSequenceErr == nil {
		hourResult = strconv.FormatInt(hour, 10)
	}

	return minuteResult, hourResult
}
