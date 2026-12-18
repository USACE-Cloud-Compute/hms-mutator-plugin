package hms

import (
	"fmt"
	"log/slog"
	"strings"
	"time"
)

var ControlKeyword string = "Control: "
var StartDateKeyword string = "     Start Date: " //DD FULLMONTHNAME YYYY
var StartTimeKeyword string = "     Start Time: " //HH:MM hours in 24 hour clock

type Control struct {
	Name      string
	StartDate string
	StartTime string
	bytes     []byte
}

func ReadControl(controlRI []byte) (Control, error) {
	//read bytes
	//loop through and find startdate and start time
	controlstring := string(controlRI)
	lines := strings.Split(controlstring, "\r\n") //maybe rn?
	control := Control{}
	for _, l := range lines {
		if strings.Contains(l, ControlKeyword) {
			control.Name = strings.TrimLeft(l, ControlKeyword)
		}
		if strings.Contains(l, StartDateKeyword) {
			control.StartDate = strings.TrimLeft(l, StartDateKeyword)
		}
		if strings.Contains(l, StartTimeKeyword) {
			control.StartTime = strings.TrimLeft(l, StartTimeKeyword)

		}
	}
	if control.StartTime == "24:00" {
		fulltime := fmt.Sprint(control.StartDate, " 00:00")
		csdt, err := time.Parse("2 January 2006 15:04", fulltime)
		if err != nil {
			return Control{}, err
		}
		csdt = csdt.Add(time.Hour * 24)
		control.StartTime = csdt.Format("15:04") //fmt.Sprintf("%v:%v",csdt.Hour(),csdt.Minute())
		control.StartDate = csdt.Format("2 January 2006")
	}
	control.bytes = controlRI
	return control, nil
}
func (c *Control) StartDateAndTime() (time.Time, error) {
	fulltime := fmt.Sprint(c.StartDate, " ", c.StartTime)
	return time.Parse("2 January 2006 15:04", fulltime)
}
func (c *Control) AddHoursToStart(timeWindowModifier int) (time.Time, error) {
	//parse control start date and time.
	//DD FULLMONTHNAME YYYY
	//HH:MM hours in 24 hour clock
	fulltime := fmt.Sprint(c.StartDate, " ", c.StartTime)
	csdt, err := time.Parse("2 January 2006 15:04", fulltime)
	if err != nil {
		return time.Now(), err
	}
	hours, err := time.ParseDuration(fmt.Sprintf("%vh", timeWindowModifier))
	if err != nil {
		return time.Now(), err
	}
	csdt = csdt.Add(hours)
	c.StartTime = csdt.Format("15:04") //fmt.Sprintf("%v:%v",csdt.Hour(),csdt.Minute())
	c.StartDate = csdt.Format("2 January 2006")
	slog.Info("added hours to control file start", "original_start", fulltime,
		"hours_added", timeWindowModifier, "new_start", c.StartDate+" "+c.StartTime)
	return csdt, nil
}
func (c Control) ToBytes() []byte {
	controlstring := string(c.bytes)
	inlines := strings.Split(controlstring, "\r\n") //maybe rn?
	outlines := ""
	for _, l := range inlines {
		line := l
		if strings.Contains(l, StartDateKeyword) {
			line = fmt.Sprintf("%v%v", StartDateKeyword, c.StartDate)
		}
		if strings.Contains(l, StartTimeKeyword) {
			line = fmt.Sprintf("%v%v", StartTimeKeyword, c.StartTime)
		}
		outlines = fmt.Sprint(outlines, line, "\r\n")
	}
	return []byte(outlines)
}

//find the start date and time and compare it to the start date and time of the grid. calculate an offset to input into the met file
