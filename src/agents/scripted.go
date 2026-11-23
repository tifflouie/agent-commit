package agents

import "p3/proto"

// The requests the demo's agents understand. The sold-out hotel request has
// a single option with no rooms, so the demo can show a trip abort on purpose.
const (
	FlightPITSFO = "flight PIT-SFO, Dec 4"
	HotelSF      = "hotel in SF, Dec 4-6"
	HotelSoldOut = "The Summit, Dec 4-6"
	MeetingDec4  = "client meeting, Dec 4 afternoon"
)

// Flight is the demo's flight agent.
func Flight(seed int64) *Agent {
	return must(New("flight", seed, Catalog{
		Stock: map[proto.ResourceID]int{"Flight 210, 07:05": 3, "Flight 44, 11:40": 2, "Flight 9, 16:15": 2},
		Requests: map[string][]proto.ResourceID{
			FlightPITSFO: {"Flight 210, 07:05", "Flight 44, 11:40", "Flight 9, 16:15"},
		},
	}))
}

// Hotel is the demo's hotel agent.
func Hotel(seed int64) *Agent {
	return must(New("hotel", seed, Catalog{
		Stock: map[proto.ResourceID]int{"Harbor View Hotel": 2, "Union Street Inn": 2, "The Summit": 0},
		Requests: map[string][]proto.ResourceID{
			HotelSF:      {"Harbor View Hotel", "Union Street Inn"},
			HotelSoldOut: {"The Summit"},
		},
	}))
}

// Calendar is the demo's calendar agent. Each slot holds one meeting.
func Calendar(seed int64) *Agent {
	return must(New("calendar", seed, Catalog{
		Stock: map[proto.ResourceID]int{"Dec 4, 13:00": 1, "Dec 4, 14:30": 1, "Dec 4, 16:00": 1},
		Requests: map[string][]proto.ResourceID{
			MeetingDec4: {"Dec 4, 13:00", "Dec 4, 14:30", "Dec 4, 16:00"},
		},
	}))
}

// must is for the fixed catalogs above, which TestScriptedAgents checks.
func must(a *Agent, err error) *Agent {
	if err != nil {
		panic(err)
	}
	return a
}
