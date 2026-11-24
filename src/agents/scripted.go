package agents

import "p3/proto"

// The requests the demo's agents understand. The sold-out hotel request has
// a single option with no rooms, so the demo can show a trip abort on purpose.
//
// Nothing restocks, and a pick doesn't look at what is already booked, so the
// stock is sized for a demo run: about eight ordinary trips commit before a
// pick starts landing on a full option. Restart the demo for a fresh run.
const (
	FlightPITSFO = "flight PIT-SFO, Dec 4"
	HotelSF      = "hotel in SF, Dec 4-6"
	HotelSoldOut = "The Summit, Dec 4-6"
	MeetingDec4  = "client meeting, Dec 4 afternoon"
)

// Flight is the demo's flight agent.
func Flight(seed int64) *Agent {
	return must(New("flight", seed, Catalog{
		Stock: map[proto.ResourceID]int{"Flight 210, 07:05": 12, "Flight 44, 11:40": 8, "Flight 9, 16:15": 8},
		Requests: map[string][]proto.ResourceID{
			FlightPITSFO: {"Flight 210, 07:05", "Flight 44, 11:40", "Flight 9, 16:15"},
		},
	}))
}

// Hotel is the demo's hotel agent.
func Hotel(seed int64) *Agent {
	return must(New("hotel", seed, Catalog{
		Stock: map[proto.ResourceID]int{"Harbor View Hotel": 8, "Union Street Inn": 8, "The Summit": 0},
		Requests: map[string][]proto.ResourceID{
			HotelSF:      {"Harbor View Hotel", "Union Street Inn"},
			HotelSoldOut: {"The Summit"},
		},
	}))
}

// Calendar is the demo's calendar agent: three afternoon slots, each with
// five meeting rooms.
func Calendar(seed int64) *Agent {
	return must(New("calendar", seed, Catalog{
		Stock: map[proto.ResourceID]int{"Dec 4, 13:00": 5, "Dec 4, 14:30": 5, "Dec 4, 16:00": 5},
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
