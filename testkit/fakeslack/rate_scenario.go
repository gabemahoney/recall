package fakeslack

// Additive sustained-load fixture. Callers supply cap-derived page counts;
// this package knows no Slack rate table.

import (
	"fmt"
	"time"
)

// RateChannels are the extra allowlisted conversations in RateScenario.
var RateChannels = []string{
	"C1RATEXAMPLE71", "C1RATEXAMPLE72", "C1RATEXAMPLE73",
	"C1RATEXAMPLE74", "C1RATEXAMPLE75", "C1RATEXAMPLE76",
}

// RateLongThread and RateRescanTarget name the long new-reply thread and
// an independent in-window top-level message deleted by the rescan test.
const (
	RateLongThread   MessageKey = "rate-thread-0-0"
	RateRescanTarget MessageKey = "rate-recent-0"
)

// RateScenario extends DefaultScenario with old paged history and two
// recent threads per extra channel. Phase 1 reveals a long new-reply run
// under RateLongThread. Old history lies outside D and the rescan window,
// keeping steady polling bounded while backfill spans many windows.
func RateScenario(historyPages, newReplyPages int) Scenario {
	sc := DefaultScenario()
	for i, channel := range RateChannels {
		sc.Conversations = append(sc.Conversations, Conversation{
			ID: channel, Name: fmt.Sprintf("%s-rate-%d", Stem, i), Kind: KindPublic,
			Members: []string{UserOwner, UserDisplay, UserRealOnly},
		})
		add := func(key MessageKey, parent MessageKey, phase int, offset time.Duration) {
			sc.Messages = append(sc.Messages, Message{Key: key, Channel: channel, Parent: parent,
				Phase: phase, Offset: offset, User: UserDisplay, Text: text(TokenPublic, key)})
		}
		for j := 0; j < historyPages*DefaultPageSize; j++ {
			add(MessageKey(fmt.Sprintf("rate-history-%d-%d", i, j)), "", 0, -60*day+time.Duration(j)*time.Second)
		}
		add(MessageKey(fmt.Sprintf("rate-recent-%d", i)), "", 0, -2*day)
		for j := 0; j < 2; j++ {
			root := MessageKey(fmt.Sprintf("rate-thread-%d-%d", i, j))
			add(root, "", 0, -2*day+time.Duration(j+1)*hour)
			add(MessageKey(fmt.Sprintf("rate-reply-%d-%d", i, j)), root, 0, -2*day+time.Duration(j+1)*hour+minute)
		}
		if i == 0 {
			for j := 0; j < newReplyPages*DefaultPageSize; j++ {
				add(MessageKey(fmt.Sprintf("rate-new-reply-%d", j)), RateLongThread, 1, -time.Duration(j)*time.Microsecond)
			}
		}
	}
	return sc
}
