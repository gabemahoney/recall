package slackconn

// Scope: pure mention parsing. Rendering, directory failures and pacing use
// the real Slack harness in the external-package mentions_test.go.

import (
	"slices"
	"testing"

	"github.com/gabemahoney/recall/testkit/fakeslack"
)

func TestMentionIDs(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		text string
		want []string
	}{
		{"ordered and deduplicated", fakeslack.Mention(fakeslack.UserDisplay) +
			fakeslack.MentionWithLabel(fakeslack.UserRealOnly, fakeslack.MentionLabel) +
			fakeslack.MentionWithLabel(fakeslack.UserDisplay, fakeslack.MentionLabel),
			[]string{fakeslack.UserDisplay, fakeslack.UserRealOnly}},
		{"other forms", "<@" + fakeslack.BotNoUser + "><#" + fakeslack.ChannelPublic + "|" +
			fakeslack.ChannelPublicName + "><!here><@><@lowercase>", nil},
		{"empty", "", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := mentionIDs(tc.text); !slices.Equal(got, tc.want) {
				t.Errorf("mentionIDs = %v; want %v", got, tc.want)
			}
		})
	}
}
