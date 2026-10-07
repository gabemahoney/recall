package store

// Scope: the instance fresh-member read of connector_state.go
// (InstanceFreshMembers, SR-5.3), the store input of the connector
// selection view. One table of snapshot states, each built through
// Epic 9's membership apply APIs with explicit timestamps and read at
// fmNow under fmMaxAge: per state, which conversations and members come
// back, with each member's stored bot flag; and, for the same state,
// that a poster is a member of a returned conversation exactly when
// Epic 13's per-poster read (FreshCurrentMemberships) returns that
// conversation for it. Then: no qualifying conversation is an empty,
// non-nil result; a non-positive maximum age is an error.
//
// Reuses the fixtures of fresh_memberships_test.go (fmOpen, fmReport,
// fmNow, fmMaxAge, ...) and the schema-local placeholders of
// schema_test.go: package store cannot import testkit.
//
// Not here: the freshness predicate's own edge cases beyond the states
// below (fresh_memberships_test.go); the selection view the runner
// builds from this read (internal/connector).

import (
	"context"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"
)

// ifmPosterBot and ifmPosterHuman are csInstance posters whose bot
// flag a poster report sets.
const (
	ifmPosterBot   = csInstance + ":U0SCHEMA03"
	ifmPosterHuman = csInstance + ":U0SCHEMA04"
)

// ifmPosters are every poster a row may seed; the agreement check
// reads each of them through FreshCurrentMemberships.
var ifmPosters = []string{csPoster, csPoster2, ifmPosterBot, ifmPosterHuman, fmPosterOtherInstance}

// ifmFlag applies a poster report setting posterID's bot flag.
func ifmFlag(t *testing.T, s *Store, posterID string, isBot bool) {
	t.Helper()
	if err := s.ApplyPosterReport(context.Background(), posterID, "", &isBot, nil, fmNow.Add(-3*time.Hour)); err != nil {
		t.Fatalf("ApplyPosterReport(%s): %v", posterID, err)
	}
}

// ifmRender renders a read result one line per conversation:
// "<ref> <native-id> <poster>=<flag> ...", the flag being bot, human or
// unknown.
func ifmRender(got []FreshConversationMembers) []string {
	out := make([]string, 0, len(got))
	for _, c := range got {
		parts := []string{c.Ref, c.NativeID}
		for _, m := range c.Members {
			flag := "unknown"
			if m.IsBot != nil {
				flag = map[bool]string{true: "bot", false: "human"}[*m.IsBot]
			}
			parts = append(parts, m.PosterID+"="+flag)
		}
		out = append(out, strings.Join(parts, " "))
	}
	return out
}

// ifmRead reads instance's fresh members at fmNow under fmMaxAge and
// fails on an error or a nil result.
func ifmRead(t *testing.T, s *Store, instance string) []FreshConversationMembers {
	t.Helper()
	got, err := s.InstanceFreshMembers(context.Background(), instance, fmNow, fmMaxAge)
	if err != nil {
		t.Fatalf("InstanceFreshMembers(%s): %v", instance, err)
	}
	if got == nil {
		t.Fatalf("InstanceFreshMembers(%s) = nil, want a non-nil slice", instance)
	}
	return got
}

// ifmAssertAgrees fails unless, for every poster of ifmPosters, the
// conversations of instance whose members in got include it are exactly
// those FreshCurrentMemberships returns for it in instance.
func ifmAssertAgrees(t *testing.T, s *Store, instance string, got []FreshConversationMembers) {
	t.Helper()
	for _, p := range ifmPosters {
		var fromInstance []string
		for _, c := range got {
			for _, m := range c.Members {
				if m.PosterID == p {
					fromInstance = append(fromInstance, c.NativeID)
				}
			}
		}
		perPoster, err := s.FreshCurrentMemberships(context.Background(), p, fmNow, fmMaxAge)
		if err != nil {
			t.Fatalf("FreshCurrentMemberships(%s): %v", p, err)
		}
		var fromPoster []string
		for _, mc := range perPoster {
			if mc.Instance == instance {
				fromPoster = append(fromPoster, mc.NativeID)
			}
		}
		sort.Strings(fromInstance)
		sort.Strings(fromPoster)
		if !reflect.DeepEqual(fromInstance, fromPoster) {
			t.Errorf("poster %s: InstanceFreshMembers puts it in %v, FreshCurrentMemberships in %v; want the same",
				p, fromInstance, fromPoster)
		}
	}
}

// TestInstanceFreshMembers_SnapshotStates: csInstance's fresh members
// at fmNow under fmMaxAge, per snapshot state, agreeing with
// FreshCurrentMemberships for every seeded poster.
func TestInstanceFreshMembers_SnapshotStates(t *testing.T) {
	ago := func(d time.Duration) time.Time { return fmNow.Add(-d) }
	conv1 := csConv + " " + csConvNative
	conv2 := csConv2 + " C0SCHEMA02"
	conv3 := fmConv3 + " " + fmConv3Native
	cases := []struct {
		name string
		seed func(t *testing.T, s *Store)
		want []string
	}{
		{"complete fresh snapshot gives its current members", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
			fmReport(t, s, csConv, fmComplete(csPoster2, csPoster), ago(time.Hour))
		}, []string{conv1 + " " + csPoster + "=unknown " + csPoster2 + "=unknown"}},
		{"complete stale snapshot gives none", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
			fmReport(t, s, csConv, fmComplete(csPoster), ago(fmMaxAge+time.Hour))
		}, nil},
		{"age exactly the maximum is fresh", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
			fmReport(t, s, csConv, fmComplete(csPoster), ago(fmMaxAge))
		}, []string{conv1 + " " + csPoster + "=unknown"}},
		{"age one second past the maximum is stale", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
			fmReport(t, s, csConv, fmComplete(csPoster), ago(fmMaxAge+time.Second))
		}, nil},
		{"never snapshotted conversation gives none", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
		}, nil},
		{"never successfully snapshotted, only a partial report, gives none", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
			fmPartial(t, s, csConv, []string{csPoster}, ago(time.Hour))
		}, nil},
		{"failed attempt after a fresh success keeps the success's members", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
			fmReport(t, s, csConv, fmComplete(csPoster), ago(2*time.Hour))
			fmFailure(t, s, csConv, ago(time.Minute))
		}, []string{conv1 + " " + csPoster + "=unknown"}},
		{"failed attempt after a stale success never refreshes it", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
			fmReport(t, s, csConv, fmComplete(csPoster), ago(fmMaxAge+time.Hour))
			fmFailure(t, s, csConv, ago(time.Minute))
		}, nil},
		{"incomplete fresh snapshot listing the poster gives it", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
			fmReport(t, s, csConv, fmIncomplete(csPoster), ago(time.Hour))
		}, []string{conv1 + " " + csPoster + "=unknown"}},
		{"incomplete fresh snapshot not listing a poster current from an earlier one omits it", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
			fmReport(t, s, csConv, fmComplete(csPoster, csPoster2), ago(2*time.Hour))
			fmReport(t, s, csConv, fmIncomplete(csPoster2), ago(time.Hour))
		}, []string{conv1 + " " + csPoster2 + "=unknown"}},
		{"leaver of a fresh complete snapshot is omitted", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
			fmReport(t, s, csConv, fmComplete(csPoster, csPoster2), ago(2*time.Hour))
			fmReport(t, s, csConv, fmComplete(csPoster2), ago(time.Hour))
		}, []string{conv1 + " " + csPoster2 + "=unknown"}},
		{"fresh conversation whose every member left is absent", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
			fmReport(t, s, csConv, fmComplete(csPoster), ago(2*time.Hour))
			fmReport(t, s, csConv, fmComplete(), ago(time.Hour))
		}, nil},
		{"bot flag true, false and unknown come back as stored", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
			// One flag set before the membership report, one after: a
			// membership report neither sets nor clears a stored flag.
			ifmFlag(t, s, ifmPosterBot, true)
			fmReport(t, s, csConv, fmComplete(csPoster, ifmPosterBot, ifmPosterHuman), ago(time.Hour))
			ifmFlag(t, s, ifmPosterHuman, false)
		}, []string{conv1 + " " + csPoster + "=unknown " + ifmPosterBot + "=bot " + ifmPosterHuman + "=human"}},
		{"conversation no longer included is still read while fresh", func(t *testing.T, s *Store) {
			ctx := context.Background()
			d := func(native string) ConversationDescriptor {
				return ConversationDescriptor{Instance: csInstance, NativeID: native, Kind: roConversationKind}
			}
			if err := s.SyncIncludedConversations(ctx, csInstance, []ConversationDescriptor{d(csConvNative), d("C0SCHEMA02")}); err != nil {
				t.Fatalf("SyncIncludedConversations: %v", err)
			}
			fmReport(t, s, csConv, fmComplete(csPoster), ago(time.Hour))
			fmReport(t, s, csConv2, fmComplete(csPoster2), ago(time.Hour))
			if err := s.SyncIncludedConversations(ctx, csInstance, []ConversationDescriptor{d(csConvNative)}); err != nil {
				t.Fatalf("SyncIncludedConversations: %v", err)
			}
			if c, err := s.GetConversation(ctx, csConv2); err != nil || c.Included {
				t.Fatalf("precondition: GetConversation(%s) = (%+v, %v), want not included", csConv2, c, err)
			}
		}, []string{conv1 + " " + csPoster + "=unknown", conv2 + " " + csPoster2 + "=unknown"}},
		{"another instance's fresh conversations never appear", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
			fmConversation(t, s, fmConvOtherInstance)
			fmReport(t, s, csConv, fmComplete(csPoster), ago(time.Hour))
			fmReport(t, s, fmConvOtherInstance, fmComplete(fmPosterOtherInstance), ago(time.Hour))
		}, []string{conv1 + " " + csPoster + "=unknown"}},
		{"conversations come ordered by reference, members by poster ID", func(t *testing.T, s *Store) {
			for _, ref := range []string{fmConv3, csConv2, csConv} {
				fmConversation(t, s, ref)
			}
			fmReport(t, s, fmConv3, fmComplete(ifmPosterBot, csPoster2, csPoster), ago(time.Hour))
			fmReport(t, s, csConv2, fmComplete(csPoster), ago(fmMaxAge+time.Hour)) // stale: absent
			fmReport(t, s, csConv, fmComplete(csPoster2, csPoster), ago(time.Hour))
		}, []string{
			conv1 + " " + csPoster + "=unknown " + csPoster2 + "=unknown",
			conv3 + " " + csPoster + "=unknown " + csPoster2 + "=unknown " + ifmPosterBot + "=unknown",
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, _ := fmOpen(t)
			tc.seed(t, s)
			got := ifmRead(t, s, csInstance)
			if r := ifmRender(got); !reflect.DeepEqual(r, append([]string{}, tc.want...)) {
				t.Fatalf("InstanceFreshMembers(%s) =\n  %q\nwant\n  %q", csInstance, r, tc.want)
			}
			ifmAssertAgrees(t, s, csInstance, got)
			ifmAssertAgrees(t, s, csInstanceOther, ifmRead(t, s, csInstanceOther))
		})
	}
}

// TestInstanceFreshMembers_PerInstanceIsolation: each instance reads
// only its own conversations, and an instance with none reads empty.
func TestInstanceFreshMembers_PerInstanceIsolation(t *testing.T) {
	s, _ := fmOpen(t)
	at := fmNow.Add(-time.Hour)
	fmConversation(t, s, csConv)
	fmConversation(t, s, fmConvOtherInstance)
	fmReport(t, s, csConv, fmComplete(csPoster), at)
	fmReport(t, s, fmConvOtherInstance, fmComplete(fmPosterOtherInstance), at)

	for _, tc := range []struct {
		instance string
		want     []string
	}{
		{csInstance, []string{csConv + " " + csConvNative + " " + csPoster + "=unknown"}},
		{csInstanceOther, []string{fmConvOtherInstance + " " + csConvNative + " " + fmPosterOtherInstance + "=unknown"}},
		{"absent", []string{}},
	} {
		if got := ifmRender(ifmRead(t, s, tc.instance)); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("InstanceFreshMembers(%s) = %q, want %q", tc.instance, got, tc.want)
		}
	}
}

// TestInstanceFreshMembers_EmptyIsNotAnError: an empty store, and a
// store whose only conversation is stale, read as an empty non-nil
// result with no error.
func TestInstanceFreshMembers_EmptyIsNotAnError(t *testing.T) {
	for _, tc := range []struct {
		name string
		seed func(t *testing.T, s *Store)
	}{
		{"empty store", func(*testing.T, *Store) {}},
		{"only a stale conversation", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
			fmReport(t, s, csConv, fmComplete(csPoster), fmNow.Add(-fmMaxAge-time.Hour))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, _ := fmOpen(t)
			tc.seed(t, s)
			if got := ifmRead(t, s, csInstance); len(got) != 0 {
				t.Fatalf("InstanceFreshMembers = %+v, want empty", got)
			}
		})
	}
}

// TestInstanceFreshMembers_NonPositiveMaxAgeIsAnError: a zero or
// negative maximum age is refused, even over a fresh snapshot.
func TestInstanceFreshMembers_NonPositiveMaxAgeIsAnError(t *testing.T) {
	s, _ := fmOpen(t)
	fmConversation(t, s, csConv)
	fmReport(t, s, csConv, fmComplete(csPoster), fmNow.Add(-time.Hour))
	for _, maxAge := range []time.Duration{0, -time.Second} {
		t.Run(fmt.Sprintf("maxAge %v", maxAge), func(t *testing.T) {
			if got, err := s.InstanceFreshMembers(context.Background(), csInstance, fmNow, maxAge); err == nil {
				t.Fatalf("InstanceFreshMembers = (%+v, nil), want an error", got)
			}
		})
	}
}
