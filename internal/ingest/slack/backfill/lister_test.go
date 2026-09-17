package backfill_test

// Unit tests for backfill.ParseChannelListing.
//
// Same discipline as parser_test.go: no subprocess, no network. The
// production ExecChannelLister spawns slackdump and hands the raw bytes
// to ParseChannelListing; these tests drive ParseChannelListing directly
// with canned payloads that mimic the two shapes slackdump is known to
// emit (top-level array; {"channels":[...]} envelope) and stress the
// tolerance guarantees the lister comment promises.

import (
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/ingest/slack"
	"github.com/gabemahoney/recall/internal/ingest/slack/backfill"
)

// Fixture identifiers — SR-10.1 safe (do not overlap with the testkit
// corpus deny-set).
const (
	lxPublicID    = "CLXPUB1"
	lxPublicName  = "lister-public"
	lxPrivateID   = "GLXPRV1"
	lxPrivateName = "lister-private"
	lxGroupID     = "GLXGRP1"
	lxGroupName   = "lister-group"
	lxDMID        = "DLXDM01"
	lxMPDMID      = "GLXMPD1"
	lxNoIDName    = "lister-nameless"
	lxKindTypedID = "CLXTYP1"
	lxKindTypedNm = "lister-kind-typed"
)

// arrayPayload is a top-level JSON array — the primary shape slackdump
// emits from `list channels -format json`.
const arrayPayload = `[
  {"id":"CLXPUB1","name":"lister-public","is_channel":true},
  {"id":"GLXPRV1","name":"lister-private","is_group":true,"is_private":true},
  {"id":"DLXDM01","name":"","is_im":true},
  {"id":"GLXMPD1","name":"","is_mpim":true}
]`

// envelopePayload is the fallback shape ParseChannelListing accepts:
// an object whose "channels" key holds the array.
const envelopePayload = `{"ok":true,"channels":[
  {"id":"CLXPUB1","name":"lister-public","is_channel":true},
  {"id":"DLXDM01","is_im":true}
]}`

// mixedTolerancePayload exercises: missing id (skip), malformed record
// (non-object; skip), explicit "type" string kind (honoured), private
// via boolean flag, and an unknown_future_field (ignored).
const mixedTolerancePayload = `[
  {"id":"CLXPUB1","name":"lister-public","is_channel":true,"unknown_future_field":123},
  {"name":"lister-nameless","is_channel":true},
  "not-an-object",
  {"id":"CLXTYP1","name":"lister-kind-typed","type":"group"},
  {"id":"GLXPRV1","name":"lister-private","is_private":true}
]`

// findByID returns the channel with the given ID, or a zero Channel +
// false if absent. Keeps the assertions readable.
func findByID(chs []slack.Channel, id string) (slack.Channel, bool) {
	for _, c := range chs {
		if c.ID == id {
			return c, true
		}
	}
	return slack.Channel{}, false
}

// TestParseChannelListing is the compact table-driven surface. Each
// case is a single payload with expected post-parse invariants.
func TestParseChannelListing(t *testing.T) {
	t.Parallel()

	type check struct {
		id      string
		present bool
		kind    slack.ChannelKind
	}

	cases := []struct {
		name     string
		payload  string
		wantLen  int
		checks   []check
		absentID []string // must NOT be in output
	}{
		{
			name:    "top-level array with DM+MPDM dropped",
			payload: arrayPayload,
			wantLen: 2,
			checks: []check{
				{lxPublicID, true, slack.KindPublicChannel},
				{lxPrivateID, true, slack.KindPrivateChannel},
			},
			absentID: []string{lxDMID, lxMPDMID},
		},
		{
			name:    "envelope shape with DM dropped",
			payload: envelopePayload,
			wantLen: 1,
			checks: []check{
				{lxPublicID, true, slack.KindPublicChannel},
			},
			absentID: []string{lxDMID},
		},
		{
			name:    "tolerance: missing-id and malformed record skipped, kind classification honoured",
			payload: mixedTolerancePayload,
			wantLen: 3,
			checks: []check{
				{lxPublicID, true, slack.KindPublicChannel},
				{lxKindTypedID, true, slack.KindPrivateChannel}, // "type":"group" → KindPrivateChannel
				{lxPrivateID, true, slack.KindPrivateChannel},
			},
		},
		{
			name:    "empty payload → nil slice, nil error",
			payload: "   \n\t  ",
			wantLen: 0,
		},
		{
			name:    "empty array → empty slice",
			payload: "[]",
			wantLen: 0,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := backfill.ParseChannelListing([]byte(tc.payload))
			if err != nil {
				t.Fatalf("ParseChannelListing: unexpected err: %v", err)
			}
			if len(got) != tc.wantLen {
				t.Fatalf("ParseChannelListing: len=%d, want %d; got=%v", len(got), tc.wantLen, got)
			}
			for _, c := range tc.checks {
				ch, ok := findByID(got, c.id)
				if ok != c.present {
					t.Fatalf("channel %s present=%v, want %v (got=%v)", c.id, ok, c.present, got)
				}
				if !ok {
					continue
				}
				if ch.Kind != c.kind {
					t.Fatalf("channel %s: Kind=%q, want %q", c.id, ch.Kind, c.kind)
				}
			}
			for _, id := range tc.absentID {
				if _, ok := findByID(got, id); ok {
					t.Fatalf("channel %s must be absent (DM/MPDM filter); got %v", id, got)
				}
			}
			// Belt-and-suspenders: nothing IsDM ever survives ParseChannelListing.
			for _, ch := range got {
				if ch.Kind.IsDM() {
					t.Fatalf("ParseChannelListing returned a DM/MPDM channel: %+v", ch)
				}
			}
		})
	}
}

// TestParseChannelListing_UnrecognisedShape confirms an unrecognised
// top-level (not an array, not an object with a "channels" key) still
// returns without panicking. A JSON literal `null` unmarshals into
// []json.RawMessage as nil — so it's the "nothing to iterate" shape.
// A JSON scalar (not array, not object) is a hard error.
func TestParseChannelListing_UnrecognisedShape(t *testing.T) {
	t.Parallel()
	// A JSON scalar is neither an array nor an object.
	got, err := backfill.ParseChannelListing([]byte(`42`))
	if err == nil {
		t.Fatalf("expected error for scalar payload, got nil (channels=%v)", got)
	}
	if !strings.Contains(err.Error(), "ParseChannelListing") {
		t.Fatalf("error should identify the parser: %v", err)
	}
	// An object without a "channels" key returns empty + nil error — the
	// parser cannot know the shape but has nothing to iterate.
	got2, err2 := backfill.ParseChannelListing([]byte(`{"other":[]}`))
	if err2 != nil {
		t.Fatalf("unexpected error for object without channels key: %v", err2)
	}
	if len(got2) != 0 {
		t.Fatalf("expected empty slice for object without channels key, got %v", got2)
	}
}
