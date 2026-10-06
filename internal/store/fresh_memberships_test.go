package store

// Scope: the fresh-membership read of connector_state.go
// (FreshCurrentMemberships, SR-12.2, SR-12.3) and its read-only twin
// (WithReadOnlyRecords / ReadOnlyRecords in readonly.go). One table of
// snapshot states, each built through Epic 9's membership apply APIs
// with explicit timestamps, read through both the *Store method and the
// read-only records of the same state directory, which must agree: a
// complete or incomplete fresh snapshot listing the poster counts; a
// stale, never-successful, not-listing or left one does not; a failed
// attempt never refreshes freshness; the age boundary (age == max is
// fresh, anything past it, even by a fraction of a second, is stale);
// a partial report's rows count only while the older success is fresh;
// other posters' memberships never leak. Then: no caching across an
// applied change, a non-positive maximum age is an error, and the
// read-only twin reads a missing or pre-connector database as empty
// and writes nothing.
//
// Package store, so the schema-test seams (openStoreBAt,
// rawOpenMigratedTo, csSeedVersion6, roDBFile, roAssertFileUnchanged)
// are available. Values are the schema-local placeholders of
// schema_test.go: package store cannot import testkit.
//
// Not here: the row mechanics of a partial report
// (connector_store_test.go); caller resolution and the visible set built
// on this read (internal/core).

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
)

const (
	// fmMaxAge is the maximum snapshot age every row reads with.
	fmMaxAge = 24 * time.Hour
	// fmConv3Native is a third conversation of csInstance.
	fmConv3Native = "C0SCHEMA03"
	fmConv3       = csInstance + ":" + fmConv3Native
	// fmPosterOtherInstance is the poster of csInstanceOther with the
	// same native ID as csPoster.
	fmPosterOtherInstance = csInstanceOther + ":" + csPosterNative
	fmConvOtherInstance   = csInstanceOther + ":" + csConvNative
)

// fmNow is the read time of every row: a whole second, so explicit
// offsets land exactly on stored (second-resolution) snapshot times.
var fmNow = time.Unix(1_700_000_000, 0).UTC()

var (
	fmA     = MemberConversation{Instance: csInstance, NativeID: csConvNative}
	fmB     = MemberConversation{Instance: csInstance, NativeID: "C0SCHEMA02"}
	fmThird = MemberConversation{Instance: csInstance, NativeID: fmConv3Native}
)

// fmOpen opens a fresh store in an owned temp state directory.
func fmOpen(t *testing.T) (*Store, string) {
	t.Helper()
	dir := t.TempDir()
	s := openStoreBAt(t, dir)
	t.Cleanup(func() { _ = s.Close() })
	return s, dir
}

// fmConversation stores the conversation ref (instance:native).
func fmConversation(t *testing.T, s *Store, ref string) {
	t.Helper()
	instance, native, _ := strings.Cut(ref, ":")
	if err := s.UpsertConversation(context.Background(), ConversationDescriptor{
		Instance: instance, NativeID: native, Kind: roConversationKind,
	}); err != nil {
		t.Fatalf("UpsertConversation(%s): %v", ref, err)
	}
}

// fmReport applies a successful membership report at `at`.
func fmReport(t *testing.T, s *Store, ref string, in MembershipInput, at time.Time) {
	t.Helper()
	if _, err := s.ApplyMembershipReport(context.Background(), ref, in, at); err != nil {
		t.Fatalf("ApplyMembershipReport(%s): %v", ref, err)
	}
}

// fmPartial applies a partial membership report (a failed attempt) at `at`.
func fmPartial(t *testing.T, s *Store, ref string, members []string, at time.Time) {
	t.Helper()
	if _, err := s.ApplyPartialMembershipReport(context.Background(), ref,
		MembershipInput{Members: members}, "rate_limited", at); err != nil {
		t.Fatalf("ApplyPartialMembershipReport(%s): %v", ref, err)
	}
}

// fmFailure records a failed snapshot attempt at `at`.
func fmFailure(t *testing.T, s *Store, ref string, at time.Time) {
	t.Helper()
	if err := s.RecordMembershipFailure(context.Background(), ref, "rate_limited", at); err != nil {
		t.Fatalf("RecordMembershipFailure(%s): %v", ref, err)
	}
}

func fmComplete(members ...string) MembershipInput {
	return MembershipInput{Members: members, Complete: true}
}

func fmIncomplete(members ...string) MembershipInput {
	return MembershipInput{Members: members}
}

// fmSame reports whether got and want hold the same keys in the same
// order; nil and empty are the same.
func fmSame(got, want []MemberConversation) bool {
	if len(got) == 0 && len(want) == 0 {
		return true
	}
	return reflect.DeepEqual(got, want)
}

// fmRead reads posterID's fresh memberships at now under fmMaxAge
// through the *Store method and through the read-only records of dir,
// fails unless both agree, and returns the result.
func fmRead(t *testing.T, s *Store, dir, posterID string, now time.Time) []MemberConversation {
	t.Helper()
	ctx := context.Background()
	got, err := s.FreshCurrentMemberships(ctx, posterID, now, fmMaxAge)
	if err != nil {
		t.Fatalf("Store.FreshCurrentMemberships: %v", err)
	}
	var ro []MemberConversation
	if err := WithReadOnlyRecords(ctx, dir, func(ctx context.Context, r ReadOnlyRecords) error {
		var err error
		ro, err = r.FreshCurrentMemberships(ctx, posterID, now, fmMaxAge)
		return err
	}); err != nil {
		t.Fatalf("ReadOnlyRecords.FreshCurrentMemberships: %v", err)
	}
	if !fmSame(ro, got) {
		t.Fatalf("read-only records = %+v, store = %+v; want the same", ro, got)
	}
	return got
}

// TestFreshCurrentMemberships_SnapshotStates: csPoster's fresh current
// memberships at fmNow (or a row's own now) under fmMaxAge, per
// snapshot state.
func TestFreshCurrentMemberships_SnapshotStates(t *testing.T) {
	ago := func(d time.Duration) time.Time { return fmNow.Add(-d) }
	cases := []struct {
		name string
		seed func(t *testing.T, s *Store)
		now  time.Time // zero = fmNow
		want []MemberConversation
	}{
		{"complete fresh snapshot listing the poster is returned", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
			fmReport(t, s, csConv, fmComplete(csPoster), ago(time.Hour))
		}, time.Time{}, []MemberConversation{fmA}},
		{"complete stale snapshot listing the poster is not", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
			fmReport(t, s, csConv, fmComplete(csPoster), ago(fmMaxAge+time.Hour))
		}, time.Time{}, nil},
		{"incomplete fresh snapshot listing the poster is returned", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
			fmReport(t, s, csConv, fmIncomplete(csPoster), ago(time.Hour))
		}, time.Time{}, []MemberConversation{fmA}},
		{"incomplete fresh snapshot not listing a poster current from an earlier snapshot is not", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
			fmReport(t, s, csConv, fmComplete(csPoster, csPoster2), ago(2*time.Hour))
			fmReport(t, s, csConv, fmIncomplete(csPoster2), ago(time.Hour))
		}, time.Time{}, nil},
		{"incomplete fresh snapshot confirming the poster absent is not", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
			fmReport(t, s, csConv, fmComplete(csPoster), ago(2*time.Hour))
			fmReport(t, s, csConv, MembershipInput{Members: []string{csPoster2}, NonMembers: []string{csPoster}}, ago(time.Hour))
		}, time.Time{}, nil},
		{"never snapshotted conversation is not", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
		}, time.Time{}, nil},
		{"never successfully snapshotted, only a partial report listing the poster, is not", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
			fmPartial(t, s, csConv, []string{csPoster}, ago(time.Hour))
		}, time.Time{}, nil},
		{"failed attempt after an older fresh success: freshness follows the success, returned", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
			fmReport(t, s, csConv, fmComplete(csPoster), ago(2*time.Hour))
			fmFailure(t, s, csConv, ago(time.Minute))
		}, time.Time{}, []MemberConversation{fmA}},
		{"failed attempt after an older stale success never refreshes it, not returned", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
			fmReport(t, s, csConv, fmComplete(csPoster), ago(fmMaxAge+time.Hour))
			fmFailure(t, s, csConv, ago(time.Minute))
		}, time.Time{}, nil},
		{"former member (leaver) of a fresh complete snapshot is not", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
			fmReport(t, s, csConv, fmComplete(csPoster, csPoster2), ago(2*time.Hour))
			fmReport(t, s, csConv, fmComplete(csPoster2), ago(time.Hour))
		}, time.Time{}, nil},
		{"age exactly the maximum is fresh", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
			fmReport(t, s, csConv, fmComplete(csPoster), ago(fmMaxAge))
		}, time.Time{}, []MemberConversation{fmA}},
		{"age one second past the maximum is stale", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
			fmReport(t, s, csConv, fmComplete(csPoster), ago(fmMaxAge+time.Second))
		}, time.Time{}, nil},
		{"sub-second now: age half a second past the maximum is stale", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
			fmReport(t, s, csConv, fmComplete(csPoster), ago(fmMaxAge))
		}, fmNow.Add(500 * time.Millisecond), nil},
		{"sub-second now: age half a second under the maximum is fresh", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
			fmReport(t, s, csConv, fmComplete(csPoster), ago(fmMaxAge-time.Second))
		}, fmNow.Add(500 * time.Millisecond), []MemberConversation{fmA}},
		{"partial report listing the poster while the older success is fresh is returned", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
			fmReport(t, s, csConv, fmComplete(csPoster2), ago(2*time.Hour))
			fmPartial(t, s, csConv, []string{csPoster2, csPoster}, ago(time.Hour))
		}, time.Time{}, []MemberConversation{fmA}},
		{"partial report listing the poster while the older success is stale is not", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
			fmReport(t, s, csConv, fmComplete(csPoster2), ago(fmMaxAge+time.Hour))
			fmPartial(t, s, csConv, []string{csPoster}, ago(time.Hour))
		}, time.Time{}, nil},
		{"partial report omitting the poster while the older success is fresh is not", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
			fmReport(t, s, csConv, fmComplete(csPoster), ago(2*time.Hour))
			fmPartial(t, s, csConv, []string{csPoster2}, ago(time.Hour))
		}, time.Time{}, nil},
		{"other posters' fresh memberships are never returned", func(t *testing.T, s *Store) {
			fmConversation(t, s, csConv)
			fmConversation(t, s, csConv2)
			fmConversation(t, s, fmConvOtherInstance)
			fmReport(t, s, csConv, fmComplete(csPoster2), ago(time.Hour))
			fmReport(t, s, fmConvOtherInstance, fmComplete(fmPosterOtherInstance), ago(time.Hour))
			fmReport(t, s, csConv2, fmComplete(csPoster, csPoster2), ago(time.Hour))
		}, time.Time{}, []MemberConversation{fmB}},
		{"several fresh conversations come ordered by reference", func(t *testing.T, s *Store) {
			for _, ref := range []string{fmConv3, csConv2, csConv} {
				fmConversation(t, s, ref)
				fmReport(t, s, ref, fmComplete(csPoster), ago(time.Hour))
			}
		}, time.Time{}, []MemberConversation{fmA, fmB, fmThird}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, dir := fmOpen(t)
			tc.seed(t, s)
			now := tc.now
			if now.IsZero() {
				now = fmNow
			}
			if got := fmRead(t, s, dir, csPoster, now); !fmSame(got, tc.want) {
				t.Fatalf("FreshCurrentMemberships(%s) = %+v, want %+v", csPoster, got, tc.want)
			}
		})
	}
}

// TestFreshCurrentMemberships_NotCached: an applied join, leave and
// rejoin each show in the very next read at the same now.
func TestFreshCurrentMemberships_NotCached(t *testing.T) {
	s, dir := fmOpen(t)
	fmConversation(t, s, csConv)
	steps := []struct {
		name    string
		members MembershipInput
		want    []MemberConversation
	}{
		{"before the poster joins", fmComplete(csPoster2), nil},
		{"after the poster joins", fmComplete(csPoster2, csPoster), []MemberConversation{fmA}},
		{"after the poster leaves", fmComplete(csPoster2), nil},
		{"after the poster rejoins", fmComplete(csPoster), []MemberConversation{fmA}},
	}
	for i, st := range steps {
		fmReport(t, s, csConv, st.members, fmNow.Add(time.Duration(i-len(steps))*time.Minute))
		if got := fmRead(t, s, dir, csPoster, fmNow); !fmSame(got, st.want) {
			t.Fatalf("%s: FreshCurrentMemberships = %+v, want %+v", st.name, got, st.want)
		}
	}
}

// TestFreshCurrentMemberships_NonPositiveMaxAgeIsAnError: a zero or
// negative maximum age is refused by the store method, the read-only
// records and their zero value alike.
func TestFreshCurrentMemberships_NonPositiveMaxAgeIsAnError(t *testing.T) {
	ctx := context.Background()
	s, dir := fmOpen(t)
	fmConversation(t, s, csConv)
	fmReport(t, s, csConv, fmComplete(csPoster), fmNow.Add(-time.Hour))
	for _, maxAge := range []time.Duration{0, -time.Second} {
		t.Run(fmt.Sprintf("maxAge %v", maxAge), func(t *testing.T) {
			if got, err := s.FreshCurrentMemberships(ctx, csPoster, fmNow, maxAge); err == nil {
				t.Errorf("Store: (%+v, nil), want an error", got)
			}
			if err := WithReadOnlyRecords(ctx, dir, func(ctx context.Context, r ReadOnlyRecords) error {
				if got, err := r.FreshCurrentMemberships(ctx, csPoster, fmNow, maxAge); err == nil {
					t.Errorf("ReadOnlyRecords: (%+v, nil), want an error", got)
				}
				return nil
			}); err != nil {
				t.Fatalf("WithReadOnlyRecords: %v", err)
			}
			if got, err := (ReadOnlyRecords{}).FreshCurrentMemberships(ctx, csPoster, fmNow, maxAge); err == nil {
				t.Errorf("zero ReadOnlyRecords: (%+v, nil), want an error", got)
			}
		})
	}
}

// fmAssertEmptyRecords fails unless r reads as an empty database: no
// fresh memberships and every poster unknown.
func fmAssertEmptyRecords(t *testing.T, ctx context.Context, r ReadOnlyRecords) {
	t.Helper()
	got, err := r.FreshCurrentMemberships(ctx, csPoster, fmNow, fmMaxAge)
	if err != nil || len(got) != 0 {
		t.Errorf("FreshCurrentMemberships = (%+v, %v), want empty and no error", got, err)
	}
	if p, err := r.GetPoster(ctx, csPoster); !errors.Is(err, ErrNotFound) {
		t.Errorf("GetPoster = (%+v, %v), want ErrNotFound", p, err)
	}
}

func TestWithReadOnlyRecords_MissingDatabaseReadsEmptyAndCreatesNothing(t *testing.T) {
	cases := []struct {
		name     string
		stateDir func(t *testing.T) string
	}{
		{"empty state directory", func(t *testing.T) string { return t.TempDir() }},
		{"absent state directory", func(t *testing.T) string { return filepath.Join(t.TempDir(), "absent") }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			dir := tc.stateDir(t)
			before, _ := os.ReadDir(dir)

			calls := 0
			if err := WithReadOnlyRecords(ctx, dir, func(ctx context.Context, r ReadOnlyRecords) error {
				calls++
				fmAssertEmptyRecords(t, ctx, r)
				return nil
			}); err != nil {
				t.Fatalf("WithReadOnlyRecords: %v", err)
			}
			if calls != 1 {
				t.Fatalf("fn called %d times, want once", calls)
			}

			after, err := os.ReadDir(dir)
			if err != nil && !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("ReadDir: %v", err)
			}
			if !reflect.DeepEqual(after, before) {
				t.Fatalf("state directory changed: %v, want %v", after, before)
			}
		})
	}
}

func TestWithReadOnlyRecords_PreConnectorDatabaseReadsEmptyAndIsUntouched(t *testing.T) {
	cases := []struct {
		name    string
		version int
		build   func(t *testing.T, dir string)
	}{
		{"237ea59 schema (version 6) with rows in every table", 6, func(t *testing.T, dir string) {
			db := rawOpenMigratedTo(t, dir, 6)
			csSeedVersion6(t, db)
			if err := db.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		}},
		{"version 7 (posters table, no memberships)", 7, func(t *testing.T, dir string) {
			if err := rawOpenMigratedTo(t, dir, 7).Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		}},
		{"empty file (version 0)", 0, func(t *testing.T, dir string) {
			if err := os.WriteFile(config.DBPath(dir), nil, 0o600); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			tc.build(t, dir)
			before, version := roDBFile(t, dir)
			if version != tc.version {
				t.Fatalf("precondition: user_version = %d, want %d", version, tc.version)
			}

			calls := 0
			if err := WithReadOnlyRecords(ctx, dir, func(ctx context.Context, r ReadOnlyRecords) error {
				calls++
				fmAssertEmptyRecords(t, ctx, r)
				return nil
			}); err != nil {
				t.Fatalf("WithReadOnlyRecords: %v", err)
			}
			if calls != 1 {
				t.Fatalf("fn called %d times, want once", calls)
			}
			roAssertFileUnchanged(t, dir, before, tc.version)
		})
	}
}

// TestWithReadOnlyRecords_ErrorsAndPosterParity: fn's error comes back
// as is, over a populated and over a missing database; a file that is
// not a database is an error and fn is not called; GetPoster reads the
// same poster as the store method.
func TestWithReadOnlyRecords_ErrorsAndPosterParity(t *testing.T) {
	ctx := context.Background()
	errFromFn := errors.New("fn failed")

	s, dir := fmOpen(t)
	isBot := true
	if err := s.ApplyPosterReport(ctx, csPoster, "Schema Poster", &isBot, nil, fmNow); err != nil {
		t.Fatalf("ApplyPosterReport: %v", err)
	}
	want, err := s.GetPoster(ctx, csPoster)
	if err != nil {
		t.Fatalf("Store.GetPoster: %v", err)
	}
	if err := WithReadOnlyRecords(ctx, dir, func(ctx context.Context, r ReadOnlyRecords) error {
		got, err := r.GetPoster(ctx, csPoster)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("ReadOnlyRecords.GetPoster = (%+v, %v), want (%+v, nil)", got, err, want)
		}
		if p, err := r.GetPoster(ctx, csPoster2); !errors.Is(err, ErrNotFound) {
			t.Errorf("ReadOnlyRecords.GetPoster(unknown) = (%+v, %v), want ErrNotFound", p, err)
		}
		return errFromFn
	}); err != errFromFn {
		t.Fatalf("populated database: WithReadOnlyRecords err = %v, want fn's error as is", err)
	}

	missing := t.TempDir()
	if err := WithReadOnlyRecords(ctx, missing, func(context.Context, ReadOnlyRecords) error {
		return errFromFn
	}); err != errFromFn {
		t.Fatalf("missing database: WithReadOnlyRecords err = %v, want fn's error as is", err)
	}

	junkDir := t.TempDir()
	junk := make([]byte, 4096)
	copy(junk, "this file is not a database")
	if err := os.WriteFile(config.DBPath(junkDir), junk, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	called := false
	err = WithReadOnlyRecords(ctx, junkDir, func(context.Context, ReadOnlyRecords) error {
		called = true
		return nil
	})
	if err == nil || called {
		t.Fatalf("not a database: WithReadOnlyRecords err = %v, fn called %v; want an error and fn not called", err, called)
	}
}
