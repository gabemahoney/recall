package slackconn

// Posters and the directory of current names. See the
// package comment's "Posters, attribution and mentions" section for the
// rules; this file holds the lookups, the directory and Posters.
//
// # The directory
//
// The connector keeps, in memory, what users.info and bots.info last
// answered for each ID: a user's current name (by the precedence) and
// its bot and gone flags; a bot's name, deleted flag and user. The
// author-name step (mapping.go) and the render step (mentions.go) read
// it, and look an ID up only when the directory has no answer for it.
// It is refreshed only by Posters: a full poster refresh (once per
// poster refresh period) looks every requested ID up again, so a rename
// shows from that refresh on; an observed refresh looks up only the IDs
// the directory has no answer for. A failed lookup leaves the
// directory's previous answer, if any, in place and is not repeated
// within the cycle; the next cycle may try again. Nothing is persisted:
// after a restart the first cycle's full refresh fills the directory.

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"sync"

	"github.com/gabemahoney/recall/internal/ingest"
)

// UnattributedAuthor is the native author ID of a message that carries
// neither a user nor a bot ID (and is not skipped): poster
// `<instance>:unattributed`. Slack IDs are upper case, so it never
// names a Slack user or bot. It is never looked up and never reported.
const UnattributedAuthor = "unattributed"

// UserInfo is the part of a users.info user the connector reads.
type UserInfo struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	RealName string `json:"real_name"`
	Deleted  bool   `json:"deleted"`
	// IsBot is is_bot: nil when the answer carries no is_bot (or a null
	// one), so an absent flag stays unknown (BotFlag) and is never read
	// as false.
	IsBot   *bool `json:"is_bot"`
	Profile struct {
		DisplayName string `json:"display_name"`
		RealName    string `json:"real_name"`
	} `json:"profile"`
}

// BotFlag is the user's bot flag: true or false as is_bot says, unknown
// when the answer carries no is_bot. An unknown flag is never a bot.
func (u UserInfo) BotFlag() ingest.Flag {
	if u.IsBot == nil {
		return ingest.FlagUnknown
	}
	return ingest.FlagOf(*u.IsBot)
}

// CurrentName is the user's name by the precedence: the
// display name, then the real name (the profile's, else the top-level
// one), then the username, skipping empty and whitespace-only values.
// "" means unknown.
func (u UserInfo) CurrentName() string {
	for _, v := range []string{u.Profile.DisplayName, u.Profile.RealName, u.RealName, u.Name} {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

// BotInfo is the part of a bots.info bot the connector reads.
type BotInfo struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	Deleted bool   `json:"deleted"`
	// UserID is the bot's user, or "" when Slack reports none.
	UserID string `json:"user_id"`
}

// UserInfo calls users.info for one user.
func (c *Client) UserInfo(ctx context.Context, id string) (UserInfo, error) {
	var out struct {
		User UserInfo `json:"user"`
	}
	if err := c.Call(ctx, MethodUsersInfo, url.Values{"user": {id}}, &out); err != nil {
		return UserInfo{}, err
	}
	if out.User.ID != id {
		return UserInfo{}, &ingest.Error{Class: ingest.ClassMalformedSource, Detail: MethodUsersInfo + ": answer names another user"}
	}
	return out.User, nil
}

// BotInfo calls bots.info for one bot.
func (c *Client) BotInfo(ctx context.Context, id string) (BotInfo, error) {
	var out struct {
		Bot BotInfo `json:"bot"`
	}
	if err := c.Call(ctx, MethodBotsInfo, url.Values{"bot": {id}}, &out); err != nil {
		return BotInfo{}, err
	}
	if out.Bot.ID != id {
		return BotInfo{}, &ingest.Error{Class: ingest.ClassMalformedSource, Detail: MethodBotsInfo + ": answer names another bot"}
	}
	return out.Bot, nil
}

// isBotID reports whether a native poster ID is a Slack bot ID (B…),
// looked up through bots.info; any other ID is a user ID (U… or W…),
// looked up through users.info.
func isBotID(id string) bool { return strings.HasPrefix(id, "B") }

// abortsLookup applies only to a lookup request's error, never to a selection
// or instance-recovery error. An answered failure, including an internal-code
// answer, says the ID could not be resolved. Transport failures say nothing.
func abortsLookup(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return true
	}
	switch ingest.ClassOf(err) {
	case ingest.ClassAuth, ingest.ClassRateLimited:
		return true
	case ingest.ClassSourceUnavailable:
		var api *APIError
		return !errors.As(err, &api) || api.Status == 0 || api.Status >= 500 || api.Code == ""
	}
	return false
}

type lookupPurpose uint8

const (
	lookupForFetch lookupPurpose = iota
	lookupForPosters
)

// lookup shares selection and failure handling without changing a Fetch's
// conversation route. Only Posters may wait for lookup-method holds. false
// with no error is an answered failed ID, which the directory caches.
func (c *Connector) lookup(ctx context.Context, id, method string, purpose lookupPurpose, run func(*Client) error) (bool, error) {
	tried := map[*reader]bool{}
	for {
		r, err := c.selectReader(ctx, id, false, method, nil, tried, purpose == lookupForPosters)
		if err != nil {
			return false, err
		}
		err = run(r.client)
		if ctx.Err() != nil {
			return false, r.client.contextError(method, ctx.Err())
		}
		if c.readerOutcome(r, method, id, err, false) {
			tried[r] = true
			continue
		}
		if err != nil {
			if abortsLookup(ctx, err) {
				return false, err
			}
			return false, nil
		}
		return true, nil
	}
}

// directory is the in-memory directory of current names (see the file
// comment). Safe for concurrent use.
type directory struct {
	mu    sync.Mutex
	users map[string]UserInfo
	bots  map[string]BotInfo
	// failed holds the IDs (user or bot) whose lookup failed this
	// cycle, so it is not repeated until the next cycle.
	failed map[string]bool
}

func newDirectory() *directory {
	return &directory{users: map[string]UserInfo{}, bots: map[string]BotInfo{}, failed: map[string]bool{}}
}

// startCycle forgets the previous cycle's failed lookups.
func (d *directory) startCycle() {
	d.mu.Lock()
	d.failed = map[string]bool{}
	d.mu.Unlock()
}

// user looks a user up: from the directory unless force, else through
// users.info. ok is false when the directory has no answer and the
// lookup failed (now or earlier this cycle). err is set only when the
// lookup failed in a way that says nothing about the user
// (abortsLookup).
func (c *Connector) user(ctx context.Context, id string, force bool, purpose lookupPurpose) (u UserInfo, ok bool, err error) {
	if err := c.ensureUsable(ctx); err != nil {
		return UserInfo{}, false, err
	}
	d := c.dir
	d.mu.Lock()
	u, ok = d.users[id]
	failed := d.failed[id]
	d.mu.Unlock()
	if (ok && !force) || failed {
		return u, ok, nil
	}
	var got UserInfo
	resolved, err := c.lookup(ctx, id, MethodUsersInfo, purpose, func(client *Client) error {
		var err error
		got, err = client.UserInfo(ctx, id)
		return err
	})
	if err != nil {
		return UserInfo{}, false, err
	}
	if !resolved {
		d.mu.Lock()
		d.failed[id] = true
		d.mu.Unlock()
		return u, false, nil
	}
	d.mu.Lock()
	d.users[id] = got
	d.mu.Unlock()
	return got, true, nil
}

// bot looks a bot up, as user does for users.
func (c *Connector) bot(ctx context.Context, id string, force bool, purpose lookupPurpose) (b BotInfo, ok bool, err error) {
	if err := c.ensureUsable(ctx); err != nil {
		return BotInfo{}, false, err
	}
	d := c.dir
	d.mu.Lock()
	b, ok = d.bots[id]
	failed := d.failed[id]
	d.mu.Unlock()
	if (ok && !force) || failed {
		return b, ok, nil
	}
	var got BotInfo
	resolved, err := c.lookup(ctx, id, MethodBotsInfo, purpose, func(client *Client) error {
		var err error
		got, err = client.BotInfo(ctx, id)
		return err
	})
	if err != nil {
		return BotInfo{}, false, err
	}
	if !resolved {
		d.mu.Lock()
		d.failed[id] = true
		d.mu.Unlock()
		return b, false, nil
	}
	d.mu.Lock()
	d.bots[id] = got
	d.mu.Unlock()
	return got, true, nil
}

// userName returns the directory's current name of a user, looking the
// user up when the directory has no answer. "" means unknown: no name,
// or a failed lookup.
func (c *Connector) userName(ctx context.Context, id string, purpose lookupPurpose) (string, error) {
	u, ok, err := c.user(ctx, id, false, purpose)
	if err != nil || !ok {
		return "", err
	}
	return u.CurrentName(), nil
}

// Posters reports the requested posters from users.info (user IDs) and
// bots.info (bot IDs), in request order, each ID once:
//
//   - a user: the name by the precedence (UserInfo.CurrentName; none is
//     unknown), the bot flag from is_bot (unknown when the answer has no
//     is_bot: UserInfo.BotFlag), gone from deleted;
//   - a bot ID: the bot's name, the bot flag true, gone from deleted
//     (after a failed lookup: no name, the bot flag true, gone
//     unknown).
//
// A full refresh (req.All) looks every requested ID up again; any other
// refresh reports from the directory and looks up only the IDs it has
// no answer for. Slack has no method in the connector's scope that
// lists a workspace's posters, so a full refresh reports the posters
// recall already knows (req.IDs). A user ID whose lookup fails
// (user_not_found, an answer that does not decode) is omitted, never
// reported with a made-up name or flag. A bot ID whose lookup fails
// that way (bot_not_found included) is still reported with the bot
// flag true, no name and gone unknown: the B prefix is Slack's own
// type tag, so the bot flag is the source's, and an
// empty name and unknown gone leave what recall stored as it was.
// UnattributedAuthor is omitted without a lookup. All Readers share this
// directory; a report is made only for a requested ID.
//
// A lookup that fails for a reason that says nothing about the ID
// (abortsLookup: transport failure or cancellation), or exhausted Reader
// recovery, fails the whole call with that error, at
// the first such lookup and without trying the rest: the runner then
// records the error's class as the instance's health, keeps the
// observed posters and does not count the refresh (a full refresh runs
// again next cycle). Omitting the ID instead would report the refresh
// as done and drop the poster until the next full refresh. Lookups
// that succeeded before the failure are kept in the directory, so the
// retry answers them without a lookup unless it is a full refresh.
func (c *Connector) Posters(ctx context.Context, req ingest.PosterRequest) ([]ingest.PosterReport, error) {
	if err := c.ensureUsable(ctx); err != nil {
		return nil, err
	}
	out := make([]ingest.PosterReport, 0, len(req.IDs))
	seen := make(map[string]bool, len(req.IDs))
	for _, id := range req.IDs {
		if id == "" || id == UnattributedAuthor || seen[id] {
			continue
		}
		seen[id] = true
		rep, ok, err := c.posterReport(ctx, id, req.All)
		if err != nil {
			return nil, err
		}
		if ok {
			out = append(out, rep)
		}
	}

	return out, nil
}

// posterReport looks one poster up (see Posters).
func (c *Connector) posterReport(ctx context.Context, id string, force bool) (ingest.PosterReport, bool, error) {
	if isBotID(id) {
		b, ok, err := c.bot(ctx, id, force, lookupForPosters)
		if err != nil {
			return ingest.PosterReport{}, false, err
		}
		if !ok {
			return ingest.PosterReport{ID: id, IsBot: ingest.FlagTrue}, true, nil
		}
		return ingest.PosterReport{ID: id, Name: b.Name, IsBot: ingest.FlagTrue, Gone: ingest.FlagOf(b.Deleted)}, true, nil
	}
	u, ok, err := c.user(ctx, id, force, lookupForPosters)
	if err != nil || !ok {
		return ingest.PosterReport{}, false, err
	}
	return ingest.PosterReport{ID: id, Name: u.CurrentName(), IsBot: u.BotFlag(), Gone: ingest.FlagOf(u.Deleted)}, true, nil
}
