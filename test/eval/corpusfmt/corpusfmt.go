// Package corpusfmt defines the on-disk shapes shared by the corpus
// generator (cmd/gencorpus) and the eval harness: the Slack-shaped
// message record in corpus.jsonl, the workspace manifest, and the
// storyline-ref index. One package owns the schema so the two sides
// cannot drift.
package corpusfmt

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Record is one line of corpus.jsonl — a Slack-shaped message plus
// the channel context the recall ingester's mapping layer expects
// (see internal/ingest/slack/mapping.go). Field spellings follow
// Slack's wire shape where one exists.
type Record struct {
	Ts          string `json:"ts"`
	ChannelID   string `json:"channel_id"`
	ChannelName string `json:"channel_name"`
	// ChannelKind is the Slack container type ("channel", "im", ...).
	// The mapper refuses im/mpim — DM records exist in the corpus as
	// designed negative fixtures.
	ChannelKind string `json:"channel_kind"`
	UserID      string `json:"user_id,omitempty"`
	UserName    string `json:"user_name,omitempty"`
	// BotID is set (and UserID empty) for bot posts, matching Slack's
	// bot_message shape.
	BotID     string `json:"bot_id,omitempty"`
	Text      string `json:"text"`
	ThreadTs  string `json:"thread_ts,omitempty"`
	Subtype   string `json:"subtype,omitempty"`
	Permalink string `json:"permalink"`
}

// Manifest mirrors corpus/manifest.yaml.
type Manifest struct {
	Workspace     string    `yaml:"workspace"`
	PermalinkHost string    `yaml:"permalink_host"`
	TimeRange     TimeRange `yaml:"time_range"`
	Channels      []Channel `yaml:"channels"`
	Users         []User    `yaml:"users"`
}

// TimeRange bounds the storyline timestamps.
type TimeRange struct {
	Start time.Time `yaml:"start"`
	End   time.Time `yaml:"end"`
}

// Channel describes one workspace channel.
type Channel struct {
	Key   string `yaml:"key"`
	ID    string `yaml:"id"`
	Name  string `yaml:"name"`
	Kind  string `yaml:"kind"`
	About string `yaml:"about"`
}

// User describes one workspace member (or the bot).
type User struct {
	Key     string `yaml:"key"`
	ID      string `yaml:"id"`
	Name    string `yaml:"name"`
	Bot     bool   `yaml:"bot"`
	Persona string `yaml:"persona"`
}

// LoadManifest reads and validates corpus/manifest.yaml.
func LoadManifest(path string) (*Manifest, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("corpusfmt: read manifest: %w", err)
	}
	var m Manifest
	if err := yaml.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("corpusfmt: decode manifest %s: %w", path, err)
	}
	if len(m.Channels) == 0 || len(m.Users) == 0 {
		return nil, fmt.Errorf("corpusfmt: manifest %s: channels and users must be non-empty", path)
	}
	seen := map[string]struct{}{}
	for _, c := range m.Channels {
		if c.Key == "" || c.ID == "" || c.Name == "" || c.Kind == "" {
			return nil, fmt.Errorf("corpusfmt: manifest channel %+v: key/id/name/kind required", c)
		}
		if _, dup := seen["c:"+c.Key]; dup {
			return nil, fmt.Errorf("corpusfmt: duplicate channel key %q", c.Key)
		}
		seen["c:"+c.Key] = struct{}{}
	}
	for _, u := range m.Users {
		if u.Key == "" || u.ID == "" || u.Name == "" {
			return nil, fmt.Errorf("corpusfmt: manifest user %+v: key/id/name required", u)
		}
		if _, dup := seen["u:"+u.Key]; dup {
			return nil, fmt.Errorf("corpusfmt: duplicate user key %q", u.Key)
		}
		seen["u:"+u.Key] = struct{}{}
	}
	return &m, nil
}

// ChannelByKey returns the channel matching the given value against its
// Key, Name, or ID. Callers may thus resolve either a roster identifier
// (workspace ID) or a symbolic key/name — the loaded manifest is the
// sole source of matchable IDs; no IDs are synthesized here.
func (m *Manifest) ChannelByKey(key string) (Channel, bool) {
	for _, c := range m.Channels {
		if c.Key == key || c.Name == key || c.ID == key {
			return c, true
		}
	}
	return Channel{}, false
}

// UserByKey returns the user matching the given value against its Key,
// Name, or ID. Callers may thus resolve either a roster identifier
// (workspace ID) or a symbolic key/name — the loaded manifest is the
// sole source of matchable IDs; no IDs are synthesized here.
func (m *Manifest) UserByKey(key string) (User, bool) {
	for _, u := range m.Users {
		if u.Key == key || u.Name == key || u.ID == key {
			return u, true
		}
	}
	return User{}, false
}

// ReadCorpus parses corpus.jsonl. Blank lines and '#' comments are
// skipped, mirroring the testingester JSONL conventions.
func ReadCorpus(path string) ([]Record, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("corpusfmt: open corpus: %w", err)
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 64*1024), 1<<20)
	var out []Record
	lineNo := 0
	for scanner.Scan() {
		lineNo++
		raw := strings.TrimSpace(scanner.Text())
		if raw == "" || strings.HasPrefix(raw, "#") {
			continue
		}
		var r Record
		if err := json.Unmarshal([]byte(raw), &r); err != nil {
			return nil, fmt.Errorf("corpusfmt: %s line %d: %w", path, lineNo, err)
		}
		if r.Ts == "" || r.ChannelID == "" || r.Text == "" {
			return nil, fmt.Errorf("corpusfmt: %s line %d: ts, channel_id, text are required", path, lineNo)
		}
		out = append(out, r)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("corpusfmt: scan %s: %w", path, err)
	}
	return out, nil
}

// Index maps a storyline ref ("<channel>/<conversation-id>#<msg-index>")
// to the generated Slack ts. Written by the generator so query labels
// can be authored against stable symbolic refs and verified against
// the literal ts values in queries.yaml.
type Index map[string]string

// ReadIndex parses corpus/index.json.
func ReadIndex(path string) (Index, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("corpusfmt: read index: %w", err)
	}
	var idx Index
	if err := json.Unmarshal(raw, &idx); err != nil {
		return nil, fmt.Errorf("corpusfmt: decode index %s: %w", path, err)
	}
	return idx, nil
}
