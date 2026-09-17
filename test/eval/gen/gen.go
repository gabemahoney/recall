// Package gen assembles the hand-authored storyline YAMLs under
// corpus/src/ into corpus/corpus.jsonl plus corpus/index.json.
//
// Determinism contract: the generator draws no randomness and reads
// no clock. Timestamps derive from each conversation's authored start
// time plus a fixed gap schedule; microsecond suffixes come from a
// global sequence counter over the (sorted) source files. Re-running
// the generator over unchanged sources reproduces corpus.jsonl
// byte-for-byte, which is what keeps the hand-labeled expected ts
// values in queries.yaml stable.
package gen

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/gabemahoney/recall/test/eval/corpusfmt"
)

// Bounds on total ingestable (non-DM) message count, per the eval
// design brief. The generator refuses a corpus outside them so the
// suite cannot silently shrink into meaninglessness.
const (
	MinMessages = 800
	MaxMessages = 1500
)

// SourceFile is one storyline YAML: all conversations for one channel.
type SourceFile struct {
	Channel       string         `yaml:"channel"`
	Conversations []Conversation `yaml:"conversations"`
}

// Conversation is a titled block of messages sharing a start time.
// Threading is expressed with reply_to (index of an earlier message
// in the same conversation).
type Conversation struct {
	ID       string    `yaml:"id"`
	Start    time.Time `yaml:"start"`
	Messages []Message `yaml:"messages"`
}

// Message is one authored message.
type Message struct {
	User string `yaml:"user"`
	Text string `yaml:"text"`
	// ReplyTo, when set, is the index of the parent message within
	// this conversation; the generated record carries the parent's ts
	// as thread_ts. Pointer so index 0 is expressible.
	ReplyTo *int `yaml:"reply_to"`
	// Gap overrides the default seconds elapsed since the previous
	// message of the conversation.
	Gap int `yaml:"gap"`
	// Subtype, rarely needed by authors; bot posts get bot_message
	// automatically from the manifest's bot flag.
	Subtype string `yaml:"subtype"`
}

// defaultGap is the deterministic pacing schedule: message i of a
// conversation lands 25..164 seconds after message i-1. Varied enough
// to look organic, fixed so the output is reproducible.
func defaultGap(i int) int { return 25 + (i*37)%140 }

// Generate reads manifestPath and every *.yaml under srcDir and
// returns the corpus records (globally sorted by timestamp) plus the
// ref index.
func Generate(manifestPath, srcDir string) ([]corpusfmt.Record, corpusfmt.Index, error) {
	m, err := corpusfmt.LoadManifest(manifestPath)
	if err != nil {
		return nil, nil, err
	}

	entries, err := os.ReadDir(srcDir)
	if err != nil {
		return nil, nil, fmt.Errorf("gen: read src dir: %w", err)
	}
	var names []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".yaml") {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	if len(names) == 0 {
		return nil, nil, fmt.Errorf("gen: no *.yaml storyline files in %s", srcDir)
	}

	type stamped struct {
		rec corpusfmt.Record
		sec int64
		seq int
	}
	var all []stamped
	idx := corpusfmt.Index{}
	seq := 0
	ingestable := 0

	for _, name := range names {
		raw, err := os.ReadFile(filepath.Join(srcDir, name))
		if err != nil {
			return nil, nil, fmt.Errorf("gen: read %s: %w", name, err)
		}
		var sf SourceFile
		if err := yaml.Unmarshal(raw, &sf); err != nil {
			return nil, nil, fmt.Errorf("gen: decode %s: %w", name, err)
		}
		ch, ok := m.ChannelByKey(sf.Channel)
		if !ok {
			return nil, nil, fmt.Errorf("gen: %s: unknown channel %q", name, sf.Channel)
		}
		convSeen := map[string]struct{}{}
		for _, conv := range sf.Conversations {
			if conv.ID == "" {
				return nil, nil, fmt.Errorf("gen: %s: conversation without id", name)
			}
			if _, dup := convSeen[conv.ID]; dup {
				return nil, nil, fmt.Errorf("gen: %s: duplicate conversation id %q", name, conv.ID)
			}
			convSeen[conv.ID] = struct{}{}
			if conv.Start.Before(m.TimeRange.Start) || conv.Start.After(m.TimeRange.End) {
				return nil, nil, fmt.Errorf("gen: %s/%s: start %s outside manifest time range",
					name, conv.ID, conv.Start.Format(time.RFC3339))
			}
			if len(conv.Messages) == 0 {
				return nil, nil, fmt.Errorf("gen: %s/%s: no messages", name, conv.ID)
			}

			tsOf := make([]string, len(conv.Messages))
			cur := conv.Start.Unix()
			for i, msg := range conv.Messages {
				u, ok := m.UserByKey(msg.User)
				if !ok {
					return nil, nil, fmt.Errorf("gen: %s/%s#%d: unknown user %q", name, conv.ID, i, msg.User)
				}
				if strings.TrimSpace(msg.Text) == "" {
					return nil, nil, fmt.Errorf("gen: %s/%s#%d: empty text", name, conv.ID, i)
				}
				if i > 0 {
					gap := msg.Gap
					if gap <= 0 {
						gap = defaultGap(i)
					}
					cur += int64(gap)
				}
				ts := fmt.Sprintf("%d.%06d", cur, seq)
				seq++
				tsOf[i] = ts

				rec := corpusfmt.Record{
					Ts:          ts,
					ChannelID:   ch.ID,
					ChannelName: ch.Name,
					ChannelKind: ch.Kind,
					Text:        msg.Text,
					Subtype:     msg.Subtype,
					Permalink:   permalink(m.PermalinkHost, ch.ID, ts),
				}
				if u.Bot {
					rec.BotID = u.ID
					rec.UserName = u.Name
					if rec.Subtype == "" {
						rec.Subtype = "bot_message"
					}
				} else {
					rec.UserID = u.ID
					rec.UserName = u.Name
				}
				if msg.ReplyTo != nil {
					p := *msg.ReplyTo
					if p < 0 || p >= i {
						return nil, nil, fmt.Errorf("gen: %s/%s#%d: reply_to %d must reference an earlier message", name, conv.ID, i, p)
					}
					rec.ThreadTs = tsOf[p]
				}

				idx[fmt.Sprintf("%s/%s#%d", ch.Name, conv.ID, i)] = ts
				all = append(all, stamped{rec: rec, sec: cur, seq: seq - 1})
				if ch.Kind != "im" && ch.Kind != "mpim" {
					ingestable++
				}
			}
		}
	}

	if ingestable < MinMessages || ingestable > MaxMessages {
		return nil, nil, fmt.Errorf("gen: %d ingestable messages, want %d..%d", ingestable, MinMessages, MaxMessages)
	}

	sort.Slice(all, func(i, j int) bool {
		if all[i].sec != all[j].sec {
			return all[i].sec < all[j].sec
		}
		return all[i].seq < all[j].seq
	})
	recs := make([]corpusfmt.Record, len(all))
	for i, s := range all {
		recs[i] = s.rec
	}
	return recs, idx, nil
}

// permalink renders a Slack-style deep link: /archives/<CH>/p<ts sans dot>.
func permalink(host, channelID, ts string) string {
	return fmt.Sprintf("%s/archives/%s/p%s", host, channelID, strings.ReplaceAll(ts, ".", ""))
}

// WriteOutputs serialises records to corpusPath (JSONL, one compact
// object per line) and the index to indexPath (sorted keys).
func WriteOutputs(recs []corpusfmt.Record, idx corpusfmt.Index, corpusPath, indexPath string) error {
	var sb strings.Builder
	sb.WriteString("# Generated by test/eval/cmd/gencorpus — do not edit by hand.\n")
	for _, r := range recs {
		b, err := json.Marshal(r)
		if err != nil {
			return fmt.Errorf("gen: marshal record %s: %w", r.Ts, err)
		}
		sb.Write(b)
		sb.WriteByte('\n')
	}
	if err := os.WriteFile(corpusPath, []byte(sb.String()), 0o644); err != nil {
		return fmt.Errorf("gen: write corpus: %w", err)
	}
	ib, err := json.MarshalIndent(idx, "", "  ")
	if err != nil {
		return fmt.Errorf("gen: marshal index: %w", err)
	}
	if err := os.WriteFile(indexPath, append(ib, '\n'), 0o644); err != nil {
		return fmt.Errorf("gen: write index: %w", err)
	}
	return nil
}
