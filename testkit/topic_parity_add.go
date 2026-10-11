package testkit

// Fixtures of the Topic add parity acceptance rows (PRD SD-1, CE-5, CE-8,
// CE-23, CE-24, SD-4): the oversized inputs and their refusals under the
// default caps, the lowered-cap scenarios whose last add breaks one or more
// limits at once, and the CLI argument order that puts a flag before the
// positionals.

import (
	"errors"

	"github.com/gabemahoney/recall/internal/core"
)

// TopicAddOversize holds inputs that break one limit each under the default
// caps, with the refusal each earns when it is the only fault.
type TopicAddOversize struct {
	// Key is a key one byte over the key cap; KeyError is its refusal.
	Key      string
	KeyError *core.TopicError
	// Value is a value one byte over the value cap; ValueError is its
	// refusal at position 0.
	Value      string
	ValueError *core.TopicError
	// CallItems total one byte over the per-call limit, duplicates counted;
	// CallError is its refusal.
	CallItems []string
	CallError *core.TopicError
}

// TopicAddOversizeOfDefaults returns the inputs over the default caps.
func TopicAddOversizeOfDefaults() TopicAddOversize {
	caps := TopicsConfigDefaults()
	cl := TopicAddCallLimitCases()
	return TopicAddOversize{
		Key:        TopicAddKeyOfSize(int(caps.MaxKeyBytes) + 1),
		KeyError:   core.TopicKeyTooLargeError(caps.MaxKeyBytes+1, caps.MaxKeyBytes),
		Value:      string(TopicAddValueOfSize(0, int(caps.MaxValueBytes)+1)),
		ValueError: core.TopicValueTooLargeError(0, caps.MaxValueBytes+1, caps.MaxValueBytes),
		CallItems:  TopicItemStrings(cl.OverByOne),
		CallError:  core.TopicValuesOverCallLimitError(cl.OverByOneTotal),
	}
}

// TopicItemStrings returns items as strings, for TopicRequest values.
func TopicItemStrings(items [][]byte) []string {
	out := make([]string, len(items))
	for i, it := range items {
		out[i] = string(it)
	}
	return out
}

// TopicAddCapCase is one add refused under lowered caps: Fill's Topics are
// added first, then Last is refused with Want, the first in the check order
// of the limits Last breaks.
type TopicAddCapCase struct {
	Name string
	Caps TopicsCaps
	Fill []TopicCoreSeed
	Last TopicCoreSeed
	Want *core.TopicError
}

func topicAddSeedBytes(seeds ...TopicCoreSeed) int64 {
	var n int64
	for _, s := range seeds {
		n += int64(len(s.Key))
		for _, v := range s.Values {
			n += int64(len(v))
		}
	}
	return n
}

func topicAddSeed(key string, values ...string) TopicCoreSeed {
	s := TopicCoreSeed{Key: key}
	for _, v := range values {
		s.Values = append(s.Values, []byte(v))
	}
	return s
}

// TopicAddCapCases returns the tier-9 refusals, one per cap, and the
// co-occurrences of CE-23 and CE-24: a Topic that breaks the Topic, value
// and storage caps reports the Topic cap; one that breaks the value and
// storage caps reports the value cap; the storage cap alone reports itself;
// a tier-7 value over a full Topic cap reports tier 7.
func TopicAddCapCases() []TopicAddCapCase {
	keys := TopicAddKeys(3)
	first, second, third := TopicAddValueFirst, TopicAddValueSecond, TopicAddValueThird
	base := TopicsConfigDefaults()
	oversize := TopicAddOversizeOfDefaults()

	topicFill := []TopicCoreSeed{topicAddSeed(keys[0], first), topicAddSeed(keys[1], second)}
	topicUsed := int64(len(topicFill))
	topicCaps := base.With(TopicsConfigKeyMaxTopics, topicUsed).
		With(TopicsConfigKeyMaxValues, topicUsed).
		With(TopicsConfigKeyMaxStorageBytes, topicAddSeedBytes(topicFill...))

	valueFill := []TopicCoreSeed{topicAddSeed(keys[0], first, second)}
	valueUsed := int64(len(valueFill[0].Values))
	valueCaps := base.With(TopicsConfigKeyMaxValues, valueUsed).
		With(TopicsConfigKeyMaxStorageBytes, topicAddSeedBytes(valueFill...))

	storageFill := []TopicCoreSeed{topicAddSeed(keys[0], first)}
	storageUsed := topicAddSeedBytes(storageFill...)
	storageCaps := base.With(TopicsConfigKeyMaxStorageBytes, storageUsed)

	lowered := TopicAddLoweredTopicCap()
	loweredFill := []TopicCoreSeed{topicAddSeed(keys[0], first), topicAddSeed(keys[1], second)}

	return []TopicAddCapCase{
		{"Topic cap with the value and storage caps also broken", topicCaps, topicFill, topicAddSeed(keys[2], third),
			core.TopicCapTopicsError(topicUsed, topicUsed)},
		{"value cap with the storage cap also broken", valueCaps, valueFill, topicAddSeed(keys[1], third),
			core.TopicCapValuesError(valueUsed, valueUsed)},
		{"storage cap alone", storageCaps, storageFill, topicAddSeed(keys[1], second),
			core.TopicCapStorageError(storageUsed, storageUsed)},
		{"tier 7 outranks the Topic cap", lowered.Caps, loweredFill, topicAddSeed(keys[2], oversize.Value),
			oversize.ValueError},
	}
}

// TopicCLIArgsFlagsAround returns the arguments after --state-dir (and the
// caller's own flags) of req as an `add` CLI call that puts its first flag
// before the positionals and the rest after: the order a cobra command
// accepts and the reference helpers never produce. req carries its items as
// arguments and sets at least two flag tokens (--json counts).
func TopicCLIArgsFlagsAround(req TopicRequest) ([]string, error) {
	op, err := TopicOperationFor(req.Op)
	if err != nil {
		return nil, err
	}
	args, err := TopicCLIArgs("", req, true)
	if err != nil {
		return nil, err
	}
	args = args[2:] // --state-dir and its value
	n := len(op.Command)
	cmd, rest := args[:n], args[n:]
	positionals := 0
	if req.Key != nil {
		positionals = 1 + len(req.Values) + len(req.Input.Items)
	}
	if req.Input.Mode != TopicInputArgs || len(rest)-positionals < 2 {
		return nil, errors.New("testkit.TopicCLIArgsFlagsAround: the request needs argument items and a flag with its value")
	}
	flags := rest[positionals:]
	out := append([]string{}, cmd...)
	out = append(out, flags[:2]...)
	out = append(out, rest[:positionals]...)
	return append(out, flags[2:]...), nil
}
