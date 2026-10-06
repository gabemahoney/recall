package names

// The results model: one JSON document per eval run (SR-10.1–SR-10.4).
//
// Run metadata (the commit and the start time) sits in its own "run"
// object; every other section is a function of the set, the code and,
// for the embedding arm, the embedder's vectors, so two runs on the same
// inputs agree field by field outside "run".

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io/fs"
)

// ResultsSchema is the results document's schema version.
const ResultsSchema = 1

// Results is one eval run's results document.
type Results struct {
	Schema int     `json:"schema"`
	Run    RunInfo `json:"run"`
	Set    SetInfo `json:"set"`
	// PhoneticFuzzy is the phonetic+fuzzy arm's metrics.
	PhoneticFuzzy ArmMetrics `json:"phonetic_fuzzy"`
	// Embedding is the embedding arm's record; nil (JSON null) when the
	// arm did not run.
	Embedding *EmbeddingResults `json:"embedding"`
	// Verdict is the adoption-bar verdict; nil (JSON null) unless both
	// arms ran.
	Verdict *Verdict `json:"verdict"`
	// PerQuery lists each query's candidates; present only when asked
	// for.
	PerQuery []QueryDetail `json:"per_query,omitempty"`
}

// RunInfo is the run metadata, kept apart from the metric sections.
type RunInfo struct {
	// Commit is the recall commit the run was made from.
	Commit string `json:"commit"`
	// Dirty reports uncommitted changes to tracked files at that commit.
	Dirty bool `json:"dirty"`
	// StartedAt is the run's start time, RFC 3339 in UTC.
	StartedAt string `json:"started_at"`
}

// SetInfo identifies the labeled set and carries its counts and
// shortfall.
type SetInfo struct {
	// ContentHash is ContentHash of the set's files.
	ContentHash string  `json:"content_hash"`
	Counts      Summary `json:"counts"`
}

// EmbeddingResults is the embedding arm's record and metrics.
type EmbeddingResults struct {
	// Variant names the list composition (VariantDefault).
	Variant   string           `json:"variant"`
	Embedder  EmbedderIdentity `json:"embedder"`
	Threshold ThresholdRecord  `json:"threshold"`
	ArmMetrics
}

// QueryDetail is one query's candidates in the per-query section.
type QueryDetail struct {
	ID       string   `json:"id"`
	Category Category `json:"category"`
	Text     string   `json:"text"`
	Label    string   `json:"label"`
	// PhoneticFuzzy is the phonetic+fuzzy arm's list.
	PhoneticFuzzy []Candidate `json:"phonetic_fuzzy"`
	// EmbeddingAppended is what the embedding arm appended to that list:
	// nil (JSON null) when the arm did not run, empty when it appended
	// nothing.
	EmbeddingAppended []Candidate `json:"embedding_appended"`
}

// ContentHash returns "sha256:" and the hex SHA-256 of the set's three
// files read from fsys, in the order ProvenanceFile, PostersFile,
// QueriesFile, each framed by its name and byte length.
func ContentHash(fsys fs.FS) (string, error) {
	h := sha256.New()
	for _, name := range []string{ProvenanceFile, PostersFile, QueriesFile} {
		raw, err := fs.ReadFile(fsys, name)
		if err != nil {
			return "", fmt.Errorf("hashing the name-eval set: %w", err)
		}
		fmt.Fprintf(h, "%s\n%d\n", name, len(raw))
		h.Write(raw)
	}
	return "sha256:" + hex.EncodeToString(h.Sum(nil)), nil
}

// ResultsInput is everything BuildResults combines.
type ResultsInput struct {
	Set         *Set
	ContentHash string
	Run         RunInfo
	// PhoneticFuzzy is the phonetic+fuzzy arm's lists (RunPhoneticFuzzy).
	PhoneticFuzzy CandidateLists
	// Embedding is the embedding arm's run (RunEmbeddingArm); nil when
	// it did not run.
	Embedding *EmbeddingRun
	// PerQuery adds the per-query section.
	PerQuery bool
}

// BuildResults computes both arms' metrics and, when the embedding arm
// ran, the bar verdict, and assembles the results document. Any metric
// error aborts it: there is no partial document.
func BuildResults(in ResultsInput) (*Results, error) {
	pf, err := Evaluate(in.Set.Queries, in.PhoneticFuzzy)
	if err != nil {
		return nil, fmt.Errorf("phonetic+fuzzy arm: %w", err)
	}
	r := &Results{
		Schema:        ResultsSchema,
		Run:           in.Run,
		Set:           SetInfo{ContentHash: in.ContentHash, Counts: in.Set.Summary()},
		PhoneticFuzzy: pf,
	}
	if in.Embedding != nil {
		em, err := Evaluate(in.Set.Queries, in.Embedding.Lists)
		if err != nil {
			return nil, fmt.Errorf("embedding arm: %w", err)
		}
		v, err := BarVerdict(pf.Overall, em.Overall)
		if err != nil {
			return nil, err
		}
		r.Embedding = &EmbeddingResults{
			Variant:    VariantDefault,
			Embedder:   in.Embedding.Embedder,
			Threshold:  in.Embedding.Threshold,
			ArmMetrics: em,
		}
		r.Verdict = &v
	}
	if in.PerQuery {
		r.PerQuery = perQuery(in)
	}
	return r, nil
}

func perQuery(in ResultsInput) []QueryDetail {
	out := make([]QueryDetail, len(in.Set.Queries))
	for i, q := range in.Set.Queries {
		pf := in.PhoneticFuzzy[q.ID]
		d := QueryDetail{
			ID:            q.ID,
			Category:      q.Category,
			Text:          q.Text,
			Label:         q.Label(),
			PhoneticFuzzy: append([]Candidate{}, pf...),
		}
		if in.Embedding != nil {
			d.EmbeddingAppended = appended(pf, in.Embedding.Lists[q.ID])
		}
		out[i] = d
	}
	return out
}

// appended returns the candidates of combined whose poster is not in
// pf, in order; never nil.
func appended(pf, combined []Candidate) []Candidate {
	listed := make(map[string]bool, len(pf))
	for _, c := range pf {
		listed[c.PosterID] = true
	}
	out := []Candidate{}
	for _, c := range combined {
		if !listed[c.PosterID] {
			out = append(out, c)
		}
	}
	return out
}

// Marshal renders the document as indented JSON with a trailing newline.
// Field order is the struct order, so equal documents give equal bytes.
func (r *Results) Marshal() ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(r); err != nil {
		return nil, fmt.Errorf("encoding name-eval results: %w", err)
	}
	return b.Bytes(), nil
}
