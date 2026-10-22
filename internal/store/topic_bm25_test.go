package store

// The bundled recall_bm25 scorer must retain native bm25's exact score bits.
// Native bm25 keeps its independent occurrence enumeration and is the oracle;
// this exercises real FTS cursors, not a second implementation of the formula.

import (
	"fmt"
	"math"
	"math/rand"
	"strings"
	"testing"
)

func TestTopicBM25NativeEquivalence(t *testing.T) {
	s := openSchemaStore(t)
	for _, detail := range []string{"full", "column", "none"} {
		t.Run(detail, func(t *testing.T) {
			table := "bm25_oracle_" + detail
			if _, err := s.DB().ExecContext(t.Context(), "CREATE VIRTUAL TABLE "+table+" USING fts5(a,b,c,detail="+detail+")"); err != nil {
				t.Fatal(err)
			}
			rng := rand.New(rand.NewSource(137))
			vocab := []string{"the", "team", "café", "cafe", "alpha-beta", "alpha", "beta", "coöperate", "123", "αβ"}
			for range 240 {
				columns := make([]any, 3)
				for col := range columns {
					words := make([]string, rng.Intn(130))
					for j := range words {
						words[j] = vocab[rng.Intn(len(vocab))]
					}
					columns[col] = strings.Join(words, " ")
				}
				if _, err := s.DB().ExecContext(t.Context(), "INSERT INTO "+table+" VALUES(?,?,?)", columns...); err != nil {
					t.Fatal(err)
				}
			}
			// Sparse and empty columns also exercise default/zero weights and NOT.
			for _, columns := range [][3]string{{"the team café", "", ""}, {"", "alpha beta", ""}, {"alpha", "", ""}, {"", "", "cafe coöperate"}, {"", "", ""}} {
				if _, err := s.DB().ExecContext(t.Context(), "INSERT INTO "+table+" VALUES(?,?,?)", columns[0], columns[1], columns[2]); err != nil {
					t.Fatal(err)
				}
			}
			queries := []string{`the`, `"alpha" OR "beta" OR "the"`, `"the" OR "the"`, `"the" AND "the"`, `"café" OR "cafe"`, `"café" AND "team"`, `"alpha" NOT "beta"`, `"the" NOT ("alpha" OR "beta")`}
			if detail != "none" {
				queries = append(queries, `a:the OR b:team`, `{a c}:cafe`)
			}
			if detail == "full" {
				queries = append(queries, `"alpha beta" OR "the"`, `NEAR("the" "team", 8) OR "beta"`, `"alpha-beta" AND "café"`, `"alpha beta" OR "alpha beta"`, `"alpha" + "beta"`)
			}
			for qi, expr := range queries {
				for wi, weights := range []string{"", ", 0.1, 2.7, 0.0", ", -0.25, 1e15, 1e-7", ", 0.1"} {
					t.Run(fmt.Sprintf("query=%d/weights=%d", qi, wi), func(t *testing.T) {
						rows, err := s.DB().QueryContext(t.Context(), "SELECT rowid,bm25("+table+weights+"),recall_bm25("+table+weights+") FROM "+table+" WHERE "+table+" MATCH ? ORDER BY rowid", expr)
						if err != nil {
							t.Fatalf("MATCH %q: %v", expr, err)
						}
						defer rows.Close()
						count := 0
						for rows.Next() {
							var rowid int64
							var native, recall float64
							if err := rows.Scan(&rowid, &native, &recall); err != nil {
								t.Fatal(err)
							}
							if math.Float64bits(native) != math.Float64bits(recall) {
								t.Fatalf("MATCH %q rowid=%d weights=%q native=%x recall=%x", expr, rowid, weights, math.Float64bits(native), math.Float64bits(recall))
							}
							count++
						}
						if err := rows.Err(); err != nil {
							t.Fatal(err)
						}
						if count == 0 {
							t.Fatalf("MATCH %q compared no scores", expr)
						}
					})
				}
			}
		})
	}
}

// The Topic indexes have one column and use default weights. In particular,
// large gaps need two- and three-byte position varints, whereas repeated and
// overlapping phrases contribute multiple occurrences to a phrase frequency.
func TestTopicBM25SingleColumnNativeEquivalence(t *testing.T) {
	s := openSchemaStore(t)
	for _, detail := range []string{"full", "column", "none"} {
		t.Run(detail, func(t *testing.T) {
			table := "bm25_single_" + detail
			if _, err := s.DB().ExecContext(t.Context(), "CREATE VIRTUAL TABLE "+table+" USING fts5(value,detail="+detail+")"); err != nil {
				t.Fatal(err)
			}
			for _, text := range []string{
				"alpha alpha alpha beta alpha beta beta café",
				"alpha " + strings.Repeat("gap ", 128) + "alpha beta alpha",
				"alpha " + strings.Repeat("gap ", 16384) + "alpha beta alpha beta",
				strings.Repeat("gap ", 16384) + "alpha alpha beta",
				"alpha", "beta", "cafe", "", "unrelated document",
			} {
				if _, err := s.DB().ExecContext(t.Context(), "INSERT INTO "+table+" VALUES(?)", text); err != nil {
					t.Fatal(err)
				}
			}
			queries := []struct {
				name, match string
				empty       bool
			}{
				{"term-with-large-position-gaps", "alpha", false},
				{"and", "alpha AND beta", false},
				{"or", "alpha OR beta", false},
				{"not", "alpha NOT beta", false},
				{"repeated-and", "alpha AND alpha", false},
				{"repeated-or", "alpha OR alpha", false},
				{"unicode-tokenization", "café OR cafe", false},
				{"no-match", "absent", true},
			}
			if detail == "full" {
				queries = append(queries, []struct {
					name, match string
					empty       bool
				}{
					{"repeated-phrase", `"alpha beta" OR "alpha beta"`, false},
					{"overlapping-phrase", `"alpha alpha" OR alpha`, false},
					{"phrase-and", `"alpha beta" AND alpha`, false},
					{"phrase-not", `alpha NOT "alpha beta"`, false},
					{"near", `NEAR(alpha beta, 2)`, false},
					{"wide-near", `NEAR(alpha beta, 20000)`, false},
				}...)
			}
			for _, query := range queries {
				for _, weight := range []struct{ name, sql string }{
					{"default", ""}, {"explicit-unit", ",1.0"},
					{"fractional", ",0.1"}, {"zero", ",0.0"}, {"negative", ",-0.25"},
				} {
					t.Run(query.name+"/"+weight.name, func(t *testing.T) {
						rows, err := s.DB().QueryContext(t.Context(), "SELECT rowid,bm25("+table+weight.sql+"),recall_bm25("+table+weight.sql+") FROM "+table+" WHERE "+table+" MATCH ? ORDER BY rowid", query.match)
						if err != nil {
							t.Fatal(err)
						}
						defer rows.Close()
						count := 0
						for rows.Next() {
							var rowid int64
							var native, recall float64
							if err := rows.Scan(&rowid, &native, &recall); err != nil {
								t.Fatal(err)
							}
							if math.Float64bits(native) != math.Float64bits(recall) {
								t.Fatalf("rowid=%d native=%x recall=%x", rowid, math.Float64bits(native), math.Float64bits(recall))
							}
							count++
						}
						if err := rows.Err(); err != nil {
							t.Fatal(err)
						}
						if (count == 0) != query.empty {
							t.Fatalf("compared %d scores; empty=%t", count, query.empty)
						}
					})
				}
			}
		})
	}
}
