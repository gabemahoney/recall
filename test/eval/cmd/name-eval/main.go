// name-eval runs the name-matching eval (SR-10.3): the adoption-deciding
// arms over the committed labeled set in test/eval/names, with the
// SR-10.2 metrics and, when both arms run, the SR-10.4 bar verdict. No
// go test tier runs it.
//
// # Usage
//
//	go run ./test/eval/cmd/name-eval [-per-query] [-out PATH]
//	go run ./test/eval/cmd/name-eval -embedding [-tei-endpoint URL] [-per-query] [-out PATH]
//
// By default it runs the phonetic+fuzzy arm only, offline: it dials no
// network, needs no sidecar or state directory, and prints the results
// JSON to stdout.
//
// -embedding opts in to the embedding arm (default variant). The
// embedder endpoint is -tei-endpoint, else RECALL_TEI_ENDPOINT, else
// http://127.0.0.1:8080; it must be loopback. The command probes the
// embedder first and records its reported model, then runs both arms and
// the bar verdict. The embedder is used as a client only: names and
// queries are embedded in memory in small sequential batches, and no
// recall state, store or embeddings table is touched. -tei-endpoint
// without -embedding is an error.
//
// -per-query adds each query's candidate lists to the results.
//
// -out also writes the results to PATH, which must not exist: the
// command never overwrites a file, and never writes one when anything
// fails.
//
// The run metadata (commit, dirty flag, start time) is the "run" object;
// everything else is the same for the same set and code (and, for the
// embedding arm, the same vectors). The commit is read with git from the
// working directory, so run it from inside the recall repository.
//
// Any error exits non-zero with a message on stderr. The command creates
// no temp directory.
package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/embed/tei"
	"github.com/gabemahoney/recall/test/eval/names"
)

// Time budgets for the embedder: the probe, and the whole embedding arm
// (each request is also bounded by the TEI client's own timeout).
const (
	probeTimeout     = 10 * time.Second
	embeddingTimeout = 5 * time.Minute
)

func main() {
	err := run(os.Args[1:], os.Stdout, os.Stderr)
	switch {
	case err == nil:
	case errors.Is(err, flag.ErrHelp):
		// -h or -help: usage is already on stderr.
	default:
		fmt.Fprintln(os.Stderr, "name-eval:", err)
		os.Exit(1)
	}
}

// run parses args, runs the eval and writes the results JSON to stdout
// (and to -out when given). Flag-parsing messages and usage go to
// stderr.
func run(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("name-eval", flag.ContinueOnError)
	fs.SetOutput(stderr)
	embedding := fs.Bool("embedding", false, "also run the embedding arm against the embedder, then the adoption-bar verdict")
	endpoint := fs.String("tei-endpoint", "", "embedder URL for -embedding (default: "+config.TEIEndpointEnvVar+", else "+config.DefaultTEIEndpoint+")")
	out := fs.String("out", "", "also write the results JSON to this path, which must not exist")
	perQuery := fs.Bool("per-query", false, "include each query's candidate lists")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments %q (all options are flags; see -h)", fs.Args())
	}
	if *endpoint != "" && !*embedding {
		return errors.New("-tei-endpoint is only used with -embedding; add -embedding to run the embedding arm")
	}
	if *out != "" {
		if err := checkOutPath(*out); err != nil {
			return err
		}
	}

	runInfo, err := readRunInfo(time.Now())
	if err != nil {
		return err
	}
	set, err := names.LoadCommitted()
	if err != nil {
		return fmt.Errorf("loading the labeled set: %w", err)
	}
	hash, err := names.ContentHash(names.Committed())
	if err != nil {
		return err
	}

	var (
		client *tei.Client
		id     names.EmbedderIdentity
	)
	if *embedding {
		if client, id, err = probeEmbedder(*endpoint); err != nil {
			return err
		}
	}

	pf, err := names.RunPhoneticFuzzy(set)
	if err != nil {
		return err
	}
	var emb *names.EmbeddingRun
	if *embedding {
		ctx, cancel := context.WithTimeout(context.Background(), embeddingTimeout)
		defer cancel()
		if emb, err = names.RunEmbeddingArm(ctx, set, pf, client, id); err != nil {
			return fmt.Errorf("embedding arm (no results written): %w", err)
		}
	}

	res, err := names.BuildResults(names.ResultsInput{
		Set:           set,
		ContentHash:   hash,
		Run:           runInfo,
		PhoneticFuzzy: pf,
		Embedding:     emb,
		PerQuery:      *perQuery,
	})
	if err != nil {
		return err
	}
	b, err := res.Marshal()
	if err != nil {
		return err
	}
	// Stdout first: the results file is the last thing written, so no
	// later failure can leave one behind.
	if _, err := stdout.Write(b); err != nil {
		return fmt.Errorf("writing results to stdout: %w", err)
	}
	if *out != "" {
		return writeNew(*out, b)
	}
	return nil
}

// checkOutPath fails early, before any arm runs, when path exists or its
// directory does not.
func checkOutPath(path string) error {
	if _, err := os.Lstat(path); err == nil {
		return fmt.Errorf("-out %s: file exists; refusing to overwrite (choose a new path)", path)
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("-out %s: %w", path, err)
	}
	dir := filepath.Dir(path)
	fi, err := os.Stat(dir)
	if err != nil {
		return fmt.Errorf("-out %s: directory %s: %w", path, dir, err)
	}
	if !fi.IsDir() {
		return fmt.Errorf("-out %s: %s is not a directory", path, dir)
	}
	return nil
}

// writeNew creates path, failing if it exists, and writes b; on a write
// failure it removes the partial file.
func writeNew(path string, b []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			return fmt.Errorf("-out %s: file exists; refusing to overwrite (choose a new path)", path)
		}
		return fmt.Errorf("-out %s: %w", path, err)
	}
	_, werr := f.Write(b)
	cerr := f.Close()
	if err := errors.Join(werr, cerr); err != nil {
		if rerr := os.Remove(path); rerr != nil {
			err = errors.Join(err, fmt.Errorf("removing the partial file: %w", rerr))
		}
		return fmt.Errorf("-out %s: writing results: %w", path, err)
	}
	return nil
}

// probeEmbedder resolves the endpoint, builds the client and probes it,
// returning the reported model and dimension.
func probeEmbedder(flagVal string) (*tei.Client, names.EmbedderIdentity, error) {
	url, err := config.ResolveTEIEndpoint(flagVal)
	if err != nil {
		return nil, names.EmbedderIdentity{}, err
	}
	client, err := tei.New(tei.Options{BaseURL: url})
	if err != nil {
		return nil, names.EmbedderIdentity{}, fmt.Errorf("embedder client: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), probeTimeout)
	defer cancel()
	probe, err := client.Probe(ctx)
	if err != nil {
		return nil, names.EmbedderIdentity{}, fmt.Errorf("probing the embedder at %s (is it running?): %w", url, err)
	}
	return client, names.EmbedderIdentity{ModelID: probe.ModelID, Dim: probe.Dim}, nil
}

// readRunInfo reads the commit and dirty flag with git from the working
// directory and stamps the start time.
func readRunInfo(now time.Time) (names.RunInfo, error) {
	commit, err := git("rev-parse", "--verify", "HEAD^{commit}")
	if err != nil {
		return names.RunInfo{}, fmt.Errorf("reading the recall commit (run from inside the recall repository): %w", err)
	}
	status, err := git("status", "--porcelain", "--untracked-files=no")
	if err != nil {
		return names.RunInfo{}, fmt.Errorf("reading the working tree state: %w", err)
	}
	return names.RunInfo{
		Commit:    commit,
		Dirty:     status != "",
		StartedAt: now.UTC().Format(time.RFC3339),
	}, nil
}

// git runs git with args and returns its trimmed stdout.
func git(args ...string) (string, error) {
	var stdout, stderr bytes.Buffer
	cmd := exec.Command("git", args...)
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("git %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return strings.TrimSpace(stdout.String()), nil
}
