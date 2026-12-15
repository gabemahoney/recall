package fakeslack

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// Options configures Start.
type Options struct {
	// Token is the legacy owner credential accepted at start, generated at
	// run time by the test (testkit.NewSlackUserToken(t).Reveal()).
	// Optional with Tokens. The fake never logs, records or echoes it.
	Token string

	// Tokens accepts named bot credentials, independently of the legacy Token.
	Tokens []Token

	// Now is the fake's clock (in practice testkit.TestClock.Now).
	// Required. The anchor of every phase-0 timestamp is its reading at
	// Start, a revealed phase is placed at its reading then, and every
	// request-log entry is stamped with it.
	Now func() time.Time

	// PageSize is the page size of every paged method; a request's
	// `limit` can lower it, never raise it. Zero means DefaultPageSize.
	PageSize int

	// Scenario is the data served. Nil means DefaultScenario(). The
	// fake works on its own copy.
	Scenario *Scenario
}

// Format hides credentials when setup is included in a diagnostic.
func (Options) Format(f fmt.State, _ rune) {
	_, _ = io.WriteString(f, "[credential options]") // fmt owns output errors
}

// Request is one request-log entry.
type Request struct {
	// TokenName is the safe configured name, OwnerTokenName or UnknownTokenName.
	TokenName string
	// TeamID and UserID identify a known credential, even after revocation.
	TeamID string
	UserID string
	// Seq is the request's position in the log, from 1.
	Seq int
	// Method is the Web API method named by the path, served or not.
	Method string
	// At is the clock's reading when the request arrived.
	At time.Time
	// The parameters tests assert on, verbatim ("" when absent).
	Channel   string
	Cursor    string
	Limit     string
	Oldest    string
	Latest    string
	Inclusive string
	TS        string
	User      string
	Bot       string
	Types     string
	// Status is the HTTP status answered.
	Status int
	// Error is the Slack error code answered, "" for an ok response.
	Error string
}

// Server is a running fake Slack Web API. Safe for concurrent use; do not copy it.
type Server struct {
	srv      *httptest.Server
	now      func() time.Time
	anchor   time.Time
	pageSize int

	mu          sync.Mutex
	st          *state
	workspaces  map[string]*state
	tokens      map[string]*identity
	nextTokenID int
	tokenCounts map[string]map[string]int
	tokenFaults map[string]map[faultKey]*tokenFault
	repeatLists map[string]int

	// Tokens: valid are accepted, revoked answer ErrTokenRevoked, any
	// other value answers ErrInvalidAuth.
	valid   map[string]bool
	revoked map[string]bool

	// Fault injection, keyed by method.
	rateLimits map[string]*armedFault
	serverErrs map[string]*armedFault
	convErrs   map[string]map[string]string

	// Observation.
	counts     map[string]int
	log        []Request
	askedUsers map[string]bool
	unknown    []string
}

// Format hides credential map keys without reading mutable server state.
func (*Server) Format(f fmt.State, _ rune) {
	_, _ = io.WriteString(f, "[fake Slack server]") // fmt owns output errors
}

// armedFault is an injected response for the next n calls of a method.
type armedFault struct {
	remaining int
	// value is Retry-After seconds for a 429, the HTTP status for a 5xx.
	value int
}

// handler serves one method. It runs with Server.mu held and returns
// the response fields to merge into the ok envelope, or a Slack error
// code.
type handler func(s *Server, r *http.Request) (map[string]any, string)

// handlers is the served method set. Adding a method is adding an
// entry here (and its name to Methods, and to channelMethods when it
// takes a `channel`); routing, counting, logging, auth and fault
// injection apply to it unchanged.
var handlers = map[string]handler{
	MethodAuthTest:             (*Server).authTest,
	MethodConversationsHistory: (*Server).conversationsHistory,
	MethodConversationsReplies: (*Server).conversationsReplies,
	MethodConversationsMembers: (*Server).conversationsMembers,
	MethodConversationsInfo:    (*Server).conversationsInfo,
	MethodUsersInfo:            (*Server).usersInfo,
	MethodBotsInfo:             (*Server).botsInfo,
	MethodUsersConversations:   (*Server).usersConversations,
}

// channelMethods is the served methods that take a `channel`, the only
// ones a per-conversation error (SetConversationError) applies to. A new
// method that takes a `channel` is added here too.
var channelMethods = map[string]bool{
	MethodConversationsHistory: true,
	MethodConversationsReplies: true,
	MethodConversationsMembers: true,
	MethodConversationsInfo:    true,
}

// Start serves opts.Scenario (DefaultScenario when nil) to opts.Token and
// opts.Tokens, and registers Close with tb.Cleanup. It fails tb on missing
// credentials/clock, inconsistent data or invalid token identities.
func Start(tb testing.TB, opts Options) *Server {
	tb.Helper()
	if opts.Token == "" && len(opts.Tokens) == 0 {
		tb.Fatalf("fakeslack.Start: no tokens; generate tokens at run time")
	}
	if opts.Now == nil {
		tb.Fatalf("fakeslack.Start: Options.Now is nil; pass the test clock")
	}
	if opts.PageSize < 0 {
		tb.Fatalf("fakeslack.Start: negative Options.PageSize %d", opts.PageSize)
	}
	if opts.PageSize == 0 {
		opts.PageSize = DefaultPageSize
	}
	sc := DefaultScenario()
	if opts.Scenario != nil {
		sc = opts.Scenario.clone()
	}
	anchor := opts.Now()
	st, err := newState(sc, anchor)
	if err != nil {
		tb.Fatalf("fakeslack.Start: scenario: %v", err)
	}
	s := &Server{
		now:         opts.Now,
		anchor:      anchor,
		pageSize:    opts.PageSize,
		st:          st,
		valid:       map[string]bool{},
		workspaces:  map[string]*state{st.team.ID: st},
		tokens:      map[string]*identity{},
		tokenCounts: map[string]map[string]int{},
		tokenFaults: map[string]map[faultKey]*tokenFault{},
		repeatLists: map[string]int{},
		revoked:     map[string]bool{},
		rateLimits:  map[string]*armedFault{},
		serverErrs:  map[string]*armedFault{},
		convErrs:    map[string]map[string]string{},
		counts:      map[string]int{},
		askedUsers:  map[string]bool{},
	}
	for _, workspace := range sc.Workspaces {
		if len(workspace.Workspaces) != 0 || s.workspaces[workspace.Team.ID] != nil {
			tb.Fatalf("fakeslack.Start: nested or duplicate workspace")
		}
		ws, err := newState(workspace, anchor)
		if err != nil {
			tb.Fatalf("fakeslack.Start: workspace: %v", err)
		}
		s.workspaces[ws.team.ID] = ws
	}
	if opts.Token != "" {
		if st.users[st.owner] == nil {
			tb.Fatalf("fakeslack.Start: legacy Token requires Owner")
		}
		s.valid[opts.Token] = true
		s.tokens[opts.Token] = &identity{name: OwnerTokenName, st: st, legacy: true}
	}
	for _, token := range opts.Tokens {
		s.acceptBotToken(tb, token)
	}
	s.srv = httptest.NewServer(http.HandlerFunc(s.serveHTTP))
	tb.Cleanup(s.srv.Close)
	return s
}

// URL returns the Web API base URL, ending in APIPath: a method's URL is
// URL()+method, as with Slack's own https://slack.com/api/.
func (s *Server) URL() string { return s.srv.URL + APIPath }

// Close shuts the fake down. The cleanup Start registered also closes
// it; closing twice is harmless.
func (s *Server) Close() { s.srv.Close() }

// Anchor returns the clock's reading at Start, the base of every
// phase-0 timestamp.
func (s *Server) Anchor() time.Time { return s.anchor }

// PageSize returns the page size of every paged method.
func (s *Server) PageSize() int { return s.pageSize }

// serveHTTP counts and logs the request, then answers, in this order:
// an unknown method; an armed global 429; an armed global 5xx; the token
// check; a scoped fault; a global conversation error; the method itself.
func (s *Server) serveHTTP(w http.ResponseWriter, r *http.Request) {
	parseErr := r.ParseForm()
	method := strings.TrimPrefix(r.URL.Path, APIPath)
	if !strings.HasPrefix(r.URL.Path, APIPath) {
		method = r.URL.Path
	}

	s.mu.Lock()
	id, authError := s.identify(r)
	r = r.WithContext(context.WithValue(r.Context(), identityKey{}, id))
	entry := Request{
		TokenName: id.name,
		TeamID:    id.teamID(),
		UserID:    id.user,
		Seq:       len(s.log) + 1,
		Method:    method,
		At:        s.now(),
		Channel:   r.Form.Get(ParamChannel),
		Cursor:    r.Form.Get(ParamCursor),
		Limit:     r.Form.Get(ParamLimit),
		Oldest:    r.Form.Get(ParamOldest),
		Latest:    r.Form.Get(ParamLatest),
		Inclusive: r.Form.Get(ParamInclusive),
		TS:        r.Form.Get(ParamTS),
		User:      r.Form.Get(ParamUser),
		Bot:       r.Form.Get(ParamBot),
		Types:     r.Form.Get(ParamTypes),
	}
	s.counts[method]++
	if s.tokenCounts[id.name] == nil {
		s.tokenCounts[id.name] = map[string]int{}
	}
	s.tokenCounts[id.name][method]++
	if method == MethodUsersInfo && entry.User != "" {
		s.askedUsers[entry.User] = true
	}
	status, header, body := s.answer(method, r, parseErr, authError, &entry)
	entry.Status = status
	s.log = append(s.log, entry)
	s.mu.Unlock()

	for k, v := range header {
		w.Header().Set(k, v)
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write(body) // a client that hung up is not the fake's failure
}

// answer decides the response; s.mu is held. It sets entry.Error.
func (s *Server) answer(method string, r *http.Request, parseErr error, authError string, entry *Request) (int, map[string]string, []byte) {
	h, served := handlers[method]
	if !served {
		s.unknown = append(s.unknown, method)
		return s.errorResponse(http.StatusOK, nil, ErrUnknownMethod, entry)
	}
	if f := s.rateLimits[method]; f != nil && f.remaining > 0 {
		f.remaining--
		return s.errorResponse(http.StatusTooManyRequests,
			map[string]string{HeaderRetryAfter: strconv.Itoa(f.value)}, ErrRateLimited, entry)
	}
	if f := s.serverErrs[method]; f != nil && f.remaining > 0 {
		f.remaining--
		return s.errorResponse(f.value, nil, ErrInternal, entry)
	}
	if authError != "" {
		return s.errorResponse(http.StatusOK, nil, authError, entry)
	}
	if f := s.scopedFault(requestIdentity(r).name, method, entry.Channel); f != nil {
		entry.Error = f.Error
		env := map[string]any{"ok": false, "error": f.Error}
		if f.Needed != nil {
			env["needed"] = f.Needed
		}
		header := map[string]string{}
		if f.RetryAfter != nil {
			header[HeaderRetryAfter] = *f.RetryAfter
		}
		return f.Status, header, mustJSON(env)
	}
	if parseErr != nil {
		return s.errorResponse(http.StatusOK, nil, ErrInvalidArguments, entry)
	}
	if code := s.convErrs[method][entry.Channel]; code != "" && entry.Channel != "" {
		return s.errorResponse(http.StatusOK, nil, code, entry)
	}
	fields, code := h(s, r)
	if code != "" {
		return s.errorResponse(http.StatusOK, nil, code, entry)
	}
	env := map[string]any{"ok": true}
	for k, v := range fields {
		env[k] = v
	}
	return http.StatusOK, nil, mustJSON(env)
}

// errorResponse is Slack's error envelope.
func (s *Server) errorResponse(status int, header map[string]string, code string, entry *Request) (int, map[string]string, []byte) {
	entry.Error = code
	return status, header, mustJSON(map[string]any{"ok": false, "error": code})
}

// Token associates a runtime credential with a safe name and a bot identity.
// Names must be unique and must never contain a credential. Value is input only.
type Token struct {
	Value  string `json:"-"`
	Name   string
	TeamID string
	UserID string
}

// String and GoString return the fixed credential marker.
func (Token) String() string   { return "[credential]" }
func (Token) GoString() string { return "[credential]" }

// Format writes only the fixed marker for every formatting verb and flag,
// including non-string verbs that bypass String and GoString.
func (Token) Format(f fmt.State, _ rune) {
	_, _ = io.WriteString(f, "[credential]") // fmt owns output errors
}

// Fixed observation names for legacy and unrecognized credentials.
const (
	OwnerTokenName   = "owner"
	UnknownTokenName = "unknown"
)

type identityKey struct{}
type identity struct {
	name     string
	user     string
	st       *state
	legacy   bool
	cursorID int
}

func (id *identity) teamID() string {
	if id.st == nil {
		return ""
	}
	return id.st.team.ID
}
func requestIdentity(r *http.Request) *identity {
	return r.Context().Value(identityKey{}).(*identity)
}

// identify resolves a credential once, without mutating workspace or owner state.
func (s *Server) identify(r *http.Request) (*identity, string) {
	tok := r.Form.Get(ParamToken)
	if h := r.Header.Get("Authorization"); h != "" {
		tok = strings.TrimPrefix(h, "Bearer ")
	}
	id := &identity{name: UnknownTokenName}
	if known := s.tokens[tok]; known != nil {
		copy := *known
		id = &copy
		if id.legacy {
			id.user = id.st.owner
		}
	}
	switch {
	case tok == "":
		return id, ErrNotAuthed
	case s.revoked[tok]:
		return id, ErrTokenRevoked
	case s.valid[tok]:
		return id, ""
	default:
		return id, ErrInvalidAuth
	}
}

// TokenCount counts every request presented with the named token, including failures.
func (s *Server) TokenCount(name, method string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.tokenCounts[name][method]
}

// TokenCounts returns a copy of the named token's per-method counts.
func (s *Server) TokenCounts(name string) map[string]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string]int{}
	for method, count := range s.tokenCounts[name] {
		out[method] = count
	}
	return out
}

// mustJSON marshals v, which is always built from JSON-safe values.
func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic("fakeslack: marshal response: " + err.Error())
	}
	return b
}

// Count returns how many requests named method, answered with anything
// (ok, an error, a 429 or a 5xx).
func (s *Server) Count(method string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.counts[method]
}

// Counts returns a copy of every per-method counter, unknown methods
// included.
func (s *Server) Counts() map[string]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]int, len(s.counts))
	for k, v := range s.counts {
		out[k] = v
	}
	return out
}

// Total returns the number of requests received.
func (s *Server) Total() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.log)
}

// Requests returns a copy of the request log, in arrival order.
func (s *Server) Requests() []Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Request(nil), s.log...)
}

// UsersInfoIDs returns every user ID users.info was asked about,
// whatever the answer, sorted.
func (s *Server) UsersInfoIDs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.askedUsers))
	for id := range s.askedUsers {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

// UsersInfoAsked reports whether users.info was ever asked about id.
func (s *Server) UsersInfoAsked(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.askedUsers[id]
}

// UnknownMethods returns every method called that the fake does not
// serve, in arrival order (a path outside APIPath appears as the path).
func (s *Server) UnknownMethods() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.unknown...)
}
