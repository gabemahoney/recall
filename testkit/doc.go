// Package testkit is recall's canonical test scaffolding. Load prepares
// a fresh state directory from one of two fixture families and returns
// a Handle whose named constants are the ONLY way non-testkit test
// files may refer to fixture content:
//
//   - the seed corpus at testkit/testdata/corpus/*.jsonl, in the
//     testingester event format, ingested through the testingester
//     (the default);
//   - the JSONL connector fixtures at testkit/testdata/jsonl/*.jsonl,
//     in JSONL connector format v1, ingested by running JSONL connector
//     cycles in-process (Options.JSONL).
//
// The two formats differ; the README in each testdata directory says
// which is which.
//
// Fetch surface tests use LoadFetchSurfaceCorpus's settled generated thread,
// Unicode body and empty record. RunFetch/CheckFetchEquivalence preserve raw
// CLI JSON and MCP text bytes, including the encoder's final newline.
//
// # No-literals-outside-testkit contract
//
// No test file outside this package may embed a corpus channel name,
// author, external ID, timestamp, or distinctive text fragment, or a
// JSONL fixture ID, name or conversation token, as a literal. Every
// such reference goes through a named constant exported here (or a
// field on the Handle). A meta-test enforces this by building a
// deny-set from the corpus and from the registered literal slices
// (AllJSONLIDLiterals and AllJSONLTextLiterals among them) and failing
// any non-testkit test file that contains one, so if you find yourself
// typing a fixture value in a test, add or use a constant instead.
//
// Test files also contain no inline JSONL. JSONL records are built as
// JSONLRecord values from constants and rendered by RenderJSONLRecords
// or RenderJSONLFile (jsonl_records.go); malformed variants come from
// JSONLMalformedCases or a JSONLRecord's Omit and Extra fields.
//
// # Fixture location
//
// Both families are embedded into the package binary via //go:embed:
// the corpus as testdata/corpus/*.jsonl and the JSONL fixtures as
// testdata/jsonl/*.jsonl, so a README beside the fixtures is neither
// embedded nor checked. This choice (over runtime.Caller path
// resolution) makes Load work identically from any test in the
// module, from any working directory, and requires no absolute paths.
// The trade-off is that a fixture edit requires a package rebuild,
// which is acceptable because fixture edits are rare and every test
// against them should be re-run anyway.
//
// # Drift enforcement
//
// Load fails LOUDLY when constants and corpus drift in either direction:
//
//   - a channel constant with no matching *.jsonl file
//   - a *.jsonl file with no matching channel constant
//   - an Item* constant not present in the corpus
//   - a corpus row whose external ID has no Item* constant
//
// The JSONL fixtures have the same two-way check, run every time one
// is loaded (Load with Options.JSONL, or JSONLFixtureBytes). Each
// fixture file has a JSONLFixtureSpec in JSONLFixtureSpecs
// (jsonl_fixtures.go), and the check fails when the file set differs
// from the spec set, when a file line differs from its spec's rendered
// record (compared as JSON values), or when the parser does not report
// exactly a failure fixture's declared line and reason.
//
// The no-literals rule also holds at runtime: each fixture family
// and its exported constant surface are always synchronized.
//
// # The JSONL fixture family
//
// jsonl_fixtures.go holds every constant of the family: poster,
// conversation and message IDs, names, one distinctive token per
// conversation, the expected posters, conversations and items after a
// load (JSONLExpectedPosters, JSONLExpectedConversations,
// JSONLExpectedItems), the failure fixtures and their line numbers,
// and the append scripts (JSONLScript* values, listed in
// AllJSONLScripts): a rename A->B->A, as two appends or one, a join, a
// leave, a poster going gone, and the late-root thread's first reply.
// JSONLFixture* constants name the fixtures, including
// JSONLFixtureTestingesterCorpus, which is not a file of the family but
// the first seed-corpus file, for the refusal tests.
// JSONLFixtureBytes returns a fixture's bytes and WriteJSONLSource
// writes bytes to a test-owned source file, for a test that builds its
// own connector or names the file in connectors.yaml for a real serve.
// jsonl_source.go changes such a file in place: AppendJSONLSource, and
// the malformed-line round trip (JSONLMalformedLinePrefix,
// AppendJSONLMalformedLine, RepairJSONLMalformedLine).
//
// # The JSONL harness
//
// Load with Options.JSONL (a JSONLOptions) loads no corpus. It copies
// a fixture into a test-owned temp directory and runs connector cycles
// through the cycle runner and the real core sink, with no serve
// process and no wall clock, and sets Handle.JSONL to the
// JSONLHarness that drives the rest of the test:
//
//   - Cycle and Cycles run further cycles; Reports keeps every cycle's
//     report.
//   - Append and AppendScript append records between cycles, the way a
//     source grows while time passes.
//   - RewriteSource and RewriteFixture rewrite the file in place,
//     ReplaceSource and ReplaceFixture rename a new file over it, and
//     RemoveSource deletes it (JSONLOptions.NoFile starts without one).
//   - Restart models a process restart: it reopens the store and
//     rebuilds the connector core, connector and runner. Use it, not
//     the bare Restart, on a JSONL Handle, so the connector's in-memory
//     view is lost too.
//   - Clock is a TestClock (JSONLOptions.Clock, or a new one): time
//     moves only when the test advances it, so several cycles can
//     observe within one second.
//   - DrainQueues drains propagation, embedding and chunking with the
//     existing in-process workers and fakes, so the prepared state
//     directory can then be served with StartServe.
//   - Gate closes and opens the ingest gate; Item and Items read the
//     stored items.
//
// # The Slack harness
//
// slack_harness.go is the one setup of every Slack connector test,
// against the fake Slack Web API (testkit/fakeslack). Load with
// Options.Slack (a SlackOptions) builds one slack instance from
// ConnectorsSlack (SlackOptions.Instance adds SlackInstanceOption
// values), starts the fake with a run-time user token on the harness
// TestClock, writes the token (or SlackOptions.Token, or none with
// NoToken) to a test-owned secrets file under the token key, runs
// SlackOptions.Cycles in-process cycles through the cycle runner and the
// real core sink, and sets Handle.Slack to the SlackHarness: Cycle,
// Cycles, Restart (re-authenticates), RotateToken, DrainQueues, and the
// reads Health, Conversations, IngestState, StoredCount, Items,
// Lexical (under OpenVisibility), Status(tb, caller) (core's status
// scoping over serve's own availability probes, on the harness clock
// and under a one-minute per-probe deadline rather than serve's, for
// any caller declaration), AdminStatus (Status for the run-time
// admin secret) and RequestCounts (the instance's recorded per-Credential,
// per-method request figures over the last 60 minutes, as admin status reads
// them under credentials[].request_counts; other audiences have no credentials
// field); Fake, Connector (its Client's counts and Owner) and Clock are
// exposed. SlackOptions.Client adjusts the Web API client's
// configuration, and SlackOptions.RequestClockStep makes each request
// advance the clock, so the backfill budget can end a cycle.
// StartSlackServe runs the same instance in a real serve pointed at the
// fake through ServeOptions.ConnectorBaseURL, the only way a
// test-spawned serve gets the connector base-URL override
// (sanitisedServeEnv strips an inherited one); SlackServe.Restart(tb)
// stops that serve and starts a new one over the same state directory,
// fake and secrets file. Both take additive options for new scenarios.
//
// DM tests (the file comment's "DMs" section has the details) run the
// fake's DM family with SlackDMListFake as Fake and the DM keys as
// SlackInstanceOption values. RestartWithInstance, on either harness,
// restarts with a replaced instance (a bot dropped from dm_bots_only,
// say); SlackConversationRequests counts the fake's requests per
// conversation, to show a DM is or is no longer polled; the fake's
// UsersInfoIDs is the users.info record; SlackHarness.LexicalAs reads
// in process as any caller. The DM caller roster (slack_dm_roster.go:
// SlackDMRoster and its SlackDMRosterEntry values, SlackDMRosterInstance,
// SlackDMRosterDMs, SlackDMRosterConversations, SlackDMVisibility, which
// lists the owner in human_callers and sets membership_max_age, and
// SlackDMToken, SlackPosterID, SlackConversationRef and RosterCaller on
// both harnesses) computes each caller's expected conversations from
// the fake's constants. Slack DM visibility is asserted through the
// per-path runners on SlackServe's ServeHarness. Stale membership
// is prepared on the injected clock, never by waiting: start the
// harness on SlackPrepareClock(span), cycle and advance it by at most
// span in total, then SlackHarness.ServeState serves the prepared state
// over the same fake, each snapshot keeping the age it reached.
//
// For contract and runner tests that need a scripted source rather
// than a file, FakeConnector (connector_fake.go) implements the
// connector contract over Go values, and ConnectorRig wires the
// connector core over an empty store with a TestClock and a switchable
// ingest gate. FakeRenderer is a scripted render step
// (ingest.MessageRenderer) that logs each call, for core.WithRenderer;
// FakeRenderingConnector is a FakeConnector with one, for the runner.
// The fake also scripts the runner's optional hooks: rate-limit reports
// (SetRateLimit), a cycle condition (SetCondition) and request counts
// (WithFakeRequestCounts(clock, credential), AddRequests(credential, method,
// at, count); each names its Credential, while CountedRequests totals every
// request by method across Credentials, taken or not). TakeRequestCounts keeps
// names distinct, including deliberately invalid names for rejection tests.
// FakeReauthConnector
// (NewFakeReauthConnector) adds the re-authentication hook,
// FakeSelectingConnector (NewFakeSelectingConnector) adds the selection
// view hook (ingest.ConversationSelector) and records every view, and
// SetCallHook lets a test read state in the middle of a cycle.
// FakeExhaustiveConnector (NewFakeExhaustiveConnector) explicitly opts into
// the one-time Cutover Purge; FakeExhaustiveReauthConnector combines it with
// FakeReauthConnector. WithFakeExhaustiveListing and SetExhaustiveListing
// script the answer captured by each listing, observed as
// FakeOpConversationsExhaustive through TakeCalls and SetCallHook without
// counting a request. The plain fake has no ExhaustiveLister method, even
// with that option. Credential-report and Tenant options work in each wrapper.
//
// # The connectors.yaml fixture family
//
// connectors_fixture.go builds every connectors.yaml state a test
// needs as a ConnectorsFixture, rendered from the constants in
// connectors_constants.go (or from a ConnectorsSpec), so test files
// hold no inline YAML. The valid variants are ConnectorsAbsent,
// ConnectorsEmpty, ConnectorsSingle, ConnectorsSingleDisabled,
// ConnectorsMulti (two enabled instances and one disabled),
// ConnectorsWithSettings, ConnectorsWithCycleOnly, ConnectorsSingleCycle
// and ConnectorsMultiCycle (a chosen cycle_interval, such as
// ConnectorsServeCycleInterval) and ConnectorsRenamed.
// connectors_slack_fixture.go adds the Slack kind: ConnectorsSlack is
// one slack instance (ConnectorsInstanceWork, the fake Slack Web API's
// public and private channels, SecretsTokenKey) changed by additive
// SlackInstanceOption values (SlackChannels, SlackTokenKey,
// SlackThreadHorizon, SlackThreadRereadWindow, SlackRescanWindow,
// SlackRescanPeriod, SlackRescan (both rescan keys), SlackDMInclude,
// SlackDMBotsAdd, SlackDMBotsOnly (none given renders []: set and
// empty), SlackDisabled, SlackCycleInterval, and SlackExtra for keys a
// later scenario adds), and SlackInstanceSpec renders any other slack entry.
// Every invalid variant is available by name as a ConnectorsInvalid*
// builder, one per file-level config.ConnectorsConfigProblem kind plus
// an unknown key inside an entry and one per slack-key rule (no
// token_key, a malformed channel ID, a malformed or admin token_key, a
// malformed thread_horizon, a non-positive thread_reread_window, and
// thread_reread_window longer than thread_horizon, a malformed
// dm_bots_add entry), and all of them are listed by
// AllConnectorsInvalidFixtures. Every DM-key invalid variant, one per
// validation class (ConnectorsInvalidSlackDM*, and
// ConnectorsInvalidJSONLDMKey for a DM key in a jsonl entry), is listed
// by AllConnectorsInvalidSlackDMFixtures, and every rescan-key invalid
// variant (ConnectorsInvalidSlackRescan*, and
// ConnectorsInvalidJSONLRescanKey for a rescan key in a jsonl entry) by
// AllConnectorsInvalidSlackRescanFixtures. Each records the
// Problem and schema Key config reports for it and the Planted values
// no error or status text may contain (registered in the
// deny-set as AllConnectorsFixtureLiterals). The missing-file-over-
// instance-data state is PrepareConnectorInstanceData: a state
// directory whose database holds instance data for
// ConnectorsInstanceWork and which has no connectors.yaml.
//
// A fixture is written into a state directory with Write or WriteTo,
// or handed to StartServe as ServeOptions.Connectors, which writes it
// before serve launches. Use these builders rather than writing
// connectors.yaml in a test; add a variant here when one is missing.
// PrepareConnectorRestart (connector_restart.go) prepares cycle and sync
// timestamp baselines while serve is stopped, so restart waits require fresh
// durable success without depending on successive starts crossing a second.
//
// HoldStoreWriteLock (store_writelock.go) makes another connection hold
// a state directory's write lock, as a running serve's writer can, for
// tests that pin a path which must not wait on it.
//
// SlowConnectorHealth (slow_connector_health.go) wraps a connector-health
// source (an availability.ConnectorHealthAtSource, Next) so each read
// waits Delay first, or returns the context's error once it is done
// first, then reads through Next on the probes' clock; for tests that pin
// a read slower than serve's per-probe deadline.
//
// ProbeBackstopTimeout (probe_backstop.go) is the per-probe deadline and
// context bound for the opposite case: a test whose probes must answer,
// so host load never turns the answer into serve's timeout result.
//
// # The visibility.yaml fixture family
//
// visibility_config_fixture.go builds every visibility.yaml state a
// test needs as a VisibilityFixture, rendered from constants (or from a
// VisibilitySpec, whose grants and denies entries are VisibilityEntry
// values built with VisibilityGrant, JSONLPosterID and
// JSONLConversationRef from the JSONL fixture's constants). Test files
// hold no inline visibility.yaml; the rule is in the test-writing guide
// (docs/guides/test-writing-guide.md, "No inline YAML, JSON or JSONL in
// test files"). The valid variants are VisibilityAbsent (no file),
// VisibilityEmpty (every default), VisibilityEnforced (enforce true),
// VisibilityDisabled (enforce false), VisibilityWithMembershipMaxAge (a
// chosen membership_max_age) and VisibilityPresent (any spec, named).
// Every invalid variant is available by name: VisibilityInvalidUnreadable,
// VisibilityInvalidUnparsable, VisibilityInvalidUnknownKey,
// VisibilityInvalidWrongType, VisibilityInvalidEmptyValue,
// VisibilityInvalidMalformedGrantPoster,
// VisibilityInvalidMalformedDenyPoster,
// VisibilityInvalidMalformedHumanCaller, VisibilityInvalidMalformedRef,
// VisibilityInvalidMalformedDuration and
// VisibilityInvalidNonPositiveDuration, all listed by
// AllVisibilityInvalidFixtures, plus VisibilityInvalidDisabled (an
// invalid file that still says enforce false), which is not in that
// list. Each records the Problem and schema Key config reports for it
// and the Planted values no error or status text may contain
// (registered in the deny-set as AllVisibilityFixtureLiterals).
//
// The cross-file-invalid pairs are ConfigPairFixture values, each a
// connectors.yaml and a visibility.yaml valid alone whose cycle_interval
// is not less than the effective membership_max_age:
// ConfigPairCycleEqualDefaultMaxAge, ConfigPairCycleOverDefaultMaxAge,
// ConfigPairDefaultCycleEqualMaxAge, ConfigPairDefaultCycleOverMaxAge,
// ConfigPairCycleEqualMaxAge and ConfigPairCycleOverMaxAge, all listed
// by AllConfigPairInvalidFixtures. Each records the status
// config_problem key set it yields (ProblemKeys).
//
// A fixture is written into a state directory with Write or WriteTo
// (which also replaces or removes the file between serve starts or while
// serve runs), handed to StartServe as ServeOptions.Visibility (written
// after ServeOptions.Connectors), or handed to Load as
// Options.Visibility. A pair is written with its own Write or WriteTo,
// or passed to StartServe as its Connectors and Visibility.
//
// # The topics.yaml fixture family
//
// topics_config_fixture.go builds every topics.yaml state a test needs
// as a TopicsConfigFixture, rendered from constants, so no test file
// outside testkit holds the file's YAML, a key name, a cap, a size or a
// limit. It holds the documented file name, keys and defaults
// (TopicsConfigFileName, TopicsConfigKey*, TopicsConfigDefault*,
// TopicsConfigKeys, TopicsConfigDefaults) and the documented bound
// (TopicsDocumentedEmbedding*), which tests pin internal/config and
// internal/core against; every size the family computes uses core's own
// constants. Each fixture records its outcome: Want (a TopicsCaps; compare
// a loaded config through TopicsCapsOf) for a valid variant, or the
// Problem, Key and Line the loader reports and the Planted values no
// error text may contain (registered in the deny-set as
// AllTopicsConfigFixtureLiterals).
//
//   - Valid: TopicsConfigAbsent, TopicsConfigEmpty,
//     TopicsConfigWhitespaceOnly, TopicsConfigCommentsOnly,
//     TopicsConfigNullDocument, TopicsConfigWith (a TopicsCapsSpec built
//     with TopicsCap; only the caps it sets are written),
//     TopicsConfigOnlyKey, TopicsConfigAllPlanted,
//     TopicsConfigSignedPositive and TopicsConfigInt64Max, all listed
//     (with the valid sum-rule and cases) by
//     AllTopicsConfigValidFixtures.
//   - Invalid, one class in precedence order:
//     TopicsConfigInvalidUnreadable, TopicsConfigInvalidUnparsable,
//     TopicsConfigInvalidRepeatedKey, TopicsConfigInvalidUnknownKey,
//     TopicsConfigInvalidRootNotMapping, TopicsConfigInvalidWrongType,
//     TopicsConfigInvalidEmptyValue, TopicsConfigInvalidTooLarge,
//     TopicsConfigInvalidNotPositive,
//     TopicsConfigInvalidOverEmbeddingBound and
//     TopicsConfigInvalidSumOverflow, all listed by
//     AllTopicsConfigInvalidFixtures.
//   - Named spellings: TopicsConfigWrongTypeSpellings,
//     TopicsConfigEmptyValueSpellings, TopicsConfigNotPositiveSpellings,
//     TopicsConfigTooLargeSpellings and TopicsConfigUnparsableSpellings.
//   - Precedence and the sum rule: TopicsConfigPrecedenceFixtures,
//     TopicsConfigSameClassFixtures and TopicsConfigSumRuleFixtures.
//   - The cap-setting scenarios, computed from core's bound and
//     overhead: TopicsConfigCE15DefaultCaps,
//     TopicsConfigCE15LargestValueBytes, TopicsConfigCE15OneByteOver,
//     TopicsConfigCE15OverWithoutOverhead and
//     TopicsConfigCE15NonPositive, listed by TopicsConfigCE15Scenarios.
//   - TopicsConfigEnvNames spells each key as an environment variable,
//     for the rule that caps never come from the environment.
//
// A fixture is written into a state directory with Write or WriteTo,
// which replaces whatever is there (removing it for TopicsConfigAbsent),
// or handed as TopicsConfig to StartServe (ServeOptions, written after
// Visibility), to Load (Options, written before the store opens, on
// every path) or to StartVisibilityMatrix (MatrixOptions, written before
// the first start, with NoStart too). A nil TopicsConfig leaves the state
// directory's topics.yaml untouched. Serve reads the file once, at
// start, so an edit reaches serve only at its next start.
//
// # The caller roster and the admin-only populations
//
// caller_roster.go is the caller roster: the caller states of the
// visibility tests over the JSONL main fixture, each a CallerRosterEntry
// with the visibility.yaml it runs under (VisibilitySpec, Visibility)
// and what it must get in an enforced connector deployment with
// visibility.yaml present. CallerRoster lists the read-path states, by
// name RosterAdmin, RosterNothingDeclared, RosterUnknownPoster,
// RosterBotFresh, RosterBotStale, RosterHumanAllowlisted,
// RosterGrantStale, RosterDenyMember, RosterGrantAndDeny,
// RosterMemberOfNothing, RosterMemberOfNothingGrant and
// RosterGrantCorpusSource (a grant on CallerCorpusSourceChannelOneRef,
// an unconfigured instance's reference, which adds nothing);
// CallerRosterNotRecognized lists every other way a declaration is not
// an accepted caller, each refused with core.RefusalCallerNotRecognized.
// An entry declares its Poster, nothing, the admin secret or a wrong
// secret (RosterDeclares); its Refusal is the fixed text it gets, ""
// when it proceeds (Admin, Accepted). VisibleConversations,
// VisibleTokens, AllRosterTokens, AdminOnlyTokens and
// RosterConversationToken compute the expectations from fixture
// constants alone, never from recall: visible = (fresh ? member
// conversations : none) ∪ grants − denies. A Stale entry reads
// RosterStaleAfter after the last successful snapshot, on the injected
// test clock (core.Deployment.Clock in process). The declarations no
// fixture poster answers to are CallerUnknownPosterID (from
// CallerUnknownPosterNative), CallerUnconfiguredInstancePosterID and
// CallerMalformedPosterID; the roster's distinctive literal is
// registered in the deny-set as AllCallerRosterLiterals.
//
// Each entry also carries its Topic expectation, apart from Refusal, which stays the message gate's text.
// TopicDeploymentState names every row of the deployment table
// (TopicStateOpen, TopicStateEnforced, TopicStateDisabled,
// TopicStateVisibilityMissing, TopicStateConfigError,
// TopicStateUnresolved; all listed by TopicDeploymentStates).
// CallerRosterEntry.TopicExpectation(state) is a TopicExpectation:
// TopicAdmin, TopicOwner with the owner identity, or TopicRefused with
// core.RefusalAcceptedCallerIdentityRequired, computed from fixture
// constants alone: in a connector state an entry is an owner exactly
// when its declaration passes the acceptance rule with that state's
// human_callers (none without visibility.yaml; staleness, grants,
// denies and enforce never matter), admin when Admin; a config error
// admits admin only; open and unresolved refuse every entry.
// CallerRosterEntry.TopicVisibility(state) is the visibility.yaml the
// entry runs under in that state.
//
// # The usage-only Topic owner seed
//
// topic_usage_seed.go sets one owner record's usage counters directly
// (raw SQL against migration 015), because Topic usage is all zero until
// Topic writes exist: SeedTopicUsage over a database handle,
// SeedTopicUsageStateDir over a state directory (busy_timeout set first,
// so it can write into a served deployment), SeedTopicUsageOwners for
// every named figure set. It is usage-only: it creates no Topic, key or
// value and bypasses the owner's lexical-index creation; the
// seeding entry point supersedes it for anything else. The named figure
// sets are TopicUsageBotOne, TopicUsageBotTwo and TopicUsageHuman (one
// fixture owner, distinct in every counter), listed by
// TopicUsageSeeds and looked up with TopicUsageSeedOf, so no count
// literal appears outside testkit. TopicUsageResultKeys is the
// usage object keys in order.
//
// jsonl_admin_only.go builds the admin-only populations, each
// an AdminOnlyPopulation with its own token (Token):
// AdminOnlyNeverSnapshotted (a JSONL connector conversation,
// JSONLNeverSnapshottedConversation, with stored messages and current
// members whose membership snapshot never succeeded, built through the
// core connector calls; JSONL path only), AdminOnlyUnscoped (a legacy
// item with no scope), AdminOnlyLegacyTail (a legacy item in channel
// one's scope) and AdminOnlyCorpusSource (a corpus-style item in the
// same scope), all listed by AllAdminOnlyPopulations. Load adds them
// through Options.AdminOnly; AddAdminOnlyPopulation adds one to a
// loaded Handle; Handle.AdminOnly holds each population's stored items.
// Their literals are registered in the deny-set as
// AllAdminOnlyLiterals.
//
// # The visibility matrix harness
//
// visibility_matrix_harness.go is the harness of the hermetic
// visibility matrix (test/acceptance/visibility_matrix_test.go):
// a JSONL-only connector deployment with no network, served by the real
// `recall serve` and read through the real CLI and MCP; its file comment
// details setup and waits. StartVisibilityMatrix returns a
// MatrixDeployment configured by MatrixOptions (Visibility, TopicsConfig,
// Membership fresh or stale, QueryLog, NoStart). MatrixRosterGroups partitions
// caller roster entries into MatrixRosterGroup values, one deployment
// each, started from the group's Options. A MatrixDeployment declares callers
// (Caller, Admin, WrongSecret), reads on the CLI and, while serve runs,
// MCP (Query, QueryCLI, QueryMCP, QueryPages, FetchOn, Annotate with
// AnnotateByID or AnnotateByExternalID, Posters, Topic, Status, each result a
// MatrixOutcome or the runner's own), maps pages to roster tokens
// (Tokens), and changes the deployment between reads with bounded
// status polling: AppendScript, AppendMalformedRecord, RepairSource
// (which rewrites the source without the malformed records),
// WaitNextCycle and WaitConnectorState; Stop, Start, StartWithoutWait
// and StartExpectingRefusal (a MatrixServeRefusal); SetVisibility,
// SetConnectors and Connectors (the deployment's valid
// connectors.yaml). The prefix of the admin caller's
// variable is registered in the deny-set as
// AllVisibilityMatrixLiterals. The harness also covers status
// rows and membership reads; they are not in the matrix yet.
//
// # The install fixture
//
// install_fixture.go runs the repo's real `make install` hermetically
// against a throwaway checkout (InstallFixture, NewInstallFixture,
// RunInstall, RunInstallDefaultDirs); its file comment lists every
// helper. For install's visibility step, InstallStateDirSeed
// values (InstallSeedAbsent, InstallSeedEmpty, the InstallSeedConnectors*,
// InstallSeedDatabase* and InstallSeedVisibilityEdited states and
// InstallSeedInstanceDataNoConnectors) put a state directory into one
// state each through SeedInstallStateDir, or InstallFixture.SeedStateDir
// for the fixture's StateDir. SnapshotInstallStateDir is the "state
// directory unchanged" snapshot around a read-only classification (it
// leaves out the database's -wal and -shm companions while the database
// exists). InstallFixture.HelperBin is the RECALL_INSTALL_HELPER_BIN the
// runners pass; UseRecallHelper sets it to the testkit-built recall so
// the step runs the real `recall install visibility-config`, and without
// it the step runs the installed stand-in, which does nothing. For the
// gate's release-tag path, InstallFixture.Tag creates
// InstallTag values (annotated or lightweight, at HEAD or another
// revision, optionally under a ref name other than the recorded one, or
// an annotated tag of another tag object with AsIs) after
// the InstallState values are applied; InstallReleaseTag is a name the
// gate accepts and TagCommit resolves a tag to its commit.
//
// # The poster performance dataset
//
// poster_perf_dataset.go is the shared poster performance dataset of
// and the seeded generator the release-tagged poster
// read performance tests (poster list, name lookup) run over.
// PlanPosterPerfDataset decides, from a seed and PosterPerfSizes, the
// posters, flags, names, renames and current names, the same for the
// same seed; GeneratePosterPerfDataset writes the plan through the
// core poster recorder into a tb.TempDir state directory, and
// PosterPerfDataset.OpenStore opens a read handle on it.
// PosterPerfSeed with PosterPerfFullSizes is the size, 10,000
// posters with 50,000 names; nothing of that size is committed.
//
// # The Topic performance dataset
//
// topic_perf_dataset.go is release only: PlanTopicPerf returns the fixed-seed
// TopicPerfPlan for the seven-owner, default-cap workload, each owner
// holding 100 Topics of 250 English values and two aliases per Topic.
// NewTopicPerfDataset checks endpoints and projected disk headroom through
// CheckTopicPerfDisk before owning one exact temporary directory, removed on
// test cleanup or interrupt. Deployment supplies the release fixtures and
// retained ReleaseHarnessOptions.StateDir; the dataset owns its removal.
//
// After the first real serve start records its current Topic model, Build
// stops serve, writes values and final aliases through core, then seeds unit
// vectors through the recorded-vector test entry point at current keys and
// model. It never builds the dataset through the live embedder, raw SQL or
// manual model-state writes. WithStoppedStore preserves that provenance for
// Reseed, RestoreDeleted and RestoreMerged. Churn replaces every live vector
// through point delete/insert; restoration and seeding never race workers.
// RestartTopicReleaseServe retains configuration, model and secrets without
// repeating BeforeStart. AssertNormalStart, AssertShape, AssertTopics and
// WaitSettled check startup, full live state, current vectors and cleanup.
// Held cleanup retains obsolete rows while restoring the full live workload.
//
// ReadRequest, WriteRequest and CheckReadResult supply requests and expected
// results. TopicPerf* constants hold sizes, queries, sample minima and design
// targets. TestTopicsPerf_FullWorkload reuses initialized owner MCPCallerSessions;
// CallTopicTimed returns the exact TopicCallTiming tool interval, excluding
// dialing, initialization, argument construction and validation.
// ReadTopicPerfWriteSnapshot returns independent exact live pages and usage
// in TopicPerfWriteSnapshot before/after each of the six mutation sample types,
// outside the timed RPC. CheckTopicPerfMutation verifies the operation's exact
// premise/effect and usage delta, rejecting no-op samples despite successful
// state-only results. topic_perf_dataset_test.go covers all six no-op refusals.
// TopicPerfCallHolds attributes complete foreground spans inside that interval;
// reads contribute no hold samples. CheckRecords consumes complete logs after
// joined shutdown, checking deterministic limits and spacing and logging
// per-kind maxima. TopicPerfStatus checks every audience's topics block and
// logs whole-call time without a latency assertion. Timing runs use only the
// release gate after pre-flight, serially on the shared embedder; measured
// results belong only in the ticket. See docs/architecture/topics.md for the
// performance targets and existing physical-work limits.
//
// NewTopicLockDataset extends the same base plan for lock measurements, using
// CheckTopicLockDisk and TopicLockProjectionBytes to require the floor plus
// several GB of projected headroom and the watchdog before creating anything.
// TopicLockDataset owns the exact directory, pause files and transaction/gate
// logs. Deployment retains model/config/secrets, enables query logging and
// leaves room under fixture caps. StartServe and StartCLI register children;
// OwnStopWork registers auxiliary joins before failure/interrupt removal.
// WithStoppedStore, Build, RestoreBase and SeedPass prepare once or restore
// only with serve stopped, preserving the first real start's recorded model.
// Initial live vectors record current keys/model, with AssertNoBacklog checking
// the premise. Handles and Snapshot expose scenario shape; HoldCleanup and
// PauseFile use only owned pause files. Records and FinalState are final joined
// checks. GateRecords reads each joined serve's gate log separately because
// sequences restart; TopicLockEmbeddingInputs includes straddlers when proving
// no actual Topic embeds in no-worker pass windows.
//
// The full workload and layout premises are in the Topics test-writing guide:
// full bulk populations through bounded calls, oversized original lists as
// atomic refusals, permitted read-bound staged mutations and killed-lease
// sweep, four full-owner
// key-change rounds, global three-in-four removal, independent full-scale
// phase-end/steady-start passes and non-live stale-current vectors. Stable
// anchors force compaction without reducing the base population; a duplicate
// follow-up merge forces foreground move completion. TopicVectorSlots in
// topic_state.go wraps store.TestOnlyTopicVectorSlotsFromDir with the owner-local
// Topic number and model, returning only chunk IDs and zero-based offsets from
// one read-only, no-create/no-migrate snapshot. Filler then final-block insertion
// and the slot read prove the inline delete's end-of-chunk layout before any
// later compaction. TestTopicsWriteLock_HoldSpacingAndAvailability asserts non-seed measured holds
// and recorded-end spacing, with deterministic checks over setup too. Untagged
// tests record holds without asserting the release ceiling. A prepared test is
// no measured performance proof; authorized real results belong only in
// logs/the ticket.
//
// # The Topic write-lock probe
//
// topic_lockprobe.go is release only. StartTopicLockProbe takes the owned
// TopicPerfDataset (also embedded by TopicLockDataset), refuses other paths,
// and opens an independent store handle. It writes distinctive placeholder
// message query-log rows through InsertQueryLog every TopicLockProbePeriod
// (20 ms). The whole call's duration is an upper bound on lock wait, with no
// wait ceiling; overruns start the next call immediately without tick replay.
// TopicLockProbe.Stop joins the last write and closes the handle.
// TopicLockProbeResult and Summary report attempted/succeeded/failed writes,
// error classes and actual-sample p50/p95/p99/max; MergeTopicLockProbeResults
// combines samples across windows. The release test fails every write error
// and checks exact successful row counts. TopicLockMessageQuery uses a
// separate initialized MCP session for successful logged message requests.
// NewTopicLockRecordCursor returns a TopicLockRecordCursor whose Poll consumes
// only new complete transaction lines into bounded staging/renewal/sweep
// counters without retaining the log; Close releases its read handle. Full
// record checks wait until joined shutdown. The release test is serial to
// isolate timing work on the shared real embedder; see topics.md and the
// test-writing guide for the contracts and full workloads.
//
// # The poster-filter fixture
//
// poster_filter_fixture.go is the shared fixture of the query poster
// filter and of posters on hits: a bot renamed
// A->B->A posting in two conversations, two bot callers each a member of
// one of them, a shared name, a name equal to another poster's ID, a
// gone and an author-only poster, messages with no name at ingest, a
// multi-author thread that chunks into one envelope, and a mid-chain
// rename script. LoadPosterFilter loads it in process (Handle.JSONL
// drives PosterFilterApplyScript); PreparePosterFilterState prepares a
// served connector deployment with fresh membership. Expected outcomes
// are PosterFilterMessages (with each name at ingest),
// PosterFilterMessagesBy, PosterFilterThread and the PosterFilterCase
// values (PosterFilterCases, PosterFilterSharedNameAfterMidChain). Its
// literals are registered in the deny-set as
// AllPosterFilterIDLiterals and AllPosterFilterTextLiterals. Parity runs
// put the filter on SurfaceRequest.Poster; CheckEquivalence compares
// matched_posters.
//
// # Topic runtime setup
//
// NewTopicRuntime (topic_runtime.go) opens a real store and a configured
// in-process runtime with closed sidecar endpoints and registered shutdown.
// It starts no workers; callers use StartTopicBackground to isolate Topic
// workers from unrelated queue consumers when proving shutdown order.
// OpenTopicRuntime opens the ordinary runtime workers with a safe log sink;
// StartTopicRuntime reproduces fake-model routing before starting Topic work.
//
// # Bounded Topic input and retained staging
//
// TopicAddCallLimitCases and TopicAliasCallLimitCases centralize supplied-item
// and raw-byte boundaries, duplicates and competing-error data. Raw builders
// preserve input bytes on CLI and both MCP transports. New distinctive text
// belongs in AllTopicFixtureLiterals; sizes and errors come from core/store.
// TopicValueBatches bounds successful setup by both call limits;
// SeedTopicsThroughCore and SeedTopicsThroughCoreStateDir check every explicit
// independently atomic part. TopicAliasFullSetOf().Batches preserves the full
// maximum-key population. Chunking provides no staging or multi-call atomicity
// proof; over-limit public calls assert refusal with no visible mutation.
//
// SeedTopicReadBoundSplit takes present values and optional absent requested
// values, at least two requested buckets and a permitted combined input count.
// Each bucket fits the read bound but their combined reads exceed it, so add
// can stage real new values and remove can stage real removals. It returns the
// complete visible seed in position order, present requested values first.
// SeedTopicAliasReadBound uses removed large rows to force a continued
// largest-live-value check; its optional live value preserves caller data.
// Store setup may exceed public list bounds. Pause/cleanup holds, recorded
// transactions and observable stage/lease waits retain cancellation, renewal,
// abandonment, expiry/sweep, killed-process recovery and cleanup coverage.
// Internal store count thresholds remain separate from public acceptance;
// large merge/delete work and alias re-embedding can exceed the item bound.
//
// # The Topic runners
//
// topicrunner.go holds the cross-surface Topic runners:
// TopicOperations and TopicParamSpellings are the one name
// table (command path, MCP tool, parameter order, flags), so no test
// spells a Topic command or flag; TopicCLIArgs, TopicCommand,
// TopicGroupCommand and TopicFlag build every argv from it. RunCLITopic
// runs `recall topic <op> --json` with a SurfaceCaller declaration and
// returns a TopicResult (output bytes, the operation-specific decoded result on
// success, stderr text and exit code on a refusal); RunCLITopicHelp
// reads --help; RunCLITopicTable returns the table a person reads and
// ParseTopicUsageTable parses it. All refuse an environment that could
// reach a live sidecar. RunMCPTopic calls the tool over serve's loopback HTTP with the
// caller's header; RunMCPTopicRaw sends exact argument bytes (the
// builders of topic_raw_args.go: TopicRawOwnerCases with the decoded
// bytes each must reach the closure as, TopicRawArgsOwner,
// TopicRawNonObjectArgs, TopicRawArgsUnknownProperty); RunTopic runs one
// request on both surfaces and CheckTopicEquivalence compares the results
// (CLI stdout minus its newline equals the MCP text, CLI stderr after
// "recall: " equals the MCP error text, only a leading admin-secret line
// may be extra, a tier-1 MCP schema error compares by outcome only);
// TopicToolSchema reads the advertised schema. A MatrixDeployment runs
// Topic requests with Topic and TopicOn, usable with roster callers and
// Admin.
//
// Write successes decode into TopicResult.Add, Remove, Delete, AliasAdd,
// AliasRemove and Merge. TopicAddResultKeys and TopicRemoveResultKeys in
// topic_add_fixture.go and TopicAliasResultKeys in topic_alias_fixture.go
// contain only outcomes; TopicDeleteResultKeys contains only state. Use exact
// key-set assertions to exclude historical fields. TopicStoredOutcomes,
// TopicNotStoredOutcomes, TopicSetOutcomes and TopicNotSetOutcomes produce one
// state per supplied position, including duplicates. Merge has only outcome,
// with missing only for not_found. CLI tables have no historical flag/count
// preamble; RunCLITopicTable and the MCP structured-content check preserve the
// exact surface contract.
//
// The read operations (get, list, owners) add rows to the same
// tables, paging fields to TopicRequest (K, MaxTotal and Cursor, each a
// presence-tracked pointer made with TopicKArg, TopicMaxTotalArg and
// TopicCursorArg) and decoded pages to TopicResult (Get, List, Owners,
// NextCursor). An MCP success must also carry structured content that
// decodes to the same value as its text, which the runner checks.
// MatrixDeployment.TopicPages runs a paged request as a chain, replaying
// each page's cursor on the surface the page's index selects (so a chain
// can alternate surfaces, or resume where it was started) under a page
// bound; TopicPageItems and TopicChainItems flatten pages into comparable
// strings.
//
// Search joins the same tables: TopicOpSearch, with `text` as the
// CLI's one positional and `key` as --key there (TopicParamSpelling.CLIFor,
// TopicFlagFor), TopicRequest.Text and Mode (TopicTextArg, TopicModeArg),
// TopicResult.Search, and its rows in TopicPageItems as TopicSearchItem
// renders them (display key, value and the score at full precision), so
// TopicPages walks a search chain like any other. The raw text bytes of
// are topic_accept_search.go's TopicRawSearchCases, each with the
// CLI request that carries the same decoded bytes.
//
// Alias add and alias remove join the same tables:
// TopicOpAliasAdd and TopicOpAliasRemove, with `aliases` (TopicParamAliases)
// as the positionals after the key and --aliases-file, TopicRequest.Aliases
// and AliasInput (the same three input modes as the values'; TopicAliasReq
// builds the common request), TopicResult.AliasAdd and AliasRemove, and the
// raw alias bytes of topic_raw_args.go (TopicRawArgsAlias, TopicRawAliasCases).
// The bound-bypass scenario (TopicAddBypass) carries its alias part. The
// alias fixtures are topic_alias_fixture.go's.
//
// # Topic write retry fixtures
//
// topic_retry_fixture.go owns TopicRetryCases: six TopicRetryCase values with
// Op, Setup, Request, Want and exact FinalKeys/FinalValues. Each first attempt
// mutates live data and repeated inputs retain supplied positions. Shared
// registered literals supply the data. TopicRetryInterveningCases pairs Initial
// and Final expectations with Changes for add reassertion and merge-key
// reassignment. Callers vary the failure phase and failed-attempt count; these
// are not fields of TopicRetryCase.
//
// NewTopicWriteControl owns one temporary directory; Env scopes
// RECALL_TOPIC_WRITE_CONTROL_DIR to the selected child. Arm selects an operation,
// fresh attempt label and before_commit or after_commit phase; Wait uses a
// bounded observable wait and requires the exact visible_commit acknowledgement;
// Release writes its matching release file. Operation arms become claimed once,
// reached files identify the selected attempt/phase/boundary, and releases must
// not be reused across attempts. The protocol and no-op state_confirmation
// distinction are specified in internal/topicwritecontrol/control.go. Before
// commit holds extend a write lock; never enable controls for timing or lock
// measurements. ReadTopicRetrySnapshot independently reads live logical state
// and usage; TopicRetryCase.CheckFinal checks exact keys, order, values and
// usage before another request could repair state.
//
// cmd/recall/mcpstdio_retry_test.go reuses these cases with dyingUpstream and
// callOnce to observe unchanged arguments/caller, one retry, two-failure
// exhaustion and no retry on refusal/cancellation. Acceptance reuses its
// spawnBridgeDeclaring/startRecordingProxy and StartServe process owners for
// actual pre/post-commit SIGKILL, restart and intervening-state proof. Preserve
// closed sidecar environments, registered kill/stop/join, request-end cancellation,
// permitted-count stage recovery, transaction records and CheckTopicConsistency.
//
// # The fake Slack Web API and run-time tokens
//
// The fake Slack Web API is the leaf package
// testkit/fakeslack, which imports only the standard library so the
// Slack packages' own tests, which cannot import testkit, can use it
// too. Every Slack connector test talks to it; an untagged test never
// dials real Slack or the network. fakeslack.Start(tb,
// fakeslack.Options{Token, Now, PageSize, Scenario}) starts it and
// registers its Close; Now is the test's TestClock.Now, from which
// every message ts, phase reveal and request-log time is read. The
// fake's package comment is the reference for its served methods,
// scenario families, controls, fault injection (429 with Retry-After,
// 5xx, token revocation, per-conversation errors), observation points
// (per-method counters, request log, users.info asked IDs) and how to
// extend it. Its fixture literals are registered in the
// deny-set (fakeslack.AllIDLiterals and fakeslack.AllTextLiterals), so
// tests outside testkit name them only through the fake's constants.
//
// Token-shaped values exist only at run time (slack_tokens.go):
// NewSlackUserToken returns a fresh user token, and
// NewSlackWrongShapeToken one of the shapes in SlackWrongShapes that
// the connector's structural check rejects; both are TestSecret values.
// A secrets file carries them through SecretsFixture.Tokens (keys
// SecretsTokenKey and SecretsTokenKeyOther); WrittenSecrets.Token reads
// one back and WrittenSecrets.RotateToken replaces one in place, keeping
// the file's mode. The fake holds no token constant: a test hands it
// the run-time value with Reveal, and AcceptToken and RevokeToken change
// what it accepts.
//
// # Parallel isolation
//
// Load calls testing.TB.TempDir() for the SQLite state directory (and,
// on the JSONL path, for the source file) and registers
// testing.TB.Cleanup for the store handle, so parallel subtests each
// get an isolated database automatically.
//
// # Options
//
// Options selects the fixture family (JSONL), overrides the state
// directory (StateDir), filters or extends the corpus channels
// (Channels, IncludeOptionalChannels; corpus path only), writes a
// visibility.yaml fixture (Visibility), adds admin-only populations
// (AdminOnly) and builds the fake embedder,
// drain and chunker seams (Embedder, Drain, Chunker) on either path. The JSONL path always has an embedder: the deterministic
// fake unless Embedder is set.
package testkit
