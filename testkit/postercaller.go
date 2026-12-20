package testkit

// Poster reads with a caller declaration.
// Siblings of RunCLIPoster and RunMCPPoster (posterrunner.go) for the
// poster open-records table's declared rows: the same argv and argument
// maps, with the declaration mapped exactly as the surface runners map
// it (surfacecaller.go): the CLI global flag after --state-dir and a
// named variable in the one child's environment only; MCP the
// mcp.PrincipalHeader on every request of a fresh session. The zero
// SurfaceCaller reads exactly as RunCLIPoster / RunMCPPoster do.
//
// Results are raw like RunCLIPoster's; errors are redacted
// (CallerRedactionMarker), as every runner's are.

import (
	"context"
	"errors"
	"strings"
)

// RunCLIPosterCaller runs req as `recall poster <op> --json` against h
// with caller's declaration and returns what came back. A non-zero exit
// is a result, not an error; the error is for a failure to run (a child
// killed because ctx ended included, cliRunErr), or a success output
// that does not decode.
func RunCLIPosterCaller(ctx context.Context, h *ServeHarness, req PosterRequest, caller SurfaceCaller) (PosterResult, error) {
	if h == nil {
		return PosterResult{}, errors.New("testkit.RunCLIPosterCaller: nil harness")
	}
	args, err := posterCLIArgs(h.StateDir, req)
	if err != nil {
		return PosterResult{}, err
	}
	out, err := runCLIOutcome(ctx, h, posterCommandName(req.Op), withCallerArgs(args, caller), caller)
	if err != nil {
		return PosterResult{}, err
	}
	res := PosterResult{
		Surface:  StatusSurfaceCLI,
		Op:       req.Op,
		Output:   []byte(out.Stdout),
		ErrText:  strings.TrimSuffix(out.Stderr, "\n"),
		ExitCode: out.ExitCode,
	}
	if out.ExitCode != 0 {
		return res, nil
	}
	return res, caller.redactErr(decodePosterOutput(&res))
}

// RunMCPPosterCaller calls req's tool over h's loopback Streamable HTTP
// transport on a fresh session sending caller's header and returns what
// came back. A tool error is a result, not an error.
func RunMCPPosterCaller(ctx context.Context, h *ServeHarness, req PosterRequest, caller SurfaceCaller) (PosterResult, error) {
	if h == nil {
		return PosterResult{}, errors.New("testkit.RunMCPPosterCaller: nil harness")
	}
	if h.MCPURL == "" {
		return PosterResult{}, errors.New("testkit.RunMCPPosterCaller: harness has no MCP surface (CLI-only harness)")
	}
	op, err := PosterOperationFor(req.Op)
	if err != nil {
		return PosterResult{}, err
	}
	callRes, err := runMCPToolResult(ctx, h, op.Tool, posterMCPArgs(req), caller)
	if err != nil {
		return PosterResult{}, err
	}
	text := mcpTextOf(callRes)
	res := PosterResult{Surface: StatusSurfaceMCP, Op: req.Op, IsError: callRes.IsError}
	if callRes.IsError {
		res.ErrText = text
		return res, nil
	}
	res.Output = []byte(text)
	if err := checkMembershipStructured(res, callRes.StructuredContent); err != nil {
		return res, caller.redactErr(err)
	}
	return res, caller.redactErr(decodePosterOutput(&res))
}
