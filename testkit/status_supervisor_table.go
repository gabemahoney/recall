package testkit

// Parser for the supervisor block in `recall status` table output, so
// acceptance tests can assert the verdict and per-child cells without
// spelling the table layout. The layout is pinned byte for byte at the
// render seam by TestStatusCLI_SupervisorTableExactBytes in
// cmd/recall/status_test.go (against the docs/reference/surfaces.md
// example); this parser only has to read it back.

import (
	"bufio"
	"bytes"
	"fmt"
	"strings"
)

// SupervisorTable is the supervisor block of a status table.
type SupervisorTable struct {
	// Verdict is the heartbeat verdict on the verdict line.
	Verdict string

	// LastHeartbeat and StoppedAt are the times on the verdict line, as
	// printed; empty when the line has none.
	LastHeartbeat string
	StoppedAt     string

	// Children holds one row per child, in table order. Empty when the
	// block has no child table.
	Children []SupervisorTableRow
}

// SupervisorTableRow is one child row; each field is the cell's text
// with surrounding padding trimmed.
type SupervisorTableRow struct {
	Child            string
	State            string
	RestartsLastHour string
	LastExit         string
	Detail           string
}

// Child returns the row for name, if present.
func (t SupervisorTable) Child(name string) (SupervisorTableRow, bool) {
	for _, r := range t.Children {
		if r.Child == name {
			return r, true
		}
	}
	return SupervisorTableRow{}, false
}

// ParseSupervisorTable reads the supervisor block from `recall status`
// table output. It fails when there is no block or the child table
// does not have the expected columns.
func ParseSupervisorTable(out []byte) (SupervisorTable, error) {
	var t SupervisorTable
	start, err := supervisorTableStart(out)
	if err != nil {
		return t, fmt.Errorf("testkit.ParseSupervisorTable: %w", err)
	}
	sc := bufio.NewScanner(bytes.NewReader(out[start:]))
	if !sc.Scan() {
		return t, fmt.Errorf("testkit.ParseSupervisorTable: empty block")
	}
	parts := strings.Split(strings.TrimPrefix(sc.Text(), SupervisorTableLinePrefix), ", ")
	t.Verdict = parts[0]
	for _, p := range parts[1:] {
		switch {
		case strings.HasPrefix(p, SupervisorTableLastHeartbeat):
			t.LastHeartbeat = strings.TrimPrefix(p, SupervisorTableLastHeartbeat)
		case strings.HasPrefix(p, SupervisorTableStoppedAt):
			t.StoppedAt = strings.TrimPrefix(p, SupervisorTableStoppedAt)
		default:
			return t, fmt.Errorf("testkit.ParseSupervisorTable: unexpected verdict line part %q", p)
		}
	}
	if !sc.Scan() {
		return t, nil
	}
	header := sc.Text()
	cols := make([]int, len(SupervisorTableColumns))
	for i, name := range SupervisorTableColumns {
		cols[i] = strings.Index(header, name)
		if cols[i] < 0 || (i > 0 && cols[i] <= cols[i-1]) {
			return t, fmt.Errorf("testkit.ParseSupervisorTable: header %q lacks column %q in order", header, name)
		}
	}
	for sc.Scan() {
		line := sc.Text()
		cell := func(i int) string {
			lo := cols[i]
			if lo >= len(line) {
				return ""
			}
			hi := len(line)
			if i+1 < len(cols) && cols[i+1] < hi {
				hi = cols[i+1]
			}
			return strings.TrimSpace(line[lo:hi])
		}
		t.Children = append(t.Children, SupervisorTableRow{
			Child:            cell(0),
			State:            cell(1),
			RestartsLastHour: cell(2),
			LastExit:         cell(3),
			Detail:           cell(4),
		})
	}
	return t, sc.Err()
}
