package core

import "encoding/json"

// EncodeFetchResponse is the shared CLI JSON and MCP text encoding. The final
// newline counts toward the same rendered character bound as a query page.
func EncodeFetchResponse(response *FetchResponse) ([]byte, error) {
	buf, err := json.MarshalIndent(response, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(buf, '\n'), nil
}
