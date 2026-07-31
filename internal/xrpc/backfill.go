package xrpc

import (
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"time"

	"github.com/dracoblue/atproto-push-gateway/internal/did"
)

// backfillClient talks to whatever PDS a DID document points at, so it needs
// the same SSRF guards the DID resolver uses.
var backfillClient = did.NewSafeHTTPClient(10 * time.Second)

// backfillRecords pages through a repo collection and hands each record's
// subject DID and rkey to visit. Both collections we care about (blocks,
// follows) are `{subject: did}` records, so one pager does.
//
// The request goes to the repo's own PDS, resolved from its DID document.
// com.atproto.repo.* is a PDS API: the public AppView answers it with HTTP
// 501, which silently produced empty backfills for a long time.
//
// Returns the number of records visited and the first error encountered. A
// partial result plus an error means some pages landed and some did not — it
// is the caller's job to decide whether that is acceptable.
func (h *Handler) backfillRecords(
	actorDID, collection string,
	maxPages int,
	visit func(subjectDID, rkey string) error,
) (int, error) {
	if h.didResolver == nil {
		return 0, fmt.Errorf("no DID resolver configured")
	}
	doc, err := h.didResolver.ResolveDID(actorDID)
	if err != nil {
		return 0, fmt.Errorf("resolving DID: %w", err)
	}
	pds, err := did.PDSEndpoint(doc)
	if err != nil {
		return 0, err
	}

	cursor := ""
	total := 0

	for page := 0; page < maxPages; page++ {
		u, _ := url.Parse(pds + "/xrpc/com.atproto.repo.listRecords")
		q := u.Query()
		q.Set("repo", actorDID)
		q.Set("collection", collection)
		q.Set("limit", "100")
		if cursor != "" {
			q.Set("cursor", cursor)
		}
		u.RawQuery = q.Encode()

		resp, err := backfillClient.Get(u.String())
		if err != nil {
			return total, err
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		resp.Body.Close()

		if resp.StatusCode != 200 {
			return total, fmt.Errorf("HTTP %d", resp.StatusCode)
		}

		var out struct {
			Records []struct {
				URI   string `json:"uri"`
				Value struct {
					Subject string `json:"subject"`
				} `json:"value"`
			} `json:"records"`
			Cursor string `json:"cursor"`
		}
		if err := json.Unmarshal(body, &out); err != nil {
			return total, fmt.Errorf("parse: %w", err)
		}

		for _, rec := range out.Records {
			if rec.Value.Subject == "" {
				continue
			}
			rkey := uriRKey(rec.URI)
			if rkey == "" {
				return total, fmt.Errorf("record with empty rkey (uri=%q)", rec.URI)
			}
			if err := visit(rec.Value.Subject, rkey); err != nil {
				return total, err
			}
			total++
		}

		if out.Cursor == "" {
			return total, nil
		}
		cursor = out.Cursor
	}

	return total, fmt.Errorf("hit the %d-page cap without reaching the end of %s", maxPages, collection)
}

// uriRKey returns the last path segment of an at:// URI, which is the rkey.
func uriRKey(uri string) string {
	for i := len(uri) - 1; i >= 0; i-- {
		if uri[i] == '/' {
			return uri[i+1:]
		}
	}
	return ""
}
