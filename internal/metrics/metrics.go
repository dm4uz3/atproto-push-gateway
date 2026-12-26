// Package metrics serves the gateway's counters in prometheus text format.
package metrics

import (
	"fmt"
	"net/http"

	"github.com/dracoblue/atproto-push-gateway/internal/jetstream"
	"github.com/dracoblue/atproto-push-gateway/internal/store"
)

func Handler(s *store.Store, jetstreamStats func() jetstream.Stats) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		write := func(name, kind, help string, value int64) {
			fmt.Fprintf(w, "# HELP %[1]s %[2]s\n# TYPE %[1]s %[3]s\n%[1]s %[4]d\n", name, help, kind, value)
		}

		js := jetstreamStats()
		write("push_gateway_pushes_sent_total", "counter", "Notifications accepted by the push provider.", js.PushesSent)
		write("push_gateway_push_errors_total", "counter", "Notifications that failed to send.", js.PushErrors)
		write("push_gateway_events_received_total", "counter", "Jetstream events received.", js.EventsReceived)
		write("push_gateway_received_bytes_total", "counter", "Jetstream bytes received.", js.BytesReceived)
		write("push_gateway_events_matched_total", "counter", "Events that produced a notification.", js.MatchedEvents)
		write("push_gateway_events_filtered_total", "counter", "Events held back by recipient filtering.", js.FilteredEvents)
		write("push_gateway_events_dropped_total", "counter", "Events dropped because the dispatch queue was full.", js.EventsDropped)
		// microseconds since the epoch, compare against time() to see how far behind we are
		write("push_gateway_jetstream_cursor_microseconds", "gauge", "Jetstream cursor of the last event.", js.LastCursor)

		tokens, blocks, dids := s.GetStats()
		follows, followsReady := s.GetFollowStats()
		write("push_gateway_tokens", "gauge", "Registered push tokens.", int64(tokens))
		write("push_gateway_registered_dids", "gauge", "Accounts with at least one push token.", int64(dids))
		write("push_gateway_tracked_blocks", "gauge", "Mirrored block records.", int64(blocks))
		write("push_gateway_tracked_follows", "gauge", "Mirrored follow records.", int64(follows))
		write("push_gateway_follows_ready_dids", "gauge", "Accounts whose follow backfill completed.", int64(followsReady))
	})
}
