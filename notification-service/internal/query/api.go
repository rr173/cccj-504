// Package query is the read side of the service. It serves delivery records
// exclusively from PostgreSQL (notification_deliveries), never from the
// buses: the query path is therefore unaffected by the migration topology.
package query

import (
	"encoding/json"
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/example/notification-service/internal/migrate"
	"github.com/example/notification-service/internal/store"
)

// API bundles the read-only HTTP handlers.
type API struct {
	ledger  store.Ledger
	service *migrate.Service
}

// NewAPI constructs the router with all read endpoints.
func NewAPI(ledger store.Ledger, service *migrate.Service) http.Handler {
	api := &API{ledger: ledger, service: service}
	r := chi.NewRouter()
	r.Get("/customers/{customerID}/deliveries", api.deliveries)
	r.Get("/customers/{customerID}/progress", api.progress)
	r.Get("/migration/status", api.status)
	r.Get("/health", api.health)
	return r
}

func (a *API) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// deliveries returns the contiguous delivered notifications of a customer,
// newest last, optionally limited via ?limit=.
func (a *API) deliveries(w http.ResponseWriter, r *http.Request) {
	customerID := chi.URLParam(r, "customerID")
	if customerID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "customerID required"})
		return
	}
	limit := 0
	if v := r.URL.Query().Get("limit"); v != "" {
		if _, err := parseInt(v, &limit); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid limit"})
			return
		}
	}
	rows, err := a.ledger.Delivered(r.Context(), customerID, limit)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if rows == nil {
		rows = []store.DeliveredRow{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"customer_id": customerID, "deliveries": rows})
}

// progress exposes the gap/high-water state for one customer.
func (a *API) progress(w http.ResponseWriter, r *http.Request) {
	customerID := chi.URLParam(r, "customerID")
	pr, err := a.ledger.Progress(r.Context(), customerID)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, pr)
}

// status exposes the operator-visible migration state.
func (a *API) status(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, a.service.Status(r.Context()))
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func parseInt(s string, out *int) (int, error) {
	n := 0
	neg := false
	for i, ch := range s {
		if i == 0 && ch == '-' {
			neg = true
			continue
		}
		if ch < '0' || ch > '9' {
			return 0, errInvalidNumber
		}
		n = n*10 + int(ch-'0')
	}
	if neg {
		n = -n
	}
	*out = n
	return n, nil
}

type staticError string

func (e staticError) Error() string { return string(e) }

const errInvalidNumber = staticError("invalid number")
