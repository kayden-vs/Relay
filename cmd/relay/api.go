package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
)

type engine struct {
	db     *sql.DB
	p      profile
	log    *slog.Logger
	meters *telemetry
}

type envelope struct {
	ID       string          `json:"id,omitempty"`
	Type     string          `json:"type"`
	Version  string          `json:"schema_version"`
	Occurred time.Time       `json:"occurred_at"`
	Data     json.RawMessage `json:"data"`
}

func reply(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func reject(w http.ResponseWriter, status int, code string) {
	reply(w, status, map[string]string{"code": code})
}

func canonical(s string) string {
	id, err := uuid.Parse(s)
	if err != nil || len(s) != 36 {
		return ""
	}
	return id.String()
}

func (e *engine) authorized(next func(http.ResponseWriter, *http.Request, string)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
		defer cancel()
		r = r.WithContext(ctx)
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		id, secret, _ := strings.Cut(token, ".")
		if !ok || canonical(id) == "" {
			reject(w, 401, "unauthorized")
			return
		}
		var project string
		var verifier []byte
		err := e.db.QueryRowContext(ctx, "SELECT project,verifier FROM publisher_keys WHERE id=$1 AND NOT revoked", id).Scan(&project, &verifier)
		hash := sha256.Sum256([]byte(secret))
		if errors.Is(err, sql.ErrNoRows) || err == nil && subtle.ConstantTimeCompare(hash[:], verifier) != 1 {
			reject(w, 401, "unauthorized")
			return
		}
		if err != nil {
			reject(w, 503, "unavailable")
			return
		}
		next(w, r, project)
	}
}

func fingerprint(fields ...[]byte) []byte {
	h := sha256.New()
	for _, f := range fields {
		h.Write(binary.BigEndian.AppendUint64(nil, uint64(len(f))))
		h.Write(f)
	}
	return h.Sum(nil)
}

type acceptance struct {
	Event    string `json:"event_id"`
	Delivery string `json:"delivery_id"`
}

func (e *engine) accept(w http.ResponseWriter, r *http.Request, project string) {
	start := time.Now()
	ctx, span := startAcceptance(r.Context())
	defer span.End()
	recipient, endpoint := canonical(r.PathValue("recipientID")), canonical(r.PathValue("endpointID"))
	key := r.Header.Get("Idempotency-Key")
	if recipient == "" || endpoint == "" {
		reject(w, 404, "not_found")
		return
	}
	if key == "" || len(key) > 256 || strings.ContainsRune(key, 0) {
		reject(w, 400, "invalid_request")
		return
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, int64(e.p.Ingress)))
	if err != nil {
		var limit *http.MaxBytesError
		if errors.As(err, &limit) {
			reject(w, 413, "payload_too_large")
		} else {
			reject(w, 400, "invalid_request")
		}
		return
	}
	var body envelope
	if json.Unmarshal(raw, &body) != nil || body.ID != "" || strings.ContainsRune(body.Type, 0) || body.Type == "" || body.Version == "" || body.Occurred.IsZero() || len(body.Data) == 0 || body.Data[0] != '{' {
		reject(w, 400, "invalid_request")
		return
	}
	sum := fingerprint([]byte("v1"), []byte(recipient), []byte(endpoint), raw)
	tx, err := e.db.BeginTx(ctx, nil)
	if err != nil {
		reject(w, 503, "unavailable")
		return
	}
	defer tx.Rollback()
	// All admissions share the instance lock. READ COMMITTED takes fresh usage snapshots after waiting.
	if _, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(731426)"); err != nil {
		reject(w, 503, "unavailable")
		return
	}
	var version string
	var enabled bool
	err = tx.QueryRowContext(ctx, "SELECT current_version,enabled FROM endpoints WHERE project=$1 AND recipient=$2 AND id=$3 FOR SHARE", project, recipient, endpoint).Scan(&version, &enabled)
	if errors.Is(err, sql.ErrNoRows) {
		reject(w, 404, "not_found")
		return
	}
	if err != nil {
		reject(w, 503, "unavailable")
		return
	}
	var result acceptance
	var prior []byte
	err = tx.QueryRowContext(ctx, "SELECT e.id,d.id,e.fingerprint FROM events e JOIN deliveries d ON d.event=e.id WHERE e.project=$1 AND e.idem_key=$2", project, key).Scan(&result.Event, &result.Delivery, &prior)
	if err == nil {
		if !bytes.Equal(prior, sum) {
			reject(w, 409, "idempotency_conflict")
			return
		}
		w.Header().Set("Idempotent-Replay", "true")
		reply(w, 202, result)
		return
	}
	if !errors.Is(err, sql.ErrNoRows) {
		reject(w, 503, "unavailable")
		return
	}
	if !enabled {
		reject(w, 409, "endpoint_disabled")
		return
	}
	result = acceptance{uuid.NewString(), uuid.NewString()}
	body.ID = result.Event
	encoded, err := json.Marshal(body)
	if err != nil || len(encoded) > e.p.Envelope {
		reject(w, 413, "payload_too_large")
		return
	}
	var fits bool
	err = tx.QueryRowContext(ctx, `SELECT count(*) < $2 AND count(*) FILTER(WHERE project=$1)<$3
 AND coalesce(sum(octet_length(body)),0)+$4 <= $5 AND coalesce(sum(octet_length(body)) FILTER(WHERE project=$1),0)+$4 <= $6
 AND count(*) FILTER(WHERE state IN ('pending','leased','blocked'))<$7 AND count(*) FILTER(WHERE project=$1 AND state IN ('pending','leased','blocked'))<$8
 FROM events JOIN deliveries ON event=events.id`, project, e.p.InstanceEvents, e.p.ProjectEvents, len(encoded), e.p.InstanceBytes, e.p.ProjectBytes, e.p.InstanceOutstanding, e.p.ProjectOutstanding).Scan(&fits)
	if err != nil {
		reject(w, 503, "unavailable")
		return
	}
	if !fits {
		reject(w, 429, "quota_exceeded")
		return
	}
	_, err = tx.ExecContext(ctx, `WITH accepted AS (INSERT INTO events(id,project,recipient,endpoint,version,idem_key,fingerprint,body,traceparent,event_type) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$14,$15) RETURNING created_at,payload_expires)
 INSERT INTO deliveries(id,event,deadline,budget,base_ms,cap_ms) SELECT $9,$1,least(payload_expires,created_at+$10*interval '1 ms'),$11,$12,$13 FROM accepted`, result.Event, project, recipient, endpoint, version, key, sum, encoded, result.Delivery, e.p.AgeMS, e.p.Attempts, e.p.BaseMS, e.p.CapMS, traceParent(ctx), body.Type)
	if err != nil || tx.Commit() != nil {
		reject(w, 503, "unavailable")
		return
	}
	checkpoint("accepted")
	w.Header().Set("Idempotent-Replay", "false")
	reply(w, 202, result)
	e.log.Info("accepted", "event", result.Event, "delivery", result.Delivery, "trace_id", span.SpanContext().TraceID().String(), "elapsed", time.Since(start))
}

const eventView = `SELECT jsonb_build_object('event_id',e.id,'recipient_id',e.recipient,'endpoint_id',e.endpoint,'version_id',e.version,'created_at',e.created_at,'type',e.event_type,'deliveries',jsonb_build_array(d.id),'counts',jsonb_build_object(d.state,1)) FROM events e JOIN deliveries d ON d.event=e.id WHERE e.project=$1 AND e.id=$2`
const deliveryView = `SELECT jsonb_build_object('delivery_id',d.id,'event_id',event,'state',state,'reason',reason,'due',due,'deadline',deadline,'attempts',coalesce((SELECT jsonb_agg(jsonb_build_object('id',a.id,'generation',a.generation,'allocated_at',allocated_at,'key_id',key_id,'observations',coalesce((SELECT jsonb_agg(to_jsonb(o)-'attempt' ORDER BY at) FROM observations o WHERE attempt=a.id),'[]')) ORDER BY generation) FROM attempts a WHERE delivery=d.id),'[]')) FROM deliveries d JOIN events e ON e.id=d.event WHERE e.project=$1 AND d.id=$2`

func (e *engine) inspect(query string) func(http.ResponseWriter, *http.Request, string) {
	return func(w http.ResponseWriter, r *http.Request, project string) {
		var raw json.RawMessage
		id := canonical(r.PathValue("id"))
		if id == "" {
			reject(w, 404, "not_found")
			return
		}
		err := e.db.QueryRowContext(r.Context(), query, project, id).Scan(&raw)
		if errors.Is(err, sql.ErrNoRows) {
			reject(w, 404, "not_found")
		} else if err != nil {
			reject(w, 503, "unavailable")
		} else {
			reply(w, 200, raw)
		}
	}
}

func (e *engine) exportEvents(w http.ResponseWriter, r *http.Request, project string) {
	after := r.URL.Query().Get("after")
	if after == "" {
		after = uuid.Nil.String()
	}
	if canonical(after) == "" {
		reject(w, 400, "invalid_request")
		return
	}
	rows, err := e.db.QueryContext(r.Context(), "SELECT e.id,d.id FROM events e JOIN deliveries d ON d.event=e.id WHERE project=$1 AND e.id>$2 ORDER BY e.id LIMIT 100", project, after)
	if err != nil {
		reject(w, 503, "unavailable")
		return
	}
	defer rows.Close()
	records := []acceptance{}
	for rows.Next() {
		var v acceptance
		if rows.Scan(&v.Event, &v.Delivery) != nil {
			reject(w, 503, "unavailable")
			return
		}
		records = append(records, v)
	}
	if rows.Err() != nil {
		reject(w, 503, "unavailable")
		return
	}
	reply(w, 200, records)
}
