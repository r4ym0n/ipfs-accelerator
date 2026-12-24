package control

import (
	"database/sql"
	"errors"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

type Hooks struct {
	OfferImage     func(Candidate) bool
	AfterAdmit     func(Candidate)
	AdmissionEvent func(event string, cand Candidate, fields map[string]any)
}

type Store struct {
	db                   *sql.DB
	mu                   sync.Mutex
	metadataCacheEntries int64
	hooks                Hooks
}

func nowMS() int64 { return time.Now().UnixNano() / int64(time.Millisecond) }

func OpenStore(path string, metadataCacheEntries int, hooks Hooks) (*Store, error) {
	if metadataCacheEntries < 0 {
		metadataCacheEntries = 0
	}
	if path != ":memory:" {
		if dir := filepath.Dir(path); dir != "." && dir != "" {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return nil, err
			}
		}
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	s := &Store{db: db, metadataCacheEntries: int64(metadataCacheEntries), hooks: hooks}
	if err := s.migrate(); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) migrate() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, _ = s.db.Exec(`pragma journal_mode=WAL`)
	if _, err := s.db.Exec(`pragma synchronous=FULL`); err != nil {
		return err
	}
	_, err := s.db.Exec(`
create table if not exists candidates(
  source_key text primary key,
  first_seen integer not null
);
create table if not exists images(
  image_key text primary key,
  status text not null,
  cid text,
  bytes integer,
  error text,
  source_url text,
  updated_at integer not null
);
create table if not exists tokens(
  token_key text primary key,
  chain text not null,
  token text not null,
  symbol text,
  image_key text,
  cid text,
  status text,
  source_url text,
  updated_at integer not null
);
create table if not exists counters(
  key text primary key,
  value integer not null
);
create table if not exists token_sources(
  token_key text primary key,
  first_source text not null,
  first_ms integer not null
);
create table if not exists metadata_cache(
  cache_key text primary key,
  image_ref text not null,
  meta_cid text not null,
  updated_at integer not null
);
create index if not exists metadata_cache_updated on metadata_cache(updated_at);
`)
	if err != nil {
		return err
	}
	rows, err := s.db.Query(`pragma table_info(tokens)`)
	if err != nil {
		return err
	}
	defer rows.Close()
	cols := map[string]bool{}
	for rows.Next() {
		var cid int
		var name, typ string
		var notNull, pk int
		var defaultValue any
		if err := rows.Scan(&cid, &name, &typ, &notNull, &defaultValue, &pk); err != nil {
			return err
		}
		cols[name] = true
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, col := range []struct{ name, typ string }{
		{"meta_cid", "text"},
		{"meta_status", "text"},
		{"ready_ms", "integer"},
	} {
		if !cols[col.name] {
			if _, err := s.db.Exec(`alter table tokens add column ` + col.name + ` ` + col.typ); err != nil {
				return err
			}
		}
	}
	return nil
}

func countTx(tx *sql.Tx, key string, n int64) error {
	_, err := tx.Exec(`insert into counters(key,value) values(?,?)
 on conflict(key) do update set value=value+?`, key, n, n)
	return err
}

func candidateToken(cand Candidate) string {
	token := cand.Token
	if token == "" {
		token = cand.Key
	}
	return strings.ToLower(token)
}

// Admission persists source-event dedupe, token first-seen ownership and the
// enqueue decision atomically. If the bounded queue is full, the transaction is
// rolled back: a row must never be persisted without becoming processable work.
func (s *Store) Admission(q chan<- Candidate, cand Candidate, counterSource string) (Admission, error) {
	if cand.ImageRef != "" && s.hooks.OfferImage != nil {
		s.hooks.OfferImage(cand)
	}
	s.mu.Lock()
	out, queued, queueFull, err := s.admissionLocked(q, cand, counterSource)
	s.mu.Unlock()
	if err != nil {
		return out, err
	}
	if queueFull {
		if err := s.Incr("queue_dropped", 1); err != nil {
			return out, err
		}
		if s.hooks.AdmissionEvent != nil {
			token := candidateToken(cand)
			source := cand.Source
			if source == "" {
				source = "unknown"
			}
			s.hooks.AdmissionEvent("queue_full", cand, map[string]any{"source": source, "token": token})
		}
		return out, nil
	}
	if out.Accepted && s.hooks.AfterAdmit != nil {
		func() {
			defer func() {
				if r := recover(); r != nil {
					log.Printf("post-admission hook failed source=%s token=%s: %v", queued.Source, candidateToken(queued), r)
				}
			}()
			s.hooks.AfterAdmit(queued)
		}()
	}
	return out, nil
}

func (s *Store) admissionLocked(q chan<- Candidate, cand Candidate, counterSource string) (Admission, Candidate, bool, error) {
	source := cand.Source
	if source == "" {
		source = "unknown"
	}
	token := candidateToken(cand)
	tokenKey := cand.Chain + ":" + token
	eventKey := cand.EventKey
	if eventKey == "" {
		eventKey = cand.Key
	}
	if eventKey == "" {
		eventKey = token
	}
	sourceKey := source + ":" + eventKey
	seenMS := cand.SeenMS
	if seenMS == 0 {
		seenMS = nowMS()
	}
	out := Admission{Reason: "duplicate_event", FirstSource: source, FirstMS: seenMS}
	var queued Candidate

	tx, err := s.db.Begin()
	if err != nil {
		return out, queued, false, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	counter := cand.Chain + "_candidates"
	if cand.Chain == "solana" {
		counter = "feed_mints"
	} else if cand.Chain == "bsc" {
		counter = "bsc_candidates"
	}
	if err := countTx(tx, counter, 1); err != nil {
		return out, queued, false, err
	}
	res, err := tx.Exec(`insert or ignore into candidates values(?,?)`, sourceKey, time.Now().Unix())
	if err != nil {
		return out, queued, false, err
	}
	newEvent, err := res.RowsAffected()
	if err != nil {
		return out, queued, false, err
	}
	if newEvent == 1 {
		res, err = tx.Exec(`insert or ignore into token_sources values(?,?,?)`, tokenKey, source, seenMS)
		if err != nil {
			return out, queued, false, err
		}
		newToken, err := res.RowsAffected()
		if err != nil {
			return out, queued, false, err
		}
		if newToken == 1 {
			out.Reason = "first"
			out.Accepted = true
			if err := countTx(tx, "token_first_"+source, 1); err != nil {
				return out, queued, false, err
			}
		} else {
			var priorSource string
			var priorMS int64
			if err := tx.QueryRow(`select first_source,first_ms from token_sources where token_key=?`, tokenKey).Scan(&priorSource, &priorMS); err != nil {
				return out, queued, false, err
			}
			out.FirstSource = priorSource
			out.FirstMS = priorMS
			out.LagMS = max(0, seenMS-priorMS)
			if err := countTx(tx, "token_dup_"+source, 1); err != nil {
				return out, queued, false, err
			}
			if err := countTx(tx, "token_dup_lag_ms_"+source, out.LagMS); err != nil {
				return out, queued, false, err
			}
			if err := countTx(tx, "source_race_lag_ms_total", out.LagMS); err != nil {
				return out, queued, false, err
			}
			if err := countTx(tx, "source_race_lag_count", 1); err != nil {
				return out, queued, false, err
			}
			var status string
			err := tx.QueryRow(`select status from tokens where token_key=?`, tokenKey).Scan(&status)
			exists := err == nil
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return out, queued, false, err
			}
			if priorSource != source && exists && status == "failed" {
				out.Reason = "takeover"
				out.Accepted = true
				if err := countTx(tx, "token_takeover", 1); err != nil {
					return out, queued, false, err
				}
			} else {
				out.Reason = "duplicate_token"
				if err := countTx(tx, "feed_duplicate", 1); err != nil {
					return out, queued, false, err
				}
			}
		}
		if out.Accepted {
			emitSource := counterSource
			if emitSource == "" {
				emitSource = source
			}
			if err := countTx(tx, emitSource+"_emitted", 1); err != nil {
				return out, queued, false, err
			}
			if err := countTx(tx, cand.Chain+"_admitted", 1); err != nil {
				return out, queued, false, err
			}
			queued = cand
			queued.Source = source
			queued.SeenMS = seenMS
			queued.QueuedNS = time.Now().UnixNano()
			select {
			case q <- queued:
			default:
				out.Accepted = false
				out.Reason = "queue_full"
				return out, queued, true, nil
			}
		}
	} else {
		if err := countTx(tx, "feed_duplicate", 1); err != nil {
			return out, queued, false, err
		}
	}
	if err := tx.Commit(); err != nil {
		return out, queued, false, err
	}
	committed = true
	return out, queued, false, nil
}

func (s *Store) incrLocked(key string, n int64) error {
	_, err := s.db.Exec(`insert into counters(key,value) values(?,?) on conflict(key) do update set value=value+?`, key, n, n)
	return err
}

func (s *Store) TokenFirstSeen(chain, token, source string, seenMS int64) (bool, string, int64, error) {
	tokenKey := chain + ":" + strings.ToLower(token)
	s.mu.Lock()
	defer s.mu.Unlock()
	var firstSource string
	var firstMS int64
	err := s.db.QueryRow(`select first_source,first_ms from token_sources where token_key=?`, tokenKey).Scan(&firstSource, &firstMS)
	if err == nil {
		return false, firstSource, firstMS, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return false, "", 0, err
	}
	_, err = s.db.Exec(`insert into token_sources(token_key,first_source,first_ms) values(?,?,?)`, tokenKey, source, seenMS)
	if err != nil {
		return false, "", 0, err
	}
	return true, source, seenMS, nil
}

func (s *Store) CandidateSeen(key string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var one int
	err := s.db.QueryRow(`select 1 from candidates where source_key=?`, key).Scan(&one)
	if err == nil {
		return true, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	_, err = s.db.Exec(`insert into candidates(source_key, first_seen) values(?,?)`, key, time.Now().Unix())
	return false, err
}

func (s *Store) MetadataImage(cacheKey string) (string, error) {
	if cacheKey == "" || s.metadataCacheEntries < 1 {
		return "", nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var ref string
	err := s.db.QueryRow(`select image_ref from metadata_cache where cache_key=?`, cacheKey).Scan(&ref)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	_, err = s.db.Exec(`update metadata_cache set updated_at=? where cache_key=?`, time.Now().UnixNano(), cacheKey)
	return ref, err
}

func (s *Store) MetadataCached(cacheKey, metaCID, imageRef string) (bool, error) {
	if cacheKey == "" || imageRef == "" || len(imageRef) > 2048 || s.metadataCacheEntries < 1 {
		return false, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(`insert into metadata_cache(cache_key,image_ref,meta_cid,updated_at) values(?,?,?,?)
 on conflict(cache_key) do update set image_ref=excluded.image_ref,
 meta_cid=excluded.meta_cid,updated_at=excluded.updated_at`, cacheKey, imageRef, metaCID, time.Now().UnixNano())
	if err != nil {
		return false, err
	}
	var count int64
	if err := s.db.QueryRow(`select count(*) from metadata_cache`).Scan(&count); err != nil {
		return false, err
	}
	excess := count - s.metadataCacheEntries
	if excess > 0 {
		_, err = s.db.Exec(`delete from metadata_cache where cache_key in
   (select cache_key from metadata_cache order by updated_at limit ?)`, excess)
		if err != nil {
			return false, err
		}
	}
	return true, nil
}

func (s *Store) ImageRow(key string) (ImageRow, bool, error) {
	var row ImageRow
	s.mu.Lock()
	err := s.db.QueryRow(`select status,cid,bytes,error,source_url,updated_at from images where image_key=?`, key).
		Scan(&row.Status, &row.CID, &row.Bytes, &row.Error, &row.SourceURL, &row.UpdatedAt)
	s.mu.Unlock()
	if errors.Is(err, sql.ErrNoRows) {
		return row, false, nil
	}
	return row, err == nil, err
}

func (s *Store) ImageDone(key, status, cid string, nbytes int64, errorText, sourceURL string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	if _, err := tx.Exec(`insert into images(image_key,status,cid,bytes,error,source_url,updated_at)
 values(?,?,?,?,?,?,?)
 on conflict(image_key) do update set status=excluded.status,cid=excluded.cid,
 bytes=excluded.bytes,error=excluded.error,source_url=excluded.source_url,
 updated_at=excluded.updated_at`, key, status, cid, nbytes, errorText, sourceURL, time.Now().Unix()); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := countTx(tx, "image_"+status, 1); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

func nilIfEmpty(v string) any {
	if v == "" {
		return nil
	}
	return v
}

func (s *Store) TokenDone(cand Candidate, imageKey, status, cid, sourceURL, metaCID, metaStatus string, readyMS *int64) error {
	tokenKey := cand.Chain + ":" + candidateToken(cand)
	token := cand.Token
	if token == "" {
		token = cand.Key
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(`insert into tokens(token_key,chain,token,symbol,image_key,cid,status,source_url,updated_at,
 meta_cid,meta_status,ready_ms)
 values(?,?,?,?,?,?,?,?,?,?,?,?)
 on conflict(token_key) do update set symbol=excluded.symbol,
 image_key=excluded.image_key,cid=excluded.cid,status=excluded.status,
 source_url=excluded.source_url,updated_at=excluded.updated_at,
 meta_cid=coalesce(excluded.meta_cid,tokens.meta_cid),
 meta_status=coalesce(excluded.meta_status,tokens.meta_status),
 ready_ms=excluded.ready_ms`, tokenKey, cand.Chain, token, cand.Symbol, imageKey, cid,
		status, sourceURL, time.Now().Unix(), nilIfEmpty(metaCID), nilIfEmpty(metaStatus), readyMS)
	return err
}

func stringPtr(v sql.NullString) *string {
	if !v.Valid {
		return nil
	}
	x := v.String
	return &x
}

func intPtr(v sql.NullInt64) *int64 {
	if !v.Valid {
		return nil
	}
	x := v.Int64
	return &x
}

func (s *Store) TokenGet(chain, token string) (TokenRow, bool, error) {
	tokenKey := chain + ":" + strings.ToLower(token)
	var row TokenRow
	var metaCID, metaStatus, firstSource sql.NullString
	var ready sql.NullInt64
	s.mu.Lock()
	err := s.db.QueryRow(`select t.chain,t.token,t.symbol,t.image_key,t.cid,t.status,t.source_url,t.updated_at,
 t.meta_cid,t.meta_status,t.ready_ms,s.first_source
 from tokens t left join token_sources s on s.token_key=t.token_key
 where t.token_key=?`, tokenKey).Scan(&row.Chain, &row.Token, &row.Symbol, &row.ImageKey, &row.CID,
		&row.Status, &row.SourceURL, &row.UpdatedAt, &metaCID, &metaStatus, &ready, &firstSource)
	s.mu.Unlock()
	if errors.Is(err, sql.ErrNoRows) {
		return row, false, nil
	}
	if err != nil {
		return row, false, err
	}
	row.MetaCID = stringPtr(metaCID)
	row.MetaStatus = stringPtr(metaStatus)
	row.ReadyMS = intPtr(ready)
	row.FirstSource = firstSource.String
	return row, true, nil
}

func (s *Store) RecentTokens(limit int) ([]RecentToken, error) {
	s.mu.Lock()
	rows, err := s.db.Query(`select chain,token,cid,status,updated_at from tokens order by updated_at desc limit ?`, limit)
	if err != nil {
		s.mu.Unlock()
		return nil, err
	}
	defer rows.Close()
	var out []RecentToken
	for rows.Next() {
		var row RecentToken
		if err := rows.Scan(&row.Chain, &row.Token, &row.CID, &row.Status, &row.UpdatedAt); err != nil {
			s.mu.Unlock()
			return nil, err
		}
		out = append(out, row)
	}
	s.mu.Unlock()
	return out, rows.Err()
}

func (s *Store) RecentImages(limit int) ([]RecentImage, error) {
	s.mu.Lock()
	rows, err := s.db.Query(`select image_key,status,cid,bytes,error,source_url,updated_at
 from images order by updated_at desc limit ?`, limit)
	if err != nil {
		s.mu.Unlock()
		return nil, err
	}
	defer rows.Close()
	var out []RecentImage
	for rows.Next() {
		var row RecentImage
		if err := rows.Scan(&row.ImageKey, &row.Status, &row.CID, &row.Bytes, &row.Error, &row.SourceURL, &row.UpdatedAt); err != nil {
			s.mu.Unlock()
			return nil, err
		}
		out = append(out, row)
	}
	s.mu.Unlock()
	return out, rows.Err()
}

func (s *Store) Incr(key string, n int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.incrLocked(key, n)
}

func (s *Store) Snapshot() (Snapshot, error) {
	out := Snapshot{Counters: map[string]int64{}, Images: map[string]int64{}}
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.Query(`select key,value from counters`)
	if err != nil {
		return out, err
	}
	for rows.Next() {
		var key string
		var value int64
		if err := rows.Scan(&key, &value); err != nil {
			rows.Close()
			return out, err
		}
		out.Counters[key] = value
	}
	rows.Close()
	rows, err = s.db.Query(`select status,count(*) from images group by status`)
	if err != nil {
		return out, err
	}
	for rows.Next() {
		var key string
		var value int64
		if err := rows.Scan(&key, &value); err != nil {
			rows.Close()
			return out, err
		}
		out.Images[key] = value
	}
	rows.Close()
	if err := s.db.QueryRow(`select count(*) from candidates`).Scan(&out.Candidates); err != nil {
		return out, err
	}
	if err := s.db.QueryRow(`select count(*) from metadata_cache`).Scan(&out.MetadataCache); err != nil {
		return out, err
	}
	return out, nil
}
