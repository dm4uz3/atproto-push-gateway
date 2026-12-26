package store

import (
	"database/sql"
	"fmt"
	"strings"
	"sync"

	_ "github.com/mattn/go-sqlite3"
)

type PushToken struct {
	ActorDID  string
	Platform  string
	PushToken string
	AppID     string
}

type Block struct {
	BlockerDID string
	BlockedDID string
	RKey       string
}

type Follow struct {
	FollowerDID string
	FollowedDID string
	RKey        string
}

type Store struct {
	db         *sql.DB
	mu         sync.RWMutex
	registeredDIDs      map[string]bool
	blocks              map[string]map[string]bool   // blocker -> blocked -> true
	blocksByRKey        map[string]map[string]string // blocker -> rkey -> blocked
	verificationsByRKey map[string]map[string]string // verifier -> rkey -> subject
	follows             map[string]map[string]bool   // follower -> followed -> true
	followsByRKey       map[string]map[string]string // follower -> rkey -> followed
	followsBackfilled   map[string]bool              // DID -> historical follows fully fetched
}

func New(dbPath string) (*Store, error) {
	// immediate: a transaction that reads first and writes later can't be made to
	// wait for the lock, sqlite fails it on the spot with "database is locked"
	db, err := sql.Open("sqlite3", dbPath+"?_journal_mode=WAL&_txlock=immediate")
	if err != nil {
		return nil, err
	}

	if _, err := db.Exec(`
		CREATE TABLE IF NOT EXISTS push_tokens (
			actor_did TEXT NOT NULL,
			platform TEXT NOT NULL CHECK (platform IN ('ios', 'android', 'web')),
			push_token TEXT NOT NULL,
			app_id TEXT NOT NULL,
			created_at TEXT DEFAULT (datetime('now')),
			updated_at TEXT DEFAULT (datetime('now')),
			PRIMARY KEY (actor_did, push_token)
		);
		CREATE TABLE IF NOT EXISTS blocks (
			blocker_did TEXT NOT NULL,
			blocked_did TEXT NOT NULL,
			rkey TEXT NOT NULL DEFAULT '',
			PRIMARY KEY (blocker_did, blocked_did)
		);
		CREATE INDEX IF NOT EXISTS idx_blocks_rkey ON blocks (blocker_did, rkey);
		CREATE TABLE IF NOT EXISTS verifications (
			verifier_did TEXT NOT NULL,
			subject_did TEXT NOT NULL,
			rkey TEXT NOT NULL,
			PRIMARY KEY (verifier_did, rkey)
		);
		CREATE TABLE IF NOT EXISTS blocks_backfilled (
			actor_did TEXT PRIMARY KEY,
			backfilled_at TEXT DEFAULT (datetime('now'))
		);
		CREATE TABLE IF NOT EXISTS follows (
			follower_did TEXT NOT NULL,
			followed_did TEXT NOT NULL,
			rkey TEXT NOT NULL DEFAULT '',
			PRIMARY KEY (follower_did, followed_did)
		);
		CREATE INDEX IF NOT EXISTS idx_follows_rkey ON follows (follower_did, rkey);
		CREATE TABLE IF NOT EXISTS follows_backfilled (
			actor_did TEXT PRIMARY KEY,
			claimed_at TEXT DEFAULT (datetime('now')),
			completed_at TEXT
		);
	`); err != nil {
		return nil, err
	}

	// blocks_backfilled predates completion tracking: it recorded the claim and
	// nothing else, so a failed backfill looked identical to a successful one
	// and never retried. Add the column if it isn't there yet; SQLite has no
	// ADD COLUMN IF NOT EXISTS, so a duplicate-column error is the success case
	// on every run after the first.
	if _, err := db.Exec("ALTER TABLE blocks_backfilled ADD COLUMN completed_at TEXT"); err != nil {
		if !strings.Contains(err.Error(), "duplicate column name") {
			return nil, err
		}
	}

	// Drop claims whose backfill never finished (crash, network error, or the
	// long-standing "we asked the AppView for a PDS endpoint" bug) so the next
	// startup or registerPush retries them. An incomplete follow backfill in
	// particular is not harmless: filtering on a half-empty follow set
	// silently drops real notifications.
	for _, table := range []string{"blocks_backfilled", "follows_backfilled"} {
		if _, err := db.Exec("DELETE FROM " + table + " WHERE completed_at IS NULL"); err != nil {
			return nil, err
		}
	}

	s := &Store{
		db:                  db,
		registeredDIDs:      make(map[string]bool),
		blocks:              make(map[string]map[string]bool),
		blocksByRKey:        make(map[string]map[string]string),
		verificationsByRKey: make(map[string]map[string]string),
		follows:             make(map[string]map[string]bool),
		followsByRKey:       make(map[string]map[string]string),
		followsBackfilled:   make(map[string]bool),
	}

	// loadIntoMemory is called without holding locks because the Store has not
	// been returned yet — no other goroutine can have a reference to it, so
	// there is no concurrent access at this point.
	if err := s.loadIntoMemory(); err != nil {
		return nil, err
	}

	return s, nil
}

func (s *Store) loadIntoMemory() error {
	// Load registered DIDs
	rows, err := s.db.Query("SELECT DISTINCT actor_did FROM push_tokens")
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var did string
		if err := rows.Scan(&did); err != nil {
			return err
		}
		s.registeredDIDs[did] = true
	}

	// Load blocks
	blockRows, err := s.db.Query("SELECT blocker_did, blocked_did, rkey FROM blocks")
	if err != nil {
		return err
	}
	defer blockRows.Close()
	for blockRows.Next() {
		var blocker, blocked, rkey string
		if err := blockRows.Scan(&blocker, &blocked, &rkey); err != nil {
			return err
		}
		if s.blocks[blocker] == nil {
			s.blocks[blocker] = make(map[string]bool)
		}
		s.blocks[blocker][blocked] = true
		if rkey != "" {
			if s.blocksByRKey[blocker] == nil {
				s.blocksByRKey[blocker] = make(map[string]string)
			}
			s.blocksByRKey[blocker][rkey] = blocked
		}
	}

	// Load verifications
	verifRows, err := s.db.Query("SELECT verifier_did, rkey, subject_did FROM verifications")
	if err != nil {
		return err
	}
	defer verifRows.Close()
	for verifRows.Next() {
		var verifier, rkey, subject string
		if err := verifRows.Scan(&verifier, &rkey, &subject); err != nil {
			return err
		}
		if s.verificationsByRKey[verifier] == nil {
			s.verificationsByRKey[verifier] = make(map[string]string)
		}
		s.verificationsByRKey[verifier][rkey] = subject
	}

	// Load follows
	followRows, err := s.db.Query("SELECT follower_did, followed_did, rkey FROM follows")
	if err != nil {
		return err
	}
	defer followRows.Close()
	for followRows.Next() {
		var follower, followed, rkey string
		if err := followRows.Scan(&follower, &followed, &rkey); err != nil {
			return err
		}
		if s.follows[follower] == nil {
			s.follows[follower] = make(map[string]bool)
		}
		s.follows[follower][followed] = true
		if rkey != "" {
			if s.followsByRKey[follower] == nil {
				s.followsByRKey[follower] = make(map[string]string)
			}
			s.followsByRKey[follower][rkey] = followed
		}
	}

	// Load completed follow backfills
	backfillRows, err := s.db.Query("SELECT actor_did FROM follows_backfilled WHERE completed_at IS NOT NULL")
	if err != nil {
		return err
	}
	defer backfillRows.Close()
	for backfillRows.Next() {
		var did string
		if err := backfillRows.Scan(&did); err != nil {
			return err
		}
		s.followsBackfilled[did] = true
	}

	return nil
}

const maxTokensPerDID = 20

func (s *Store) RegisterToken(actorDID, platform, pushToken, appID string) error {
	// Enforce per-DID cap. An upsert on the same (actor_did, push_token) does
	// not grow the count, so count excluding the same token before insert.
	// Wrap the count+insert pair in a transaction so concurrent registrations
	// for the same DID can't each see existing < cap and all insert, which
	// would overshoot the cap by up to N-1.
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var existing int
	if err := tx.QueryRow(
		"SELECT COUNT(*) FROM push_tokens WHERE actor_did = ? AND push_token != ?",
		actorDID, pushToken,
	).Scan(&existing); err != nil {
		return err
	}
	if existing >= maxTokensPerDID {
		return fmt.Errorf("DID %s already has %d tokens (cap: %d)", actorDID, existing, maxTokensPerDID)
	}

	if _, err := tx.Exec(
		`INSERT OR REPLACE INTO push_tokens (actor_did, platform, push_token, app_id, updated_at)
		 VALUES (?, ?, ?, ?, datetime('now'))`,
		actorDID, platform, pushToken, appID,
	); err != nil {
		return err
	}

	if err := tx.Commit(); err != nil {
		return err
	}

	s.mu.Lock()
	s.registeredDIDs[actorDID] = true
	s.mu.Unlock()

	return nil
}

func (s *Store) UnregisterToken(actorDID, platform, pushToken, appID string) error {
	_, err := s.db.Exec(
		`DELETE FROM push_tokens WHERE actor_did = ? AND platform = ? AND push_token = ? AND app_id = ?`,
		actorDID, platform, pushToken, appID,
	)
	if err != nil {
		return err
	}

	// Check if DID still has any tokens
	var count int
	s.db.QueryRow("SELECT COUNT(*) FROM push_tokens WHERE actor_did = ?", actorDID).Scan(&count)
	if count == 0 {
		s.mu.Lock()
		delete(s.registeredDIDs, actorDID)
		s.mu.Unlock()
	}

	return nil
}

func (s *Store) IsRegistered(did string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.registeredDIDs[did]
}

// RegisteredDIDs returns every DID with at least one push token.
func (s *Store) RegisteredDIDs() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	dids := make([]string, 0, len(s.registeredDIDs))
	for did := range s.registeredDIDs {
		dids = append(dids, did)
	}
	return dids
}

func (s *Store) HasRegisteredDIDs() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.registeredDIDs) > 0
}

func (s *Store) GetTokensForDID(did string) ([]PushToken, error) {
	rows, err := s.db.Query(
		"SELECT actor_did, platform, push_token, app_id FROM push_tokens WHERE actor_did = ?",
		did,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var tokens []PushToken
	for rows.Next() {
		var t PushToken
		if err := rows.Scan(&t.ActorDID, &t.Platform, &t.PushToken, &t.AppID); err != nil {
			return nil, err
		}
		tokens = append(tokens, t)
	}
	return tokens, nil
}

func (s *Store) AddBlock(blockerDID, blockedDID, rkey string) error {
	_, err := s.db.Exec(
		"INSERT OR IGNORE INTO blocks (blocker_did, blocked_did, rkey) VALUES (?, ?, ?)",
		blockerDID, blockedDID, rkey,
	)
	if err != nil {
		return err
	}

	s.mu.Lock()
	if s.blocks[blockerDID] == nil {
		s.blocks[blockerDID] = make(map[string]bool)
	}
	s.blocks[blockerDID][blockedDID] = true
	if rkey != "" {
		if s.blocksByRKey[blockerDID] == nil {
			s.blocksByRKey[blockerDID] = make(map[string]string)
		}
		s.blocksByRKey[blockerDID][rkey] = blockedDID
	}
	s.mu.Unlock()

	return nil
}

// MarkBlocksBackfilled claims this DID's historical block fetch. Returns true
// if the row was newly inserted (i.e. this caller should perform the
// backfill), false if someone already has.
func (s *Store) MarkBlocksBackfilled(actorDID string) (bool, error) {
	res, err := s.db.Exec(
		"INSERT OR IGNORE INTO blocks_backfilled (actor_did) VALUES (?)",
		actorDID,
	)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

// MarkBlocksBackfillComplete records that the fetch actually finished, which
// is what stops it being retried at the next startup.
func (s *Store) MarkBlocksBackfillComplete(actorDID string) error {
	_, err := s.db.Exec(
		"UPDATE blocks_backfilled SET completed_at = datetime('now') WHERE actor_did = ?",
		actorDID,
	)
	return err
}

// RemoveBlockByRKey looks up a block by blocker DID and rkey, then removes it.
// Returns the blocked DID if found, or empty string if not found.
func (s *Store) RemoveBlockByRKey(blockerDID, rkey string) (string, error) {
	s.mu.RLock()
	blockedDID := ""
	if s.blocksByRKey[blockerDID] != nil {
		blockedDID = s.blocksByRKey[blockerDID][rkey]
	}
	s.mu.RUnlock()

	if blockedDID == "" {
		return "", nil
	}

	if err := s.RemoveBlock(blockerDID, blockedDID); err != nil {
		return "", err
	}

	s.mu.Lock()
	if s.blocksByRKey[blockerDID] != nil {
		delete(s.blocksByRKey[blockerDID], rkey)
	}
	s.mu.Unlock()

	return blockedDID, nil
}

func (s *Store) RemoveBlock(blockerDID, blockedDID string) error {
	_, err := s.db.Exec(
		"DELETE FROM blocks WHERE blocker_did = ? AND blocked_did = ?",
		blockerDID, blockedDID,
	)
	if err != nil {
		return err
	}

	s.mu.Lock()
	if s.blocks[blockerDID] != nil {
		delete(s.blocks[blockerDID], blockedDID)
	}
	s.mu.Unlock()

	return nil
}

func (s *Store) IsBlocked(actorDID, targetDID string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()

	// Check both directions
	if s.blocks[targetDID] != nil && s.blocks[targetDID][actorDID] {
		return true // target blocked the actor
	}
	if s.blocks[actorDID] != nil && s.blocks[actorDID][targetDID] {
		return true // actor blocked the target
	}
	return false
}

func (s *Store) GetStats() (tokenCount int, blockCount int, didCount int) {
	s.db.QueryRow("SELECT COUNT(*) FROM push_tokens").Scan(&tokenCount)
	s.db.QueryRow("SELECT COUNT(*) FROM blocks").Scan(&blockCount)
	s.mu.RLock()
	didCount = len(s.registeredDIDs)
	s.mu.RUnlock()
	return
}

// GetFollowStats returns the number of tracked follow edges and the number of
// DIDs whose historical follows have been fully backfilled.
func (s *Store) GetFollowStats() (followCount int, backfilledDIDs int) {
	s.db.QueryRow("SELECT COUNT(*) FROM follows").Scan(&followCount)
	s.mu.RLock()
	backfilledDIDs = len(s.followsBackfilled)
	s.mu.RUnlock()
	return
}

// AddFollow records that followerDID follows followedDID. Only follows whose
// follower is registered with this gateway are worth storing — the follow
// graph is only ever consulted as "does this recipient follow that actor".
func (s *Store) AddFollow(followerDID, followedDID, rkey string) error {
	_, err := s.db.Exec(
		"INSERT OR REPLACE INTO follows (follower_did, followed_did, rkey) VALUES (?, ?, ?)",
		followerDID, followedDID, rkey,
	)
	if err != nil {
		return err
	}

	s.mu.Lock()
	if s.follows[followerDID] == nil {
		s.follows[followerDID] = make(map[string]bool)
	}
	s.follows[followerDID][followedDID] = true
	if rkey != "" {
		if s.followsByRKey[followerDID] == nil {
			s.followsByRKey[followerDID] = make(map[string]string)
		}
		s.followsByRKey[followerDID][rkey] = followedDID
	}
	s.mu.Unlock()

	return nil
}

// RemoveFollowByRKey looks up a follow by follower DID and rkey, then removes
// it. Returns the followed DID if found, or empty string if not found.
func (s *Store) RemoveFollowByRKey(followerDID, rkey string) (string, error) {
	s.mu.RLock()
	followedDID := ""
	if s.followsByRKey[followerDID] != nil {
		followedDID = s.followsByRKey[followerDID][rkey]
	}
	s.mu.RUnlock()

	if followedDID == "" {
		return "", nil
	}

	if _, err := s.db.Exec(
		"DELETE FROM follows WHERE follower_did = ? AND followed_did = ?",
		followerDID, followedDID,
	); err != nil {
		return "", err
	}

	s.mu.Lock()
	if s.follows[followerDID] != nil {
		delete(s.follows[followerDID], followedDID)
	}
	if s.followsByRKey[followerDID] != nil {
		delete(s.followsByRKey[followerDID], rkey)
	}
	s.mu.Unlock()

	return followedDID, nil
}

// IsFollowing reports whether followerDID follows followedDID, according to
// the follow graph this gateway has mirrored. Only meaningful for DIDs where
// HasCompleteFollows is true.
func (s *Store) IsFollowing(followerDID, followedDID string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.follows[followerDID] != nil && s.follows[followerDID][followedDID]
}

// ClaimFollowsBackfill claims the historical follow fetch for this DID.
// Returns true if the caller won the claim and should perform the backfill.
// The claim is only converted into "this DID's follow set is trustworthy" by a
// later MarkFollowsBackfillComplete.
func (s *Store) ClaimFollowsBackfill(actorDID string) (bool, error) {
	res, err := s.db.Exec(
		"INSERT OR IGNORE INTO follows_backfilled (actor_did) VALUES (?)",
		actorDID,
	)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

// MarkFollowsBackfillComplete records that this DID's follow set is complete,
// which is what allows follows-based filtering to be enforced for it.
func (s *Store) MarkFollowsBackfillComplete(actorDID string) error {
	if _, err := s.db.Exec(
		"UPDATE follows_backfilled SET completed_at = datetime('now') WHERE actor_did = ?",
		actorDID,
	); err != nil {
		return err
	}

	s.mu.Lock()
	s.followsBackfilled[actorDID] = true
	s.mu.Unlock()

	return nil
}

// ReleaseFollowsBackfill drops a failed claim so the next registerPush retries
// it.
func (s *Store) ReleaseFollowsBackfill(actorDID string) error {
	_, err := s.db.Exec(
		"DELETE FROM follows_backfilled WHERE actor_did = ? AND completed_at IS NULL",
		actorDID,
	)
	return err
}

// HasCompleteFollows reports whether this DID's follow set has been fully
// backfilled. Filtering on "people I follow" is only safe once it has — before
// that the follow set is partial and enforcing it would silently swallow
// notifications.
func (s *Store) HasCompleteFollows(did string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.followsBackfilled[did]
}

func (s *Store) AddVerification(verifierDID, subjectDID, rkey string) error {
	_, err := s.db.Exec(
		"INSERT OR REPLACE INTO verifications (verifier_did, subject_did, rkey) VALUES (?, ?, ?)",
		verifierDID, subjectDID, rkey,
	)
	if err != nil {
		return err
	}

	s.mu.Lock()
	if s.verificationsByRKey[verifierDID] == nil {
		s.verificationsByRKey[verifierDID] = make(map[string]string)
	}
	s.verificationsByRKey[verifierDID][rkey] = subjectDID
	s.mu.Unlock()

	return nil
}

// RemoveVerificationByRKey removes a verification by verifier DID and rkey.
// Returns the subject DID if found, or empty string if not found.
func (s *Store) RemoveVerificationByRKey(verifierDID, rkey string) (string, error) {
	s.mu.RLock()
	subjectDID := ""
	if s.verificationsByRKey[verifierDID] != nil {
		subjectDID = s.verificationsByRKey[verifierDID][rkey]
	}
	s.mu.RUnlock()

	if subjectDID == "" {
		return "", nil
	}

	_, err := s.db.Exec(
		"DELETE FROM verifications WHERE verifier_did = ? AND rkey = ?",
		verifierDID, rkey,
	)
	if err != nil {
		return "", err
	}

	s.mu.Lock()
	if s.verificationsByRKey[verifierDID] != nil {
		delete(s.verificationsByRKey[verifierDID], rkey)
	}
	s.mu.Unlock()

	return subjectDID, nil
}

func (s *Store) Close() error {
	return s.db.Close()
}
