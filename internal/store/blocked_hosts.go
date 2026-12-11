package store

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	"golang.org/x/net/idna"

	"tidepool/internal/errors"
)

// BlockedHost is an operator's block of one remote host.
type BlockedHost struct {
	Host, Reason, CreatedBy string
	CreatedAt               time.Time
}

// BlockedHosts is the blocked_hosts table. Every host it takes or returns is
// in NormalizeBlockedHost's canonical form.
type BlockedHosts interface {
	// List returns every block, ordered by host.
	List(ctx context.Context) ([]BlockedHost, error)
	// IsBlocked reports whether host (already canonical) is blocked.
	IsBlocked(ctx context.Context, host string) (bool, error)
	// IsBlockedForFollowerWriteTx is IsBlocked on the caller's follower-write
	// transaction. It first takes host's block lock in shared mode until the
	// transaction ends, so an Add of host either commits before the check
	// (and is seen) or waits for the follower write to commit (and then
	// removes the follower it wrote). Call it before writing the follower.
	IsBlockedForFollowerWriteTx(ctx context.Context, tx *sql.Tx, host string) (bool, error)
	// Add records block and, in the same transaction, cancels every pending
	// Group-signed delivery to an inbox on the blocked host
	// (CancelClassHostBlocked) and removes every follower of a hosted Group
	// whose actor id is on the blocked host. It returns how
	// many followers it removed. It holds host's block lock exclusively, so
	// it waits for follower writes of host in flight (see
	// IsBlockedForFollowerWriteTx). A host already blocked is an error
	// satisfying errors.IsAlreadyExists.
	Add(ctx context.Context, block BlockedHost) (removedFollowers int, err error)
	// Remove deletes the block and reports whether one was removed. It
	// restores no follower.
	Remove(ctx context.Context, host string) (bool, error)
}

// blockedHostLockKey is the advisory-lock key of a host's block lock, over
// the host in $1: Add takes it exclusively, a follower write shared.
const blockedHostLockKey = `hashtext('tidepool:blocked_host:' || $1)`

type postgresBlockedHosts struct {
	db *sql.DB
}

// NewBlockedHosts returns the Postgres-backed BlockedHosts.
func NewBlockedHosts(db *sql.DB) BlockedHosts {
	return &postgresBlockedHosts{db: db}
}

func (s *postgresBlockedHosts) List(ctx context.Context) ([]BlockedHost, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT host, reason, created_by, created_at
		FROM blocked_hosts
		ORDER BY host`)
	if err != nil {
		return nil, fmt.Errorf("list blocked hosts: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var blocks []BlockedHost
	for rows.Next() {
		var block BlockedHost
		if err := rows.Scan(&block.Host, &block.Reason, &block.CreatedBy, &block.CreatedAt); err != nil {
			return nil, fmt.Errorf("list blocked hosts: scan: %w", err)
		}
		blocks = append(blocks, block)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list blocked hosts: %w", err)
	}
	return blocks, nil
}

func (s *postgresBlockedHosts) IsBlocked(ctx context.Context, host string) (bool, error) {
	var blocked bool
	err := s.db.QueryRowContext(ctx,
		`SELECT EXISTS (SELECT 1 FROM blocked_hosts WHERE host = $1)`, host).Scan(&blocked)
	if err != nil {
		return false, fmt.Errorf("check blocked host: %w", err)
	}
	return blocked, nil
}

func (s *postgresBlockedHosts) IsBlockedForFollowerWriteTx(ctx context.Context, tx *sql.Tx, host string) (bool, error) {
	if tx == nil {
		return false, errors.NewValidationError("tx", "must not be nil")
	}
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock_shared(`+blockedHostLockKey+`)`, host); err != nil {
		return false, fmt.Errorf("check blocked host: lock: %w", err)
	}
	var blocked bool
	err := tx.QueryRowContext(ctx,
		`SELECT EXISTS (SELECT 1 FROM blocked_hosts WHERE host = $1)`, host).Scan(&blocked)
	if err != nil {
		return false, fmt.Errorf("check blocked host: %w", err)
	}
	return blocked, nil
}

func (s *postgresBlockedHosts) Add(ctx context.Context, block BlockedHost) (int, error) {
	host, err := NormalizeBlockedHost(block.Host)
	if err != nil {
		return 0, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("block host %q: begin: %w", host, err)
	}
	defer func() { _ = tx.Rollback() }()

	// First, before any other lock: wait out follower writes of host in
	// flight, and hold new ones off until the block commits.
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(`+blockedHostLockKey+`)`, host); err != nil {
		return 0, fmt.Errorf("block host %q: lock: %w", host, err)
	}
	result, err := tx.ExecContext(ctx, `
		INSERT INTO blocked_hosts (host, reason, created_by)
		VALUES ($1, $2, $3)
		ON CONFLICT (host) DO NOTHING`, host, block.Reason, block.CreatedBy)
	if err != nil {
		return 0, fmt.Errorf("block host %q: insert: %w", host, err)
	}
	inserted, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("block host %q: rows affected: %w", host, err)
	}
	if inserted == 0 {
		return 0, errors.NewConflictError("blocked host", "host", host)
	}

	// Deliveries before followers: the shared lock order.
	if err := cancelGroupDeliveriesToHost(ctx, tx, host); err != nil {
		return 0, fmt.Errorf("block host %q: %w", host, err)
	}
	removed, err := deleteFollowersOnHost(ctx, tx, host)
	if err != nil {
		return 0, fmt.Errorf("block host %q: %w", host, err)
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("block host %q: commit: %w", host, err)
	}
	return removed, nil
}

// cancelGroupDeliveriesToHost cancels, on tx, every pending unclaimed
// Group-signed delivery (kill_switch_community set) whose target inbox's host
// is host, and every one held on its dropped host (HeldReasonHost), under
// CancelClassHostBlocked. Inbox hosts are matched in Go, as
// deleteFollowersOnHost matches actor ids. A delivery claimed meanwhile is
// left to the worker, whose follower-inbox check refuses it once the block's
// follower deletes commit. The rows are cancelled in seq order, the order a
// host's Drop and Restore lock theirs in.
func cancelGroupDeliveriesToHost(ctx context.Context, tx *sql.Tx, host string) error {
	rows, err := tx.QueryContext(ctx, `
		SELECT activity_id, target_inbox FROM outbound_deliveries
		WHERE kill_switch_community IS NOT NULL
		  AND (state = 'pending' OR (state = 'held' AND held_reason = $1))
		ORDER BY seq`, HeldReasonHost)
	if err != nil {
		return fmt.Errorf("select group deliveries: %w", err)
	}
	type deliveryKey struct{ activityID, targetInbox string }
	var matched []deliveryKey
	for rows.Next() {
		var key deliveryKey
		if err := rows.Scan(&key.activityID, &key.targetInbox); err != nil {
			_ = rows.Close()
			return fmt.Errorf("select group deliveries: scan: %w", err)
		}
		if inboxHost, ok := BlockedHostOfActorID(key.targetInbox); ok && inboxHost == host {
			matched = append(matched, key)
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return fmt.Errorf("select group deliveries: %w", err)
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("select group deliveries: close: %w", err)
	}

	for _, key := range matched {
		if _, err := tx.ExecContext(ctx, `
			UPDATE outbound_deliveries
			SET state = 'cancelled', held_reason = '', held_subject = '', host_held_at = NULL,
			    last_error_class = $3, updated_at = now()
			WHERE activity_id = $1 AND target_inbox = $2
			  AND ((state = 'pending' AND (claimed_until IS NULL OR claimed_until < now())`+notHeldForSettlement+`)
			       OR (state = 'held' AND held_reason = $4))`,
			key.activityID, key.targetInbox, CancelClassHostBlocked, HeldReasonHost); err != nil {
			return fmt.Errorf("cancel group delivery %s to %s: %w", key.activityID, key.targetInbox, err)
		}
	}
	return nil
}

// deleteFollowersOnHost removes, on tx, every Group follower whose actor id's
// host is host by BlockedHostOfActorID, as GroupFollowers.Delete does: a row
// holding a subscription record is left removing, and the subscription sweep
// deletes the record, then the row. It reads every follower and matches in
// Go: a substring filter in SQL would miss actor ids that spell the host
// differently (Unicode for a punycode block, fullwidth letters, an
// uncompressed IPv6 literal). The caller holds host's block lock
// exclusively, so no Follow of host inserts a row meanwhile; a subscribe or
// an Undo can still write a matched row, so each is ended through
// endGroupFollows, which locks it and decides from its committed state (a
// row an Undo already ended is not counted).
func deleteFollowersOnHost(ctx context.Context, tx *sql.Tx, host string) (int, error) {
	// Key order: matched rows are then locked in the order every other follow
	// ending locks them in (endGroupFollows), so the block cannot deadlock
	// with a self-Delete or consent withdrawal of a follower of several Groups.
	rows, err := tx.QueryContext(ctx, `
		SELECT group_did, follower_actor_id FROM group_followers WHERE subscription_state <> $1
		ORDER BY group_did, follower_actor_id`, SubscriptionRemoving)
	if err != nil {
		return 0, fmt.Errorf("select followers: %w", err)
	}
	type followerKey struct{ groupDID, actorID string }
	var matched []followerKey
	for rows.Next() {
		var key followerKey
		if err := rows.Scan(&key.groupDID, &key.actorID); err != nil {
			_ = rows.Close()
			return 0, fmt.Errorf("select followers: scan: %w", err)
		}
		if actorHost, ok := BlockedHostOfActorID(key.actorID); ok && actorHost == host {
			matched = append(matched, key)
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return 0, fmt.Errorf("select followers: %w", err)
	}
	if err := rows.Close(); err != nil {
		return 0, fmt.Errorf("select followers: close: %w", err)
	}

	removed := 0
	for _, key := range matched {
		deleted, err := removeGroupFollower(ctx, tx, key.groupDID, key.actorID)
		if err != nil {
			return 0, err
		}
		if deleted {
			removed++
		}
	}
	return removed, nil
}

func (s *postgresBlockedHosts) Remove(ctx context.Context, host string) (bool, error) {
	result, err := s.db.ExecContext(ctx, `DELETE FROM blocked_hosts WHERE host = $1`, host)
	if err != nil {
		return false, fmt.Errorf("unblock host %q: %w", host, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("unblock host %q: rows affected: %w", host, err)
	}
	return affected > 0, nil
}

// NormalizeBlockedHost canonicalizes an operator-supplied or signer host:
// surrounding space trimmed, any :port and a trailing dot stripped,
// lowercased (after IDNA). An IPv6 literal, bracketed or bare, becomes net.IP's canonical
// text; a domain name with non-ASCII characters becomes its IDNA ASCII
// (punycode) form, so every spelling of one host has one key. Anything that is
// not a bare hostname or IP literal (empty, a scheme, a path, a userinfo '@',
// inner whitespace, other characters a hostname cannot carry) is a
// validation error.
func NormalizeBlockedHost(raw string) (string, error) {
	host := strings.TrimSpace(raw)
	if host == "" {
		return "", errors.NewValidationError("host", "must not be empty")
	}
	if strings.HasPrefix(host, "[") {
		end := strings.IndexByte(host, ']')
		if end < 0 {
			return "", errors.NewValidationError("host", "has an unclosed '['")
		}
		if rest := host[end+1:]; rest != "" && !isPortSuffix(rest) {
			return "", errors.NewValidationError("host", "must be a bare hostname, optionally with a numeric port")
		}
		return canonicalIPv6(host[1:end])
	}
	if strings.Count(host, ":") > 1 {
		return canonicalIPv6(host)
	}
	if i := strings.LastIndexByte(host, ':'); i >= 0 {
		if !isPortSuffix(host[i:]) {
			return "", errors.NewValidationError("host", "must be a bare hostname, optionally with a numeric port")
		}
		host = host[:i]
	}
	host = strings.TrimSuffix(host, ".")
	if host == "" {
		return "", errors.NewValidationError("host", "must not be empty")
	}
	if !isASCII(host) {
		ascii, err := idna.Lookup.ToASCII(host)
		if err != nil {
			return "", errors.NewValidationError("host", "is not a valid internationalized domain name")
		}
		host = strings.TrimSuffix(ascii, ".")
	}
	// Lowercase only after IDNA: lowercasing first turns 'İ' into plain "i"
	// and so maps İ.example onto the different host i.example.
	host = strings.ToLower(host)
	for _, label := range strings.Split(host, ".") {
		if label == "" {
			return "", errors.NewValidationError("host", "must not contain an empty label")
		}
		for _, c := range label {
			if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' && c != '_' {
				return "", errors.NewValidationError("host", "must contain only letters, digits, '-', '_' and '.'")
			}
		}
	}
	return host, nil
}

// BlockedHostOfActorID is the NormalizeBlockedHost form of actorID's host
// (url.URL.Hostname, so brackets and port are dropped first). ok is false for
// an actor id with no host that form accepts, which no block can name. The
// inbox door, the worker and the block's follower purge all match actors
// through it.
func BlockedHostOfActorID(actorID string) (host string, ok bool) {
	parsed, err := url.Parse(actorID)
	if err != nil || parsed.Hostname() == "" {
		return "", false
	}
	host, err = NormalizeBlockedHost(parsed.Hostname())
	if err != nil {
		return "", false
	}
	return host, true
}

// isPortSuffix reports whether s is ":" followed by one or more digits.
func isPortSuffix(s string) bool {
	return len(s) > 1 && s[0] == ':' && strings.Trim(s[1:], "0123456789") == ""
}

// canonicalIPv6 is literal's canonical net.IP text, or a validation error
// when literal is not an IPv6 address.
func canonicalIPv6(literal string) (string, error) {
	ip := net.ParseIP(literal)
	if ip == nil || !strings.Contains(literal, ":") {
		return "", errors.NewValidationError("host", "is not a valid IPv6 literal")
	}
	return ip.String(), nil
}

func isASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}
