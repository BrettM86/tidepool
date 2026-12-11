package ingest

import (
	"context"
	"database/sql"

	"tidepool/internal/ap"
)

// VoteAggregator consumes Like/Dislike activities. votes.Aggregator
// implements this interface with the bridge-side aggregate store behind the
// social.coves.bridge.getVoteAggregates XRPC (task 07); a vote by a bridged
// voter who already has a repo can become a social.coves.feed.vote record in
// that repo instead (PLAN.md decision 21). Ingest only defines the seam and
// hands activities over.
type VoteAggregator interface {
	// ApplyVote records one Like or Dislike. vote is the (possibly
	// Announce-unwrapped) activity: Type is Like or Dislike, Actor is the
	// voter, Object is the voted-on AP object. communityIRI is the
	// announcing community's AP id, and must be the HTTP-signature-verified
	// signer of the Announce: the aggregator trusts it to vouch for the
	// vote's origin (community_vouched). Ingest never passes "" (bare votes
	// are dropped before they reach the aggregator), and the aggregator
	// drops a vote that arrives with "".
	ApplyVote(ctx context.Context, vote *ap.Object, communityIRI string) error

	// ApplyDirectVote records one Like or Dislike the Coves inbox received
	// directly, signed by its voter (vote.Actor is that signer), that the
	// direct-delivery gate admitted for the hosted Group groupActorID. The
	// aggregator stores it as verified by its signature, with no fetch.
	// counted, when not nil, runs inside the transaction that writes the
	// vote's vote_events row, and only when one is written; its error rolls
	// the vote back.
	ApplyDirectVote(ctx context.Context, vote *ap.Object, groupActorID string,
		counted func(ctx context.Context, tx *sql.Tx) error) error

	// RetractVote undoes a previously applied vote (Undo{Like|Dislike});
	// vote is the inner activity being undone. communityIRI is the
	// announcing community's AP id; ingest never passes "" (bare undos of
	// votes are dropped before they reach the aggregator), and the
	// aggregator drops a retraction that arrives with "".
	RetractVote(ctx context.Context, vote *ap.Object, communityIRI string) error

	// RetractDirectVote undoes a vote applied by ApplyDirectVote, for an
	// Undo the direct-delivery gate admitted for the hosted Group
	// groupActorID; vote.Actor is the Undo's signer. retracted, when not
	// nil, runs inside the transaction that marks a vote_events row undone,
	// and only when one is; its error rolls the retraction back.
	RetractDirectVote(ctx context.Context, vote *ap.Object, groupActorID string,
		retracted func(ctx context.Context, tx *sql.Tx) error) error
}
