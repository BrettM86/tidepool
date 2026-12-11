package fanout

import (
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/consume"
	"tidepool/internal/identity"
	"tidepool/internal/outbound"
	"tidepool/internal/personas"
	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

// Chunk 14b: GET /ap/object of a native post or comment announced by a hosted
// Group serves the Page or Note as it was last announced, cached and
// invalidated on every change of the served document, and a Tombstone once
// the subject is deleted or held.

// getObject fetches objectID through the personas handler at the user
// origin and returns the status, Content-Type and decoded body.
func getObject(t *testing.T, w *fanoutWorld, objectID string) (int, string, map[string]any) {
	t.Helper()
	return w.getUserOriginWithType(t, strings.TrimPrefix(objectID, fanUserOrigin))
}

// requireServedObject asserts objectID answers 200 as an AS2 document and
// returns it.
func requireServedObject(t *testing.T, w *fanoutWorld, objectID string) map[string]any {
	t.Helper()
	code, contentType, body := getObject(t, w, objectID)
	require.Equal(t, http.StatusOK, code, "GET %s", objectID)
	require.Contains(t, contentType, "application/activity+json")
	require.NotNil(t, body, "the object is JSON")
	return body
}

// assertServedAs asserts the served document carries the announced inner
// object's type, id, content, attributedTo and audience, the Group being the
// audience.
func assertServedAs(t *testing.T, served, announced map[string]any) {
	t.Helper()
	for _, field := range []string{"type", "id", "content", "attributedTo", "audience"} {
		require.Contains(t, announced, field, "the announced object has %s", field)
		assert.Equal(t, announced[field], served[field], "served %s", field)
	}
	assert.Equal(t, "https://coves.social/ap/actor/did:plc:fanoutgroup0000000000001", served["audience"])
}

// announcedObject is the inner object of the Group's Announce{innerKind} of
// objectID, as the fan-out stored it.
func announcedObject(t *testing.T, w *fanoutWorld, innerKind, objectID string) map[string]any {
	t.Helper()
	return objectAt(t, announceOf(t, groupAnnounces(t, w.db), innerKind, objectID).Payload, "object", "object")
}

// assertTombstone asserts objectID answers 410 with an AS2 Tombstone of
// formerType.
func assertTombstone(t *testing.T, w *fanoutWorld, objectID, formerType string) {
	t.Helper()
	code, contentType, body := getObject(t, w, objectID)
	require.Equal(t, http.StatusGone, code, "GET %s", objectID)
	assert.Contains(t, contentType, "application/activity+json")
	require.NotNil(t, body, "the Tombstone is JSON")
	assert.Equal(t, "Tombstone", body["type"])
	assert.Equal(t, objectID, body["id"], "the Tombstone names the object URL")
	assert.Equal(t, formerType, body["formerType"])
}

// clearFollowers leaves the Group with no follower at all.
func clearFollowers(t *testing.T, w *fanoutWorld) {
	t.Helper()
	_, err := w.db.ExecContext(context.Background(), `DELETE FROM group_followers WHERE group_did = $1`, fanGroupDID)
	require.NoError(t, err)
}

// B2 (acceptance): an announced native post and native comment are served
// as the Page and Note the Group announced; a Group with no follower still
// serves its announced post.
func TestHostedObject_AnnouncedSubjectsAreServed(t *testing.T) {
	t.Run("native post and native comment", func(t *testing.T) {
		w := newFanoutWorld(t)
		svc := w.newService(t, atClock(fanNow))
		authorPost(t, svc, "create", fanPostRKey, fanCIDA, "content A")
		accept(t, svc, "create", fanPostURI, fanCIDA)
		comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
			commentRecord(fanPostURI, fanPostURI, "comment content A"))

		page := requireServedObject(t, w, fanPageID)
		assert.Equal(t, "Page", page["type"])
		assert.Equal(t, fanPageID, page["id"])
		assert.Equal(t, fanAuthorActorID, page["attributedTo"])
		assert.Equal(t, "https://www.w3.org/ns/activitystreams", page["@context"],
			"the standalone object carries its own context")
		assertServedAs(t, page, announcedObject(t, w, "Create", fanPageID))

		note := requireServedObject(t, w, fanNoteID)
		assert.Equal(t, "Note", note["type"])
		assert.Equal(t, fanNoteID, note["id"])
		assert.Equal(t, fanCommenterActorID, note["attributedTo"])
		assert.Contains(t, note["content"], "comment content A")
		assert.Equal(t, "https://www.w3.org/ns/activitystreams", note["@context"],
			"the standalone object carries its own context")
		assertServedAs(t, note, announcedObject(t, w, "Create", fanNoteID))
	})

	t.Run("a Group with no follower", func(t *testing.T) {
		w := newFanoutWorld(t)
		clearFollowers(t, w)
		svc := w.newService(t)
		authorPost(t, svc, "create", fanPostRKey, fanCIDA, "content A")
		accept(t, svc, "create", fanPostURI, fanCIDA)
		require.Empty(t, groupAnnounces(t, w.db), "precondition: no outbound activity row exists")
		require.Equal(t, "announced", announceState(t, w.db, fanPostURI).State)

		page := requireServedObject(t, w, fanPageID)
		assert.Equal(t, "Page", page["type"])
		assert.Equal(t, fanPageID, page["id"])
		assert.Equal(t, "content A", page["name"])
		assert.Contains(t, page["content"], "the body of content A")
		assert.Equal(t, fanAuthorActorID, page["attributedTo"])
		assert.Equal(t, "https://coves.social/ap/actor/did:plc:fanoutgroup0000000000001", page["audience"])
	})
}

// B3: a cached object is served until the edit is announced, then the
// announced edit is served.
func TestHostedObject_CachedObjectFollowsTheAnnouncedEdit(t *testing.T) {
	t.Run("post edit announced on its acceptance", func(t *testing.T) {
		w := newCachedFanoutWorld(t)
		svc := w.newService(t)
		authorPost(t, svc, "create", fanPostRKey, fanCIDA, "content A")
		accept(t, svc, "create", fanPostURI, fanCIDA)
		assert.Contains(t, requireServedObject(t, w, fanPageID)["content"], "the body of content A")

		authorPost(t, svc, "update", fanPostRKey, fanCIDB, "content B")
		assert.Contains(t, requireServedObject(t, w, fanPageID)["content"], "the body of content A",
			"an edit not yet accepted is not served")

		accept(t, svc, "update", fanPostURI, fanCIDB)
		served := requireServedObject(t, w, fanPageID)
		assert.Contains(t, served["content"], "the body of content B", "the announced Update is served")
		assertServedAs(t, served, announcedObject(t, w, "Update", fanPageID))
	})

	t.Run("comment edit announced", func(t *testing.T) {
		w := newCachedFanoutWorld(t)
		svc := w.newService(t, atClock(fanNow))
		announcePost(t, svc, fanPostRKey, fanPostURI)
		comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
			commentRecord(fanPostURI, fanPostURI, "comment content A"))
		assert.Contains(t, requireServedObject(t, w, fanNoteID)["content"], "comment content A")

		comment(t, svc, fanCommenterDID, "update", fanCommentRKey, fanCIDB,
			commentRecord(fanPostURI, fanPostURI, "comment content B"))
		served := requireServedObject(t, w, fanNoteID)
		assert.Contains(t, served["content"], "comment content B", "the announced Update is served")
		assertServedAs(t, served, announcedObject(t, w, "Update", fanNoteID))
	})

	t.Run("post edit owed while frozen, announced on resume", func(t *testing.T) {
		w := newCachedFanoutWorld(t)
		svc := w.newService(t, atClock(fanNow))
		authorPost(t, svc, "create", fanPostRKey, fanCIDA, "content A")
		accept(t, svc, "create", fanPostURI, fanCIDA)
		assert.Contains(t, requireServedObject(t, w, fanPageID)["content"], "the body of content A")

		freezeGroup(t, w)
		authorPost(t, svc, "update", fanPostRKey, fanCIDB, "content B")
		accept(t, svc, "update", fanPostURI, fanCIDB)
		require.Equal(t, store.UnsentUpdateOwed, announceState(t, w.db, fanPostURI).UnsentTransition)
		assert.Contains(t, requireServedObject(t, w, fanPageID)["content"], "the body of content A",
			"an owed edit is not served while the Group is frozen")

		resumeGroupWith(t, w, svc)
		served := requireServedObject(t, w, fanPageID)
		assert.Contains(t, served["content"], "the body of content B", "the replayed Update is served")
		assertServedAs(t, served, announcedObject(t, w, "Update", fanPageID))
	})
}

// B4: a deleted or held subject answers a Tombstone even after a cached 200;
// a subject never announced answers 404.
func TestHostedObject_WithdrawnAndUnannouncedSubjects(t *testing.T) {
	for _, tc := range []struct {
		name     string
		objectID string
		// announce brings the subject to its served state; the object is
		// then fetched once (200) to warm the cache. Nil for a subject that
		// is never served.
		announce func(t *testing.T, w *fanoutWorld, svc *Service)
		mutate   func(t *testing.T, w *fanoutWorld, svc *Service)
		// wantFormerType names the Tombstone's formerType; empty expects 404.
		wantFormerType string
	}{
		{
			name:     "post deleted by its author",
			objectID: fanPageID,
			announce: func(t *testing.T, w *fanoutWorld, svc *Service) {
				announcePost(t, svc, fanPostRKey, fanPostURI)
			},
			mutate: func(t *testing.T, w *fanoutWorld, svc *Service) {
				authorPost(t, svc, "delete", fanPostRKey, "", "")
			},
			wantFormerType: "Page",
		},
		{
			name:     "comment deleted by its author",
			objectID: fanNoteID,
			announce: func(t *testing.T, w *fanoutWorld, svc *Service) {
				announcePost(t, svc, fanPostRKey, fanPostURI)
				comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
					commentRecord(fanPostURI, fanPostURI, "comment content A"))
			},
			mutate: func(t *testing.T, w *fanoutWorld, svc *Service) {
				comment(t, svc, fanCommenterDID, "delete", fanCommentRKey, "", nil)
			},
			wantFormerType: "Note",
		},
		{
			name:     "post held by an acceptance delete",
			objectID: fanPageID,
			announce: func(t *testing.T, w *fanoutWorld, svc *Service) {
				announcePost(t, svc, fanPostRKey, fanPostURI)
			},
			mutate: func(t *testing.T, w *fanoutWorld, svc *Service) {
				accept(t, svc, "delete", fanPostURI, "")
				require.Equal(t, "held", announceState(t, w.db, fanPostURI).State)
			},
			wantFormerType: "Page",
		},
		{
			name:     "post first accepted while the Group is frozen",
			objectID: fanPageID,
			mutate: func(t *testing.T, w *fanoutWorld, svc *Service) {
				freezeGroup(t, w)
				announcePost(t, svc, fanPostRKey, fanPostURI)
				require.Empty(t, announceState(t, w.db, fanPostURI).LastAnnouncedCID)
			},
		},
		{
			name:     "post stored before any acceptance",
			objectID: fanPageID,
			mutate: func(t *testing.T, w *fanoutWorld, svc *Service) {
				authorPost(t, svc, "create", fanPostRKey, fanCIDA, "content A")
				require.Empty(t, announceState(t, w.db, fanPostURI).State)
			},
		},
		{
			name:     "post first accepted while the Group is frozen, then deleted by its author",
			objectID: fanPageID,
			mutate: func(t *testing.T, w *fanoutWorld, svc *Service) {
				freezeGroup(t, w)
				announcePost(t, svc, fanPostRKey, fanPostURI)
				authorPost(t, svc, "delete", fanPostRKey, "", "")
				state := announceState(t, w.db, fanPostURI)
				require.Equal(t, "deleted", state.State)
				require.Empty(t, state.LastAnnouncedCID)
			},
		},
		{
			name:     "post first accepted while the Group is frozen, then held",
			objectID: fanPageID,
			mutate: func(t *testing.T, w *fanoutWorld, svc *Service) {
				freezeGroup(t, w)
				announcePost(t, svc, fanPostRKey, fanPostURI)
				accept(t, svc, "delete", fanPostURI, "")
				state := announceState(t, w.db, fanPostURI)
				require.Equal(t, "held", state.State)
				require.Empty(t, state.LastAnnouncedCID)
			},
		},
		{
			name:     "post first accepted while the Group is frozen, author opted out",
			objectID: fanPageID,
			mutate: func(t *testing.T, w *fanoutWorld, svc *Service) {
				freezeGroup(t, w)
				announcePost(t, svc, fanPostRKey, fanPostURI)
				require.Empty(t, announceState(t, w.db, fanPostURI).LastAnnouncedCID)
				_, err := w.db.ExecContext(context.Background(), `
					INSERT INTO federation_prefs (did, enabled, source) VALUES ($1, false, 'record')
					ON CONFLICT (did) DO UPDATE SET enabled = false`, fanAuthorDID)
				require.NoError(t, err)
			},
		},
		{
			name:     "post stored before any acceptance, then deleted by its author",
			objectID: fanPageID,
			mutate: func(t *testing.T, w *fanoutWorld, svc *Service) {
				authorPost(t, svc, "create", fanPostRKey, fanCIDA, "content A")
				authorPost(t, svc, "delete", fanPostRKey, "", "")
				state := announceState(t, w.db, fanPostURI)
				require.Equal(t, "deleted", state.State)
				require.Empty(t, state.LastAnnouncedCID)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newCachedFanoutWorld(t)
			svc := w.newService(t, atClock(fanNow))
			if tc.announce != nil {
				tc.announce(t, w, svc)
				requireServedObject(t, w, tc.objectID)
			}
			tc.mutate(t, w, svc)

			if tc.wantFormerType != "" {
				assertTombstone(t, w, tc.objectID, tc.wantFormerType)
				return
			}
			code, _, _ := getObject(t, w, tc.objectID)
			assert.Equal(t, http.StatusNotFound, code)
			_, cached := w.groupCache.GetObject(tc.objectID)
			assert.False(t, cached, "nothing is cached for a subject never announced")
		})
	}
}

// I1: a deleted subject keeps no announced object: its Tombstone is all that
// is served, and its content is not retained, as its record is not.
func TestHostedObject_DeletedSubjectKeepsNoAnnouncedObject(t *testing.T) {
	for _, tc := range []struct {
		name       string
		subjectURI string
		// announce announces the subject; remove deletes it.
		announce func(t *testing.T, w *fanoutWorld, svc *Service)
		remove   func(t *testing.T, w *fanoutWorld, svc *Service)
	}{
		{
			name:       "post deleted by its author",
			subjectURI: fanPostURI,
			announce: func(t *testing.T, w *fanoutWorld, svc *Service) {
				announcePost(t, svc, fanPostRKey, fanPostURI)
			},
			remove: func(t *testing.T, w *fanoutWorld, svc *Service) {
				authorPost(t, svc, "delete", fanPostRKey, "", "")
			},
		},
		{
			name:       "comment deleted by its author",
			subjectURI: fanCommentURI,
			announce: func(t *testing.T, w *fanoutWorld, svc *Service) {
				announcePost(t, svc, fanPostRKey, fanPostURI)
				comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
					commentRecord(fanPostURI, fanPostURI, "comment content A"))
			},
			remove: func(t *testing.T, w *fanoutWorld, svc *Service) {
				comment(t, svc, fanCommenterDID, "delete", fanCommentRKey, "", nil)
			},
		},
		{
			name:       "post delete owed while frozen, replayed on resume",
			subjectURI: fanPostURI,
			announce: func(t *testing.T, w *fanoutWorld, svc *Service) {
				announcePost(t, svc, fanPostRKey, fanPostURI)
			},
			remove: func(t *testing.T, w *fanoutWorld, svc *Service) {
				freezeGroup(t, w)
				authorPost(t, svc, "delete", fanPostRKey, "", "")
				require.Equal(t, store.UnsentDeleteOwed, announceState(t, w.db, fanPostURI).UnsentTransition)
				// A row deleted before its object was cleared on delete.
				_, err := w.db.ExecContext(context.Background(),
					`UPDATE group_announce_states SET announced_object = '{"type":"Page"}' WHERE subject_uri = $1`,
					fanPostURI)
				require.NoError(t, err)
				resumeGroupWith(t, w, svc)
				require.Empty(t, announceState(t, w.db, fanPostURI).UnsentTransition, "the owed Delete is replayed")
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newFanoutWorld(t)
			svc := w.newService(t, atClock(fanNow))
			tc.announce(t, w, svc)
			require.NotEmpty(t, announceState(t, w.db, tc.subjectURI).AnnouncedObject, "precondition: announced")

			tc.remove(t, w, svc)

			state := announceState(t, w.db, tc.subjectURI)
			require.Equal(t, "deleted", state.State)
			assert.Empty(t, state.AnnouncedObject, "the deleted subject's content is not kept")
			var stored sql.NullString
			require.NoError(t, w.db.QueryRowContext(context.Background(),
				`SELECT announced_object::text FROM group_announce_states WHERE subject_uri = $1`, tc.subjectURI).
				Scan(&stored))
			assert.False(t, stored.Valid, "announced_object is NULL")
		})
	}
}

// I2: once the hosted Group is deleted, its announced posts and comments
// answer a 410 Tombstone, as the Group actor does, even after a cached 200.
func TestHostedObject_DeletedGroupsSubjectsAreGone(t *testing.T) {
	w := newCachedFanoutWorld(t)
	svc := w.newService(t, atClock(fanNow))
	announcePost(t, svc, fanPostRKey, fanPostURI)
	comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
		commentRecord(fanPostURI, fanPostURI, "comment content A"))
	requireServedObject(t, w, fanPageID)
	requireServedObject(t, w, fanNoteID)

	// The Group delete (hostedcommunities markGroupDeleted) sets deleted_at
	// and invalidates the Group's cache after its commit.
	_, err := w.db.ExecContext(context.Background(),
		`UPDATE hosted_communities SET deleted_at = now() WHERE did = $1`, fanGroupDID)
	require.NoError(t, err)
	w.groupCache.Invalidate(fanGroupDID)

	assertTombstone(t, w, fanPageID, "Page")
	assertTombstone(t, w, fanNoteID, "Note")
}

// S5: an Update cancelled at its claim because the Group froze in between
// was never received by the peers: the version they hold is served until the
// owed Update is replayed on resume.
func TestHostedObject_ClaimCancelledEditIsNotServed(t *testing.T) {
	for _, tc := range []struct {
		name     string
		objectID string
		// announce announces version A and delivers it.
		announce func(t *testing.T, svc *Service)
		// edit enqueues the Update to version B.
		edit func(t *testing.T, svc *Service)
		// content is the served document's versioned text.
		content func(served map[string]any) string
	}{
		{
			name:     "post",
			objectID: fanPageID,
			announce: func(t *testing.T, svc *Service) {
				authorPost(t, svc, "create", fanPostRKey, fanCIDA, "version A")
				accept(t, svc, "create", fanPostURI, fanCIDA)
			},
			edit: func(t *testing.T, svc *Service) {
				authorPost(t, svc, "update", fanPostRKey, fanCIDB, "version B")
				accept(t, svc, "update", fanPostURI, fanCIDB)
			},
			content: func(served map[string]any) string {
				name, _ := served["name"].(string)
				return name
			},
		},
		{
			name:     "comment",
			objectID: fanNoteID,
			announce: func(t *testing.T, svc *Service) {
				announcePost(t, svc, fanPostRKey, fanPostURI)
				comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
					commentRecord(fanPostURI, fanPostURI, "version A"))
			},
			edit: func(t *testing.T, svc *Service) {
				comment(t, svc, fanCommenterDID, "update", fanCommentRKey, fanCIDB,
					commentRecord(fanPostURI, fanPostURI, "version B"))
			},
			content: func(served map[string]any) string {
				content, _ := served["content"].(string)
				return content
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newCachedFanoutWorld(t)
			svc := w.newService(t, atClock(fanNow))
			_, client := w.serveFollowerInbox(t)
			worker := w.worker(t, client)
			tc.announce(t, svc)
			runWorkerUntilIdle(t, worker)
			assert.Contains(t, tc.content(requireServedObject(t, w, tc.objectID)), "version A")
			if tc.objectID == fanPageID {
				require.NotNil(t, outboxObject(t, w, tc.objectID), "setup: the post is in the outbox")
			}

			tc.edit(t, svc)
			assert.Contains(t, tc.content(requireServedObject(t, w, tc.objectID)), "version B",
				"the enqueued Update is served")

			freezeGroup(t, w)
			runWorkerUntilIdle(t, worker)
			subjectURI := fanPostURI
			if tc.objectID == fanNoteID {
				subjectURI = fanCommentURI
			}
			require.Equal(t, store.UnsentUpdateOwed, announceState(t, w.db, subjectURI).UnsentTransition,
				"setup: the Update is cancelled at its claim")
			assert.Contains(t, tc.content(requireServedObject(t, w, tc.objectID)), "version A",
				"the cancelled Update is not served")
			if item := outboxObject(t, w, tc.objectID); item != nil {
				assert.Contains(t, tc.content(item), "version A", "the outbox does not serve the cancelled Update (S24)")
			}

			resumeGroupWith(t, w, svc)
			assert.Contains(t, tc.content(requireServedObject(t, w, tc.objectID)), "version B",
				"the replayed Update is served")
			if item := outboxObject(t, w, tc.objectID); item != nil {
				assert.Contains(t, tc.content(item), "version B", "the outbox serves the replayed Update")
			}
		})
	}
}

// outboxObject is the object of the Group outbox's Announce{Create} whose
// object is objectID, or nil when the outbox holds none.
func outboxObject(t *testing.T, w *fanoutWorld, objectID string) map[string]any {
	t.Helper()
	items, err := store.NewAnnounceStates(w.db).ListOutbox(context.Background(), fanGroupDID, 50)
	require.NoError(t, err)
	for _, raw := range items {
		var item map[string]any
		require.NoError(t, json.Unmarshal(raw, &item))
		if innerObjectID(item) == objectID {
			return objectAt(t, item, "object", "object")
		}
	}
	return nil
}

// B4: a held post answers a Tombstone after a cached 200, and once the
// community accepts it again it is served again.
func TestHostedObject_ReleasedSubjectIsServedAgain(t *testing.T) {
	w := newCachedFanoutWorld(t)
	svc := w.newService(t)
	authorPost(t, svc, "create", fanPostRKey, fanCIDA, "content A")
	accept(t, svc, "create", fanPostURI, fanCIDA)
	requireServedObject(t, w, fanPageID)

	accept(t, svc, "delete", fanPostURI, "")
	assertTombstone(t, w, fanPageID, "Page")

	accept(t, svc, "create", fanPostURI, fanCIDA)
	require.Equal(t, "announced", announceState(t, w.db, fanPostURI).State)
	served := requireServedObject(t, w, fanPageID)
	assert.Equal(t, "Page", served["type"])
	assert.Contains(t, served["content"], "the body of content A")
}

// federationOptOut is the commenter's social.coves.bridge.federation record
// as the firehose delivers it: enabled false, deleteRemote false (the soft,
// non-destructive tier).
func federationOptOut() *consume.JetstreamEvent {
	return federationOptOutOf(fanCommenterDID)
}

// federationOptOutOf is federationOptOut by did.
func federationOptOutOf(did string) *consume.JetstreamEvent {
	return &consume.JetstreamEvent{
		DID:    did,
		Kind:   "commit",
		TimeUS: 7200,
		Commit: &consume.CommitEvent{
			Rev:        "3mfanfedrev01",
			Operation:  "create",
			Collection: consume.CollectionFederation,
			RKey:       "self",
			CID:        fanCIDA,
			Record: map[string]any{
				"$type":        consume.CollectionFederation,
				"enabled":      false,
				"deleteRemote": false,
			},
		},
	}
}

// consumeFederationRecord applies event, a social.coves.bridge.federation
// commit, through the production consumer (the dispatcher's opt-out path).
func (w *fanoutWorld) consumeFederationRecord(t *testing.T, svc *Service, event *consume.JetstreamEvent) {
	t.Helper()
	testutil.TruncateIfExists(t, w.db, "jetstream_record_revs", "jetstream_dead_letters", "repo_state")
	dispatcher, err := consume.NewDispatcher(consume.Options{
		DB:          w.db,
		Actors:      w.personas,
		Enqueuer:    w.enqueuer,
		Resolver:    handleResolver{handles: map[string]string{}},
		UserOrigin:  fanUserOrigin,
		HostedPosts: svc,
		GroupCache:  w.groupCache,
	})
	require.NoError(t, err)
	require.NoError(t, dispatcher.HandleEvent(context.Background(), event))
}

// B5: a native comment's author who withdraws, by a soft federation opt-out
// or by the erasure tombstone, makes the comment answer 410 even after a
// cached 200.
func TestHostedObject_WithdrawnCommentAuthorIsGone(t *testing.T) {
	for _, tc := range []struct {
		name     string
		withdraw func(t *testing.T, w *fanoutWorld, svc *Service)
	}{
		{
			name: "soft federation opt-out",
			withdraw: func(t *testing.T, w *fanoutWorld, svc *Service) {
				w.consumeFederationRecord(t, svc, federationOptOut())
				var enabled, deleteRemote bool
				require.NoError(t, w.db.QueryRowContext(context.Background(),
					`SELECT enabled, delete_remote FROM federation_prefs WHERE did = $1`, fanCommenterDID).
					Scan(&enabled, &deleteRemote), "the opt-out is recorded")
				require.False(t, enabled)
				require.False(t, deleteRemote, "the soft tier")
			},
		},
		{
			name: "erasure tombstone",
			withdraw: func(t *testing.T, w *fanoutWorld, svc *Service) {
				purger := outbound.NewPurger(w.db, fanUserOrigin, w.enqueuer).
					WithNativeCommunityFederation(true).
					WithGroupCache(w.groupCache).
					WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))
				require.NoError(t, purger.DeleteRemoteContent(context.Background(), fanCommenterDID))
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newCachedFanoutWorld(t)
			svc := w.newService(t, atClock(fanNow))
			announcePost(t, svc, fanPostRKey, fanPostURI)
			comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
				commentRecord(fanPostURI, fanPostURI, "comment content A"))
			requireServedObject(t, w, fanNoteID)

			tc.withdraw(t, w, svc)

			code, _, _ := getObject(t, w, fanNoteID)
			assert.Equal(t, http.StatusGone, code, "GET %s", fanNoteID)
		})
	}
}

// B6: with the native community federation switch off, an announced hosted
// post is not served; the same database serves it with the switch on.
func TestHostedObject_SwitchOffWithholdsTheAnnouncedPage(t *testing.T) {
	w := newFanoutWorld(t)
	svc := w.newService(t)
	authorPost(t, svc, "create", fanPostRKey, fanCIDA, "content A")
	accept(t, svc, "create", fanPostURI, fanCIDA)
	require.Equal(t, "announced", announceState(t, w.db, fanPostURI).State)

	serve := func(enabled bool) (int, map[string]any) {
		custodian, err := identity.NewCustodian(fanKEK)
		require.NoError(t, err)
		service, err := personas.New(personas.Options{
			DB:                        w.db,
			Custodian:                 custodian,
			UserOrigin:                fanUserOrigin,
			NativeCommunityFederation: enabled,
		})
		require.NoError(t, err)
		req := httptest.NewRequest(http.MethodGet, fanPageID, nil)
		req.Header.Set("Accept", ap.ContentTypeActivityJSON)
		rec := httptest.NewRecorder()
		service.ServeHTTP(rec, req)
		var body map[string]any
		if json.Unmarshal(rec.Body.Bytes(), &body) != nil {
			body = nil
		}
		return rec.Code, body
	}

	code, _ := serve(false)
	assert.Equal(t, http.StatusNotFound, code, "switch off")
	code, body := serve(true)
	require.Equal(t, http.StatusOK, code, "switch on")
	assert.Equal(t, "Page", body["type"])
	assert.Equal(t, fanPageID, body["id"])
}

// The cached world serves GET /ap/object from the Group's object cache: a
// change to the stored announce state made out of band, with no cache
// invalidation, is not seen until the entry is invalidated. The uncached world
// reads the store on every request and sees it at once.
func TestHostedObject_ServedFromTheObjectCache(t *testing.T) {
	for _, tc := range []struct {
		name     string
		newWorld func(t *testing.T) *fanoutWorld
		// wantCode is the status of the fetch after the out-of-band change.
		wantCode int
	}{
		{name: "cached world serves the cached Page", newWorld: newCachedFanoutWorld, wantCode: http.StatusOK},
		{name: "uncached world sees the store", newWorld: newFanoutWorld, wantCode: http.StatusNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := tc.newWorld(t)
			svc := w.newService(t)
			authorPost(t, svc, "create", fanPostRKey, fanCIDA, "content A")
			accept(t, svc, "create", fanPostURI, fanCIDA)
			assert.Contains(t, requireServedObject(t, w, fanPageID)["content"], "the body of content A")

			result, err := w.db.ExecContext(context.Background(),
				`DELETE FROM group_announce_states WHERE subject_uri = $1`, fanPostURI)
			require.NoError(t, err)
			deleted, err := result.RowsAffected()
			require.NoError(t, err)
			require.Equal(t, int64(1), deleted, "precondition: the announce state row is removed out of band")

			code, _, body := getObject(t, w, fanPageID)
			require.Equal(t, tc.wantCode, code, "GET %s after the out-of-band change", fanPageID)
			if tc.wantCode == http.StatusOK {
				assert.Equal(t, "Page", body["type"])
				assert.Equal(t, fanPageID, body["id"])
				assert.Contains(t, body["content"], "the body of content A", "the first document is still served")
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Chunk 21: a browser opening a hosted object's id lands on its Coves page
// ---------------------------------------------------------------------------

// The nested reply: fanReplierDID replies to fanCommenterDID's comment
// (fanCommentURI) in the thread of fanAuthorDID's post (fanPostURI), so its
// Coves page names the thread root, not the parent comment.
const (
	fanReplierDID     = "did:plc:fanoutreplier00000000001"
	fanReplierHandle  = "replier.coves.social"
	fanReplyRKey      = "3mfanreply0001"
	fanReplyNoteID    = "https://coves.social/ap/object/did:plc:fanoutreplier00000000001/social.coves.community.comment/3mfanreply0001"
	fanBrowserAccept  = "text/html,application/xhtml+xml,*/*;q=0.8"
	fanPostWebPage    = fanUserOrigin + "/c/c-fanouttech.coves.social/post/did:plc:fanoutauthor000000000001/3mfanpost0001"
	fanReplyWebPage   = fanPostWebPage + "/comment/did:plc:fanoutreplier00000000001/3mfanreply0001"
	fanObjectNoAccept = "" // marks a fetch with no Accept header at all
)

// objectFetch is one GET of the subject's object id and what it answers.
type objectFetch struct {
	accept string // fanObjectNoAccept sends no Accept header
	// wantCode is the status; wantLocation, for a redirect, the Location.
	wantCode     int
	wantLocation string
}

// fetchObjectAs GETs objectID with accept and asserts the answer: a redirect
// to wantLocation, a 200 AS2 document of objectID, or a bare status; the
// redirect and the 200 both name Accept in Vary.
func fetchObjectAs(t *testing.T, w *fanoutWorld, objectID string, fetch objectFetch) {
	t.Helper()
	path := strings.TrimPrefix(objectID, fanUserOrigin)
	var code int
	var header http.Header
	var body map[string]any
	if fetch.accept == fanObjectNoAccept {
		code, header, body = w.getUserOriginAccepting(t, path)
	} else {
		code, header, body = w.getUserOriginAccepting(t, path, fetch.accept)
	}
	require.Equal(t, fetch.wantCode, code, "GET %s with Accept %q", objectID, fetch.accept)
	switch fetch.wantCode {
	case http.StatusFound:
		assert.Equal(t, fetch.wantLocation, header.Get("Location"), "the redirect names the Coves web page")
		assert.True(t, varyNamesAccept(header), "the redirect varies on Accept: %v", header.Values("Vary"))
	case http.StatusOK:
		assert.Contains(t, header.Get("Content-Type"), "application/activity+json")
		require.NotNil(t, body, "the object is JSON")
		assert.Equal(t, objectID, body["id"])
		assert.Empty(t, header.Get("Location"))
		assert.True(t, varyNamesAccept(header), "the JSON varies on Accept: %v", header.Values("Vary"))
	}
}

// varyNamesAccept reports whether the response's Vary names Accept.
func varyNamesAccept(header http.Header) bool {
	for _, value := range header.Values("Vary") {
		for _, name := range strings.Split(value, ",") {
			if strings.EqualFold(strings.TrimSpace(name), "Accept") {
				return true
			}
		}
	}
	return false
}

// B5: GET /ap/object of an announced native post or nested comment answers a
// browser with a 302 to the Coves web page and a peer or generic fetcher
// with the JSON, both varying on Accept; a deleted or never-announced
// subject keeps its 410 or 404 whatever the Accept.
func TestHostedObject_BrowserIsRedirectedToTheCovesPage(t *testing.T) {
	type subject struct {
		name          string
		objectID      string
		webPage       string
		announce      func(t *testing.T, w *fanoutWorld, svc *Service)
		remove        func(t *testing.T, w *fanoutWorld, svc *Service)
		neverAnnounce func(t *testing.T, w *fanoutWorld, svc *Service)
	}
	subjects := []subject{
		{
			name:     "native post",
			objectID: fanPageID,
			webPage:  fanPostWebPage,
			announce: func(t *testing.T, w *fanoutWorld, svc *Service) {
				announcePost(t, svc, fanPostRKey, fanPostURI)
			},
			remove: func(t *testing.T, w *fanoutWorld, svc *Service) {
				authorPost(t, svc, "delete", fanPostRKey, "", "")
			},
			neverAnnounce: func(t *testing.T, w *fanoutWorld, svc *Service) {
				authorPost(t, svc, "create", fanPostRKey, fanCIDA, "content A")
				require.Empty(t, announceState(t, w.db, fanPostURI).State)
			},
		},
		{
			name:     "nested native comment",
			objectID: fanReplyNoteID,
			webPage:  fanReplyWebPage,
			announce: func(t *testing.T, w *fanoutWorld, svc *Service) {
				announcePost(t, svc, fanPostRKey, fanPostURI)
				comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
					commentRecord(fanPostURI, fanPostURI, "the parent comment"))
				comment(t, svc, fanReplierDID, "create", fanReplyRKey, fanCIDA,
					commentRecord(fanPostURI, fanCommentURI, "the nested reply"))
			},
			remove: func(t *testing.T, w *fanoutWorld, svc *Service) {
				comment(t, svc, fanReplierDID, "delete", fanReplyRKey, "", nil)
			},
			neverAnnounce: func(t *testing.T, w *fanoutWorld, svc *Service) {
				freezeGroup(t, w)
				announcePost(t, svc, fanPostRKey, fanPostURI)
				comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
					commentRecord(fanPostURI, fanPostURI, "the parent comment"))
				comment(t, svc, fanReplierDID, "create", fanReplyRKey, fanCIDA,
					commentRecord(fanPostURI, fanCommentURI, "the nested reply"))
			},
		},
	}
	const (
		announced      = "announced"
		deleted        = "deleted"
		neverAnnounced = "never announced"
	)
	for _, s := range subjects {
		for _, tc := range []struct {
			name    string
			subject string // announced, deleted or neverAnnounced
			fetches func(s subject) []objectFetch
		}{
			{
				name: "browser Accept is redirected", subject: announced,
				fetches: func(s subject) []objectFetch {
					return []objectFetch{{accept: fanBrowserAccept, wantCode: http.StatusFound, wantLocation: s.webPage}}
				},
			},
			{
				name: "plain text/html is redirected", subject: announced,
				fetches: func(s subject) []objectFetch {
					return []objectFetch{{accept: "text/html", wantCode: http.StatusFound, wantLocation: s.webPage}}
				},
			},
			{
				name: "AP Accept is served the JSON", subject: announced,
				fetches: func(s subject) []objectFetch {
					return []objectFetch{{accept: ap.ContentTypeActivityJSON, wantCode: http.StatusOK}}
				},
			},
			{
				name: "AP Accept that also names text/html is served the JSON", subject: announced,
				fetches: func(s subject) []objectFetch {
					return []objectFetch{{accept: "application/activity+json, text/html", wantCode: http.StatusOK}}
				},
			},
			{
				name: "JSON-LD AS2 Accept that also names text/html is served the JSON", subject: announced,
				fetches: func(s subject) []objectFetch {
					return []objectFetch{{
						accept:   `application/ld+json; profile="https://www.w3.org/ns/activitystreams", text/html`,
						wantCode: http.StatusOK,
					}}
				},
			},
			{
				name: "any-type Accept is served the JSON", subject: announced,
				fetches: func(s subject) []objectFetch {
					return []objectFetch{{accept: "*/*", wantCode: http.StatusOK}}
				},
			},
			{
				name: "absent Accept is served the JSON", subject: announced,
				fetches: func(s subject) []objectFetch {
					return []objectFetch{{accept: fanObjectNoAccept, wantCode: http.StatusOK}}
				},
			},
			{
				name: "browser after a cached JSON GET is still redirected", subject: announced,
				fetches: func(s subject) []objectFetch {
					return []objectFetch{
						{accept: ap.ContentTypeActivityJSON, wantCode: http.StatusOK},
						{accept: fanBrowserAccept, wantCode: http.StatusFound, wantLocation: s.webPage},
						{accept: ap.ContentTypeActivityJSON, wantCode: http.StatusOK},
					}
				},
			},
			{
				name: "deleted subject is gone for both", subject: deleted,
				fetches: func(s subject) []objectFetch {
					return []objectFetch{
						{accept: fanBrowserAccept, wantCode: http.StatusGone},
						{accept: ap.ContentTypeActivityJSON, wantCode: http.StatusGone},
					}
				},
			},
			{
				name: "never-announced subject is not found for both", subject: neverAnnounced,
				fetches: func(s subject) []objectFetch {
					return []objectFetch{
						{accept: fanBrowserAccept, wantCode: http.StatusNotFound},
						{accept: ap.ContentTypeActivityJSON, wantCode: http.StatusNotFound},
					}
				},
			},
		} {
			t.Run(s.name+"/"+tc.name, func(t *testing.T) {
				w := newCachedFanoutWorld(t)
				svc := w.newService(t, atClock(fanNow))
				switch tc.subject {
				case announced:
					s.announce(t, w, svc)
				case deleted:
					s.announce(t, w, svc)
					requireServedObject(t, w, s.objectID)
					s.remove(t, w, svc)
				case neverAnnounced:
					s.neverAnnounce(t, w, svc)
				}
				for _, fetch := range tc.fetches(s) {
					fetchObjectAs(t, w, s.objectID, fetch)
				}
			})
		}
	}
}
