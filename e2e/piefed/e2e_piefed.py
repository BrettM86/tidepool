"""Database setup helpers for the piefed and pylova e2e lanes
(docker-compose.e2e.yml). PyLova, a fork of PieFed, runs this script
unchanged (e2e/pylova/Dockerfile); file:line citations are PieFed's unless
they name pylova.

    python /app/e2e_piefed.py initialized   exit 0 when `flask init-db` has
                                            already run (a Site row exists),
                                            3 when no Site row exists; any
                                            other code is an error (Python
                                            exits 1 on an exception)
    python /app/e2e_piefed.py admin         create the lane's admin unless it
                                            exists
    python /app/e2e_piefed.py site          the site settings the suite needs:
                                            NSFW and downvotes enabled, NSFW
                                            shown to the admin, incoming
                                            activities' JSON logged
    python /app/e2e_piefed.py user NAME PASSWORD
                                            create a verified local user
                                            (the /api/alpha register route is
                                            a stub, piefed
                                            app/api/alpha/utils/user.py:1038)
    python /app/e2e_piefed.py downvote-mode COMMUNITY_ID MODE
                                            set a community's
                                            downvote_accept_mode (not in the
                                            /api/alpha community schema)
    python /app/e2e_piefed.py remote-followers COMMUNITY_ID
                                            print how many accounts of other
                                            instances are members
    python /app/e2e_piefed.py delete-user NAME
                                            delete a local account as its web
                                            route does, federating the Delete
    python /app/e2e_piefed.py purge-post POST_ID
                                            purge a post as the web purge does
    python /app/e2e_piefed.py unban-community COMMUNITY_ID USER_ID MOD_NAME
                                            lift a community ban as the web
                                            unban does, federating the Undo
                                            Block
    python /app/e2e_piefed.py activity-log ACTIVITY_ID
                                            print, one JSON object a line, the
                                            ActivityPubLog rows of an incoming
                                            activity: type, result, message
    python /app/e2e_piefed.py remote-user PROFILE_ID
                                            print as JSON a remote account's
                                            post_count and
                                            created_very_recently()
    python /app/e2e_piefed.py follow-state USER_NAME COMMUNITY_ID
                                            print as JSON the id of the local
                                            user's Follow of a remote
                                            community and whether PieFed
                                            processed an Accept of it
    python /app/e2e_piefed.py remote-identity PROFILE_ID
                                            print as JSON a remote account's
                                            user_name and ap_id
    python /app/e2e_piefed.py post-vote POST_ID PROFILE_ID
                                            print as JSON whether the remote
                                            account PROFILE_ID has a PostVote
                                            on POST_ID, and its effect
    python /app/e2e_piefed.py post-score POST_ID
                                            print a post's ranking score
                                            (post.score)
    python /app/e2e_piefed.py mod-remove-post POST_ID MOD_NAME
    python /app/e2e_piefed.py mod-restore-post POST_ID MOD_NAME
                                            remove or restore a post as the
                                            moderator MOD_NAME the way the web
                                            form does, with no reason

`flask init-db` drops every table before it creates them (piefed
app/cli.py:134), so the compose command runs it only when `initialized` exits
NOT_INITIALIZED (no Site row): a restarted piefed container keeps its data, and
an error reading the database stops the container instead. init-db can return
early without creating anything (piefed app/cli.py:111-128), so the compose
command runs `initialized` again afterwards and stops unless it exits 0.

`flask init-db --interactive no` creates no admin user (piefed
app/cli.py:238-263 asks for one only interactively), so `admin` creates it the
way that code does, with fixed credentials the e2e harness logs in with over
POST /api/alpha/user/login:

    username  e2eadmin
    password  piefed-e2e-admin-pass

User id 1 is the first user, which PieFed treats as the instance owner in a
few places (piefed app/shared/auth.py: user.id != 1 skips the ban checks).
"""

import json
import sys
from random import randint

from pyfedi import app

from app import db
from app.activitypub.signature import RsaKeys
from app.auth.util import random_token
from app.constants import ROLE_ADMIN
from app.models import ActivityPubLog, CommunityMember, Post, Role, Site, User, utcnow
from app.utils import gibberish

ADMIN_USER_NAME = "e2eadmin"
ADMIN_PASSWORD = "piefed-e2e-admin-pass"
ADMIN_EMAIL = "e2eadmin@piefed.test"


# NOT_INITIALIZED is initialized's exit code for a database with no Site row:
# the one case in which the compose command runs `flask init-db`, which drops
# every table. An exception exits 1, so a transient database error never
# looks like an empty database.
NOT_INITIALIZED = 3


def initialized() -> int:
    with app.app_context():
        return 0 if db.session.query(Site.id).first() is not None else NOT_INITIALIZED


def create_admin() -> int:
    with app.app_context():
        if User.query.filter_by(user_name=ADMIN_USER_NAME, instance_id=1).first() is not None:
            print(f"e2e admin {ADMIN_USER_NAME} already exists")
            return 0
        admin_role = db.session.get(Role, ROLE_ADMIN)
        if admin_role is None:
            print(f"no admin role {ROLE_ADMIN}: flask init-db has not created the roles", file=sys.stderr)
            return 1
        server_url = app.config["SERVER_URL"]
        private_key, public_key = RsaKeys.generate_keypair()
        admin_user = User(user_name=ADMIN_USER_NAME, title=ADMIN_USER_NAME,
                          email=ADMIN_EMAIL, verification_token=random_token(16),
                          instance_id=1, email_unread_sent=False,
                          private_key=private_key, public_key=public_key,
                          alt_user_name=gibberish(randint(8, 20)))
        admin_user.set_password(ADMIN_PASSWORD)
        admin_user.roles.append(admin_role)
        admin_user.verified = True
        admin_user.last_seen = utcnow()
        admin_user.ap_profile_id = f"{server_url}/u/{ADMIN_USER_NAME.lower()}"
        admin_user.ap_public_url = f"{server_url}/u/{ADMIN_USER_NAME}"
        admin_user.ap_inbox_url = f"{server_url}/u/{ADMIN_USER_NAME.lower()}/inbox"
        db.session.add(admin_user)
        db.session.commit()
        print(f"e2e admin {ADMIN_USER_NAME} created (user id {admin_user.id})")
        return 0


def setup_site() -> int:
    """NSFW on (Site.enable_nsfw defaults off, piefed app/models.py:3886) and
    downvotes on (piefed app/models.py:3880, checked by can_downvote,
    app/utils.py:2034): PUT /api/alpha/site is a stub (piefed
    app/api/alpha/routes.py:1721). The admin sees NSFW posts (hide_nsfw 0),
    as the Lemmy lanes register users with show_nsfw. Incoming activities'
    JSON is logged (Site.log_activitypub_json, piefed app/models.py:3900,
    read per inbox request at app/activitypub/routes.py:616-617), so
    follow-state can tie an Accept to the Follow it embeds."""
    with app.app_context():
        site = db.session.get(Site, 1)
        site.enable_nsfw = True
        site.enable_downvotes = True
        site.log_activitypub_json = True
        admin = User.query.filter_by(user_name=ADMIN_USER_NAME, instance_id=1).one()
        admin.hide_nsfw = 0
        db.session.commit()
        print("e2e site settings applied")
        return 0


def create_user(user_name: str, password: str) -> int:
    """A verified local user, built as piefed app/cli.py:251-263 builds the
    first admin, without the admin role. It sees NSFW posts (hide_nsfw 0)."""
    with app.app_context():
        if User.query.filter_by(user_name=user_name, instance_id=1).first() is not None:
            print(f"user {user_name} already exists", file=sys.stderr)
            return 1
        server_url = app.config["SERVER_URL"]
        private_key, public_key = RsaKeys.generate_keypair()
        user = User(user_name=user_name, title=user_name,
                    email=f"{user_name}@piefed.test", verification_token=random_token(16),
                    instance_id=1, email_unread_sent=False,
                    private_key=private_key, public_key=public_key,
                    alt_user_name=gibberish(randint(8, 20)))
        user.set_password(password)
        user.verified = True
        user.hide_nsfw = 0
        user.last_seen = utcnow()
        user.ap_profile_id = f"{server_url}/u/{user_name.lower()}"
        user.ap_public_url = f"{server_url}/u/{user_name}"
        user.ap_inbox_url = f"{server_url}/u/{user_name.lower()}/inbox"
        db.session.add(user)
        db.session.commit()
        print(user.id)
        return 0


def set_downvote_mode(community_id: str, mode: str) -> int:
    """Community.downvote_accept_mode (piefed app/models.py:616,
    app/constants.py:86-90)."""
    from app.models import Community
    with app.app_context():
        community = db.session.get(Community, int(community_id))
        if community is None:
            print(f"no community {community_id}", file=sys.stderr)
            return 1
        community.downvote_accept_mode = int(mode)
        db.session.commit()
        print(community.downvote_accept_mode)
        return 0


def remote_followers(community_id: str) -> int:
    """Members whose account lives on another instance. The API's counts do
    not serve: an Undo Follow from a remote account does not decrement
    subscriptions_count (piefed app/activitypub/routes.py:1664-1667)."""
    with app.app_context():
        count = (db.session.query(CommunityMember)
                 .join(User, User.id == CommunityMember.user_id)
                 .filter(CommunityMember.community_id == int(community_id),
                         CommunityMember.is_banned == False,  # noqa: E712
                         User.instance_id != 1)
                 .count())
        print(count)
        return 0


def delete_user(user_name: str) -> int:
    """What the account's own POST /user/delete_account does (piefed
    app/user/routes.py:1183-1200), without the web form: delete the
    account's dependencies, mark it banned, then send_deletion_requests,
    which federates the Delete of the actor to every known instance."""
    from app.user.routes import send_deletion_requests
    with app.app_context():
        user = User.query.filter_by(user_name=user_name, instance_id=1).first()
        if user is None or user.id == 1:
            print(f"no deletable local user {user_name}", file=sys.stderr)
            return 1
        user.delete_dependencies()
        user.banned = True
        user.email = f"deleted_{user.id}@deleted.com"
        user.deleted_by = user.id
        db.session.commit()
        send_deletion_requests(user.id)
        print(f"deleted user {user_name}")
        return 0


def purge_post(post_id: str) -> int:
    """The web purge (piefed app/post/routes.py:1226-1240): it purges only a
    deleted post, so the post is marked deleted first, locally, as the
    admin; neither step federates anything."""
    with app.app_context():
        post = db.session.get(Post, int(post_id))
        if post is None:
            print(f"no post {post_id}", file=sys.stderr)
            return 1
        admin = User.query.filter_by(user_name=ADMIN_USER_NAME, instance_id=1).one()
        if not post.deleted:
            post.deleted = True
            post.deleted_by = admin.id
            db.session.commit()
        post.delete_dependencies()
        db.session.delete(post)
        db.session.commit()
        print(f"purged post {post_id}")
        return 0


def unban_community(community_id: str, user_id: str, mod_name: str) -> int:
    """What the web unban (piefed app/community/routes.py:1715-1736) does,
    as MOD_NAME: PUT /api/alpha/community/moderate/unban deletes the ban and
    then fails before it federates anything, because it hands the Undo Block
    a string expiry that ban_person formats as a datetime (piefed
    app/api/alpha/utils/community.py:367, :382-383,
    app/shared/tasks/blocks.py:125)."""
    from app.models import Community, CommunityBan
    from app.shared.tasks import task_selector
    with app.app_context():
        community = db.session.get(Community, int(community_id))
        mod = User.query.filter_by(user_name=mod_name, instance_id=1).first()
        if community is None or mod is None:
            print(f"no community {community_id} or local moderator {mod_name}", file=sys.stderr)
            return 1
        ban = CommunityBan.query.filter_by(community_id=community.id, user_id=int(user_id)).first()
        if ban is None:
            print(f"user {user_id} is not banned from community {community_id}", file=sys.stderr)
            return 1
        db.session.delete(ban)
        membership = CommunityMember.query.filter_by(community_id=community.id, user_id=int(user_id)).first()
        if membership:
            membership.is_banned = False
        db.session.commit()
        task_selector('unban_from_community', user_id=int(user_id), mod_id=mod.id, community_id=community.id,
                      expiry=utcnow(), reason='Un-banned')
        print(f"unbanned user {user_id} from community {community_id}")
        return 0


def activity_log(activity_id: str) -> int:
    """The incoming ActivityPubLog rows of activity_id, oldest first. PieFed
    writes them only when LOG_ACTIVITYPUB_TO_DB is set (piefed
    app/activitypub/util.py:4012-4026, config.py:84), which the compose
    service sets. The row's activity_id is the id of the activity Tidepool
    sent (piefed app/activitypub/routes.py:624, :2248, :2388)."""
    with app.app_context():
        rows = (ActivityPubLog.query
                .filter_by(direction="in", activity_id=activity_id)
                .order_by(ActivityPubLog.id)
                .all())
        for row in rows:
            print(json.dumps({"type": row.activity_type, "result": row.result,
                              "message": row.exception_message}))
        return 0


def remote_user(profile_id: str) -> int:
    """A remote account's post_count and created_very_recently() (piefed
    app/models.py:1465-1466), the two inputs of the new-account post cap
    (piefed app/utils.py:2105). PieFed stores ap_profile_id lowercased
    (piefed app/activitypub/util.py:1106)."""
    with app.app_context():
        user = User.query.filter_by(ap_profile_id=profile_id.lower()).first()
        if user is None:
            print(f"no account {profile_id}", file=sys.stderr)
            return 1
        print(json.dumps({"post_count": user.post_count,
                          "created_very_recently": bool(user.created_very_recently())}))
        return 0


def follow_state(user_name: str, community_id: str) -> int:
    """Whether the remote community accepted USER_NAME's Follow. PieFed
    records no pending state a client can read: POST /api/alpha/community/follow
    adds the CommunityMember row as it sends the Follow (piefed
    app/shared/community.py:32-48), so the API's subscribed is "Subscribed"
    either way. What does change is the inbox log: an Accept whose embedded
    Follow matches the user's CommunityJoinRequest is logged as an incoming
    Accept with result success (piefed app/activitypub/routes.py:1052-1094).
    The Follow's id is SERVER_URL/activities/follow/<join request uuid>
    (piefed app/shared/tasks/follows.py:74-89), and the Accept's logged JSON
    carries it (Site.log_activitypub_json, set by `site`). state is
    "accepted" when such a row exists, "pending" when only the join request
    does, "not-followed" when the user sent no Follow."""
    from app.models import CommunityJoinRequest
    with app.app_context():
        user = User.query.filter_by(user_name=user_name, instance_id=1).first()
        if user is None:
            print(f"no local user {user_name}", file=sys.stderr)
            return 1
        join_request = (CommunityJoinRequest.query
                        .filter_by(user_id=user.id, community_id=int(community_id))
                        .first())
        if join_request is None:
            print(json.dumps({"follow_id": "", "state": "not-followed"}))
            return 0
        follow_id = f"{app.config['SERVER_URL']}/activities/follow/{join_request.uuid}"
        accepted = (ActivityPubLog.query
                    .filter(ActivityPubLog.direction == "in",
                            ActivityPubLog.activity_type == "Accept",
                            ActivityPubLog.result == "success",
                            ActivityPubLog.activity_json.contains(json.dumps(follow_id), autoescape=True))
                    .first())
        print(json.dumps({"follow_id": follow_id, "state": "accepted" if accepted else "pending"}))
        return 0


def remote_identity(profile_id: str) -> int:
    """A remote account's user_name (its preferredUsername) and ap_id, which
    the peer builds from the actor id's last path segment and host (pylova
    app/activitypub/util.py:1063-1072, :560-572); ap_id is not in /api/alpha
    (pylova app/api/alpha/views.py:323-329)."""
    with app.app_context():
        user = User.query.filter_by(ap_profile_id=profile_id.lower()).first()
        if user is None:
            print(f"no account {profile_id}", file=sys.stderr)
            return 1
        print(json.dumps({"user_name": user.user_name, "ap_id": user.ap_id}))
        return 0


def post_vote(post_id: str, profile_id: str) -> int:
    """The PostVote row of the remote account profile_id on post_id (pylova
    app/models.py:3393-3398): {"found": true, "effect": ...}, or
    {"found": false} while the account or its vote is not stored yet, so a
    missing row never reads as effect 0."""
    from app.models import PostVote
    with app.app_context():
        user = User.query.filter_by(ap_profile_id=profile_id.lower()).first()
        vote = None
        if user is not None:
            vote = PostVote.query.filter_by(user_id=user.id, post_id=int(post_id)).first()
        if vote is None:
            print(json.dumps({"found": False}))
        else:
            print(json.dumps({"found": True, "effect": vote.effect}))
        return 0


def post_score(post_id: str) -> int:
    """post.score, the ranking score a vote's effect moves (pylova
    app/models.py:1628, :2604-2621); the API's counts.score is up_votes -
    down_votes instead (pylova app/api/alpha/views.py:107)."""
    with app.app_context():
        post = db.session.get(Post, int(post_id))
        if post is None:
            print(f"no post {post_id}", file=sys.stderr)
            return 1
        print(post.score)
        return 0


def moderate_post_web_form(post_id: str, mod_name: str, restore: bool) -> int:
    """What the web form routes call as the logged-in moderator MOD_NAME:
    post_delete calls mod_remove_post(post.id, form.reason.data, SRC_WEB,
    None) and post_restore calls mod_restore_post(post.id, '', SRC_WEB, None)
    (pylova app/post/routes.py:1160-1186, :1192-1203; piefed
    app/shared/post.py:1235, :1279 have the same signatures). The reason is
    empty, as from a form left blank, so the federated Delete carries no
    summary (pylova app/shared/tasks/deletes.py:157-158). SRC_WEB reads the
    moderator from flask_login's current_user, so the call runs in a request
    context with MOD_NAME logged in."""
    from flask_login import login_user
    from app.constants import SRC_WEB
    from app.shared.post import mod_remove_post, mod_restore_post
    with app.test_request_context(base_url=app.config["SERVER_URL"]):
        mod = User.query.filter_by(user_name=mod_name, instance_id=1).first()
        post = db.session.get(Post, int(post_id))
        if mod is None or post is None:
            print(f"no post {post_id} or local moderator {mod_name}", file=sys.stderr)
            return 1
        login_user(mod)
        if restore:
            mod_restore_post(post.id, '', SRC_WEB, None)
        else:
            mod_remove_post(post.id, '', SRC_WEB, None)
        print(f"{'restored' if restore else 'removed'} post {post_id} as {mod_name}")
        return 0


def mod_remove_post_web_form(post_id: str, mod_name: str) -> int:
    return moderate_post_web_form(post_id, mod_name, restore=False)


def mod_restore_post_web_form(post_id: str, mod_name: str) -> int:
    return moderate_post_web_form(post_id, mod_name, restore=True)


if __name__ == "__main__":
    commands = {
        "initialized": (initialized, 0),
        "admin": (create_admin, 0),
        "site": (setup_site, 0),
        "user": (create_user, 2),
        "downvote-mode": (set_downvote_mode, 2),
        "remote-followers": (remote_followers, 1),
        "delete-user": (delete_user, 1),
        "purge-post": (purge_post, 1),
        "unban-community": (unban_community, 3),
        "activity-log": (activity_log, 1),
        "remote-user": (remote_user, 1),
        "remote-identity": (remote_identity, 1),
        "follow-state": (follow_state, 2),
        "post-vote": (post_vote, 2),
        "post-score": (post_score, 1),
        "mod-remove-post": (mod_remove_post_web_form, 2),
        "mod-restore-post": (mod_restore_post_web_form, 2),
    }
    if len(sys.argv) < 2 or sys.argv[1] not in commands or len(sys.argv) - 2 != commands[sys.argv[1]][1]:
        print(f"usage: python {sys.argv[0]} {{{'|'.join(commands)}}} [arguments]", file=sys.stderr)
        sys.exit(2)
    sys.exit(commands[sys.argv[1]][0](*sys.argv[2:]))
