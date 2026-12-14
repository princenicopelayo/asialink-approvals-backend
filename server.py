"""
Asialink Approvals - real backend.

This is the piece that was missing before: it actually talks to Meta's
Messenger Send API, and it is the single shared source of truth (a local
SQLite database) that both an automation (n8n or anything else that posts
to /webhook) and the approval app can read/write.

It runs safely with ZERO Meta credentials configured: every send attempt
is simply recorded as "demo" (nothing goes out) until PAGE_ACCESS_TOKEN
is set. This means you can deploy/run this right now without risk, and
flip it to "real" the moment you plug in real Meta credentials.

Required environment variables for REAL sending (see .env.example):
  PAGE_ACCESS_TOKEN  - long-lived Page Access Token from Meta for Developers
  APP_SECRET         - your Meta App's secret, used to verify webhook signatures
  VERIFY_TOKEN       - a string YOU invent, used during webhook setup on Meta's side
  PORT               - defaults to 8091
"""
import hashlib
import hmac
import json
import os
import sqlite3
import time
import uuid
from pathlib import Path

from flask import Flask, g, jsonify, request
from flask_cors import CORS

try:
    import urllib.request
    import urllib.error
    import urllib.parse
except ImportError:
    urllib = None

BASE_DIR = Path(__file__).resolve().parent
DB_PATH = BASE_DIR / "queue.db"


def load_dotenv(path):
    """Tiny .env loader (no extra dependency). Does not override vars
    that are already set in the real process environment."""
    if not path.exists():
        return
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip()
        value = value.strip()
        if key and key not in os.environ:
            os.environ[key] = value


load_dotenv(BASE_DIR / ".env")

PAGE_ACCESS_TOKEN = os.environ.get("PAGE_ACCESS_TOKEN", "").strip()
APP_SECRET = os.environ.get("APP_SECRET", "").strip()
VERIFY_TOKEN = os.environ.get("VERIFY_TOKEN", "asialink-demo-verify").strip()
PORT = int(os.environ.get("PORT", "8091"))

DEMO_MODE = not bool(PAGE_ACCESS_TOKEN)

app = Flask(__name__)
CORS(app)


def get_db():
    if "db" not in g:
        g.db = sqlite3.connect(DB_PATH)
        g.db.row_factory = sqlite3.Row
    return g.db


@app.teardown_appcontext
def close_db(exception=None):
    db = g.pop("db", None)
    if db is not None:
        db.close()


SLA_MINUTES = int(os.environ.get("SLA_MINUTES", "20"))


def init_db():
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS queue (
            id TEXT PRIMARY KEY,
            lead_name TEXT,
            lead_psid TEXT,
            platform TEXT DEFAULT 'Messenger',
            incoming_text TEXT,
            draft_reply TEXT,
            status TEXT DEFAULT 'pending',
            sent_text TEXT,
            created_at INTEGER,
            updated_at INTEGER,
            demo INTEGER DEFAULT 0,
            error TEXT,
            duplicate_count INTEGER DEFAULT 0,
            first_seen_at INTEGER
        )
        """
    )
    # Lightweight migration for columns added after initial release.
    existing_cols = {row[1] for row in conn.execute("PRAGMA table_info(queue)")}
    for col, decl in [
        ("duplicate_count", "INTEGER DEFAULT 0"),
        ("first_seen_at", "INTEGER"),
        ("incoming_mid", "TEXT"),
        ("source", "TEXT DEFAULT 'messenger_dm'"),
        ("comment_id", "TEXT"),
        ("post_id", "TEXT"),
        ("pre_qualified_type", "TEXT"),
    ]:
        if col not in existing_cols:
            conn.execute(f"ALTER TABLE queue ADD COLUMN {col} {decl}")

    # Separate small table tracking an in-progress rule-based auto-qualify
    # conversation per lead (PSID), before a human-reviewed card ever
    # gets created. This is intentionally NOT in the queue table so these
    # in-progress exchanges never show up in the consultant's queue.
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS ai_state (
            psid TEXT PRIMARY KEY,
            stage INTEGER DEFAULT 0,
            loan_type TEXT,
            updated_at INTEGER
        )
        """
    )
    conn.commit()
    conn.close()


def now_ms():
    return int(time.time() * 1000)


def row_to_dict(row):
    waiting_ms = now_ms() - (row["first_seen_at"] or row["created_at"] or now_ms())
    waiting_minutes = max(0, waiting_ms // 60000)
    return {
        "id": row["id"],
        "leadName": row["lead_name"],
        "leadPsid": row["lead_psid"],
        "platform": row["platform"],
        "incomingText": row["incoming_text"],
        "draftReply": row["draft_reply"],
        "status": row["status"],
        "sentText": row["sent_text"],
        "createdAt": row["created_at"],
        "updatedAt": row["updated_at"],
        "demo": bool(row["demo"]),
        "error": row["error"],
        "duplicateCount": row["duplicate_count"] or 0,
        "waitingMinutes": waiting_minutes,
        "slaBreached": waiting_minutes >= SLA_MINUTES and row["status"] == "pending",
        "incomingMid": row["incoming_mid"],
        "source": row["source"] or "messenger_dm",
        "commentId": row["comment_id"],
        "postId": row["post_id"],
        "preQualifiedType": row["pre_qualified_type"],
    }


def find_existing_pending(db, lead_psid):
    if not lead_psid:
        return None
    return db.execute(
        "SELECT * FROM queue WHERE lead_psid=? AND status='pending' ORDER BY created_at DESC LIMIT 1",
        (lead_psid,),
    ).fetchone()


def find_existing_pending_by_comment(db, comment_id):
    if not comment_id:
        return None
    return db.execute(
        "SELECT * FROM queue WHERE comment_id=? LIMIT 1",
        (comment_id,),
    ).fetchone()


# ---------- Meta Messenger Send API ----------
def send_to_messenger(text, psid=None, comment_id=None, post_id=None):
    """
    Calls the real Meta Graph API Send endpoint. Returns (ok, info_or_dict).
    On success, info_or_dict is the parsed JSON response (includes
    recipient_id and message_id) so callers can learn a lead's real PSID
    the first time we reply to a comment, before they've ever DM'd us.

    In DEMO_MODE (no PAGE_ACCESS_TOKEN configured) this never actually
    calls Meta - it's a safe no-op so the rest of the system can be
    built and tested before real credentials exist.

    Normal DM reply: pass psid (standard 24-hour messaging window).
    First reply to someone who only commented/posted, not messaged yet:
    pass comment_id or post_id instead (a "private reply", valid within
    7 days of the comment/post, uses the same Send API endpoint).
    """
    if DEMO_MODE:
        return True, {"demo": True, "note": "DEMO_MODE: no PAGE_ACCESS_TOKEN configured, nothing was actually sent to Meta."}

    if psid:
        recipient = {"id": psid}
    elif comment_id:
        recipient = {"comment_id": comment_id}
    elif post_id:
        recipient = {"post_id": post_id}
    else:
        return False, {"error": "no recipient (psid/comment_id/post_id) provided"}

    url = "https://graph.facebook.com/v19.0/me/messages?access_token=" + PAGE_ACCESS_TOKEN
    payload = {
        "recipient": recipient,
        "message": {"text": text},
        "messaging_type": "RESPONSE",
    }
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url, data=data, headers={"Content-Type": "application/json"}, method="POST"
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            body = json.loads(resp.read().decode("utf-8"))
            return True, body
    except urllib.error.HTTPError as e:
        err_body = e.read().decode("utf-8", errors="replace")
        return False, {"error": "Meta API error " + str(e.code) + ": " + err_body}
    except Exception as e:
        return False, {"error": "Request failed: " + str(e)}


def post_public_comment_reply(comment_id, text):
    """Posts a reply visible to everyone under the original comment, the
    way any Page admin can from the Facebook app itself. Used only for
    short, generic acknowledgments that reveal no personal or financial
    info, so a busy comment thread never looks ignored while the real,
    detailed answer is still waiting for the consultant's approval
    privately. Best effort: failures here never block the private reply
    from being queued.
    """
    if DEMO_MODE:
        return True, {"demo": True}
    url = "https://graph.facebook.com/v19.0/" + comment_id + "/comments"
    data = urllib.parse.urlencode({"message": text, "access_token": PAGE_ACCESS_TOKEN}).encode("utf-8")
    req = urllib.request.Request(url, data=data, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return True, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        return False, {"error": "Meta API error " + str(e.code) + ": " + e.read().decode("utf-8", errors="replace")}
    except Exception as e:
        return False, {"error": "Request failed: " + str(e)}


AUTO_PUBLIC_ACK = os.environ.get("AUTO_PUBLIC_ACK", "true").strip().lower() != "false"

PUBLIC_ACK_MESSAGES = [
    "Hi po! Nakita na po namin ang comment niyo, sinagot na po namin kayo sa Messenger.",
    "Salamat po sa comment! Pakicheck po ang inbox niyo, sinagutan na po namin kayo.",
    "Hi po! Pakitingnan po ang Messenger niyo, meron po kayong bagong message mula sa amin.",
]


def pick_public_ack_message(seed):
    idx = abs(hash(seed)) % len(PUBLIC_ACK_MESSAGES)
    return PUBLIC_ACK_MESSAGES[idx]


# ---------- Rule based auto qualify (no connected AI model; simple
# keyword matching and a short fixed question sequence, same template
# style as every other canned reply in this app) ----------
AI_AUTO_QUALIFY = os.environ.get("AI_AUTO_QUALIFY", "true").strip().lower() != "false"
AI_QUALIFY_MAX_STAGE = 2

ESCALATE_KEYWORDS = [
    "kausap", "ahente", "totoong tao", "customer service", "reklamo",
    "agent", "human", "representative", "tawag", "call",
]

LOAN_TYPE_KEYWORDS = {
    "titulo ng lupa": ["titulo", "lupa", "land title", "lot", "bakuran"],
    "OR/CR ng sasakyan": ["or/cr", "or cr", "sasakyan", "kotse", "motor", "vehicle", "orcr"],
    "personal loan": ["personal loan", "walang collateral", "payslip", "salary"],
}


def detect_loan_type(text):
    lowered = (text or "").lower()
    for loan_type, keywords in LOAN_TYPE_KEYWORDS.items():
        for kw in keywords:
            if kw in lowered:
                return loan_type
    return None


def has_escalate_keyword(text):
    lowered = (text or "").lower()
    return any(kw in lowered for kw in ESCALATE_KEYWORDS)


def get_ai_state(db, psid):
    return db.execute("SELECT * FROM ai_state WHERE psid=?", (psid,)).fetchone()


def set_ai_state(db, psid, stage, loan_type):
    ts = now_ms()
    db.execute(
        """INSERT INTO ai_state (psid, stage, loan_type, updated_at) VALUES (?, ?, ?, ?)
           ON CONFLICT(psid) DO UPDATE SET stage=excluded.stage, loan_type=excluded.loan_type,
           updated_at=excluded.updated_at""",
        (psid, stage, loan_type, ts),
    )


def clear_ai_state(db, psid):
    db.execute("DELETE FROM ai_state WHERE psid=?", (psid,))


REACTION_EMOJI = {
    "love": "\u2764\ufe0f",
    "like": "\U0001F44D",
    "haha": "\U0001F602",
    "wow": "\U0001F62E",
    "sad": "\U0001F622",
    "angry": "\U0001F620",
}


def send_sender_action(psid, action, payload=None):
    """mark_seen / typing_on / typing_off / react / unreact.
    Best-effort: failures here should never block the real reply from
    being sendable, so callers should not treat this as fatal."""
    if DEMO_MODE:
        return True, "DEMO_MODE: sender action not actually sent."
    body = {"recipient": {"id": psid}, "sender_action": action}
    if payload:
        body["payload"] = payload
    url = "https://graph.facebook.com/v19.0/me/messages?access_token=" + PAGE_ACCESS_TOKEN
    data = json.dumps(body).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return True, resp.read().decode("utf-8")
    except urllib.error.HTTPError as e:
        return False, e.read().decode("utf-8", errors="replace")
    except Exception as e:
        return False, str(e)


def verify_meta_signature(raw_body, signature_header):
    """Verify X-Hub-Signature-256 from Meta using APP_SECRET. If APP_SECRET
    isn't configured yet, verification is skipped (demo/dev convenience)."""
    if not APP_SECRET:
        return True
    if not signature_header or not signature_header.startswith("sha256="):
        return False
    expected = hmac.new(APP_SECRET.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
    provided = signature_header.split("sha256=", 1)[1]
    return hmac.compare_digest(expected, provided)


# ---------- Routes ----------
@app.route("/health", methods=["GET"])
def health():
    return jsonify({
        "ok": True,
        "demo_mode": DEMO_MODE,
        "time": now_ms(),
        "note": "demo_mode=true means SEND will not actually reach Meta until PAGE_ACCESS_TOKEN is set.",
    })


@app.route("/webhook", methods=["GET"])
def webhook_verify():
    mode = request.args.get("hub.mode")
    token = request.args.get("hub.verify_token")
    challenge = request.args.get("hub.challenge")
    if mode == "subscribe" and token == VERIFY_TOKEN:
        return challenge, 200
    return "Verification failed", 403


@app.route("/webhook", methods=["POST"])
def webhook_receive():
    raw_body = request.get_data()
    signature = request.headers.get("X-Hub-Signature-256", "")
    if not verify_meta_signature(raw_body, signature):
        return jsonify({"error": "invalid signature"}), 403

    payload = request.get_json(silent=True) or {}
    db = get_db()
    created = 0
    for entry in payload.get("entry", []):
        for messaging_event in entry.get("messaging", []):
            sender_psid = messaging_event.get("sender", {}).get("id")
            message = messaging_event.get("message", {})
            text = message.get("text")
            mid = message.get("mid")
            if not sender_psid or not text:
                continue
            ts = now_ms()

            # Act like a real person noticing the message right away:
            # seen receipt + typing indicator. Best-effort, never blocks.
            send_sender_action(sender_psid, "mark_seen")
            send_sender_action(sender_psid, "typing_on")

            existing = find_existing_pending(db, sender_psid)
            if existing:
                # Same lead already has a pending card: merge instead of
                # spawning a duplicate card the consultant would see twice.
                merged_text = (existing["incoming_text"] or "") + "\n" + text
                db.execute(
                    """UPDATE queue SET incoming_text=?, updated_at=?,
                       duplicate_count=duplicate_count+1, incoming_mid=? WHERE id=?""",
                    (merged_text, ts, mid, existing["id"]),
                )
                continue

            # Rule based auto qualify: before handing a brand new lead
            # straight to the consultant, ask one or two quick fixed
            # questions to figure out what kind of loan they need. This is
            # keyword matching, not a connected AI model, kept in a
            # separate table so it never creates a visible card until the
            # consultant is actually needed.
            ai_state = get_ai_state(db, sender_psid) if AI_AUTO_QUALIFY else None
            if AI_AUTO_QUALIFY and not ai_state and not has_escalate_keyword(text):
                detected = detect_loan_type(text)
                send_sender_action(sender_psid, "typing_on")
                if detected:
                    # They already told us the loan type in their first
                    # message, skip straight to asking the amount.
                    set_ai_state(db, sender_psid, 2, detected)
                    send_to_messenger(
                        "Salamat po! Para sa " + detected + ", magkano po ang kailangan niyong halaga, "
                        "o ano po ang value ng property o sasakyan?",
                        psid=sender_psid,
                    )
                else:
                    set_ai_state(db, sender_psid, 1, None)
                    send_to_messenger(
                        "Hi po! Para matulungan po namin kayo agad, anong klase po ng loan ang "
                        "kailangan niyo: sangla ng titulo ng lupa, OR/CR ng sasakyan, o personal loan po?",
                        psid=sender_psid,
                    )
                continue

            if AI_AUTO_QUALIFY and ai_state and ai_state["stage"] < AI_QUALIFY_MAX_STAGE and not has_escalate_keyword(text):
                loan_type = ai_state["loan_type"] or detect_loan_type(text)
                if ai_state["stage"] == 1 and not ai_state["loan_type"]:
                    if not loan_type:
                        # Could not understand it twice in a row, do not
                        # loop forever asking the same thing, hand off.
                        clear_ai_state(db, sender_psid)
                    else:
                        set_ai_state(db, sender_psid, 2, loan_type)
                        send_sender_action(sender_psid, "typing_on")
                        send_to_messenger(
                            "Salamat po! Para sa " + loan_type + ", magkano po ang kailangan niyong "
                            "halaga, o ano po ang value ng property o sasakyan?",
                            psid=sender_psid,
                        )
                        continue

            # Either AI auto qualify is off, this lead already finished
            # its qualify questions, an escalate keyword was used, or it
            # could not be classified: create the real card for the
            # consultant now, carrying over whatever was learned so far.
            final_loan_type = None
            if ai_state:
                final_loan_type = ai_state["loan_type"]
                clear_ai_state(db, sender_psid)

            item_id = str(uuid.uuid4())
            db.execute(
                """INSERT INTO queue
                   (id, lead_name, lead_psid, platform, incoming_text, draft_reply,
                    status, created_at, updated_at, demo, duplicate_count, first_seen_at, incoming_mid,
                    pre_qualified_type)
                   VALUES (?, ?, ?, 'Messenger', ?, ?, 'pending', ?, ?, ?, 0, ?, ?, ?)""",
                (
                    item_id,
                    "Lead " + sender_psid[-4:],
                    sender_psid,
                    text,
                    "Hindi pa po ito automatic na na-draft, pakisulat po ang sagot bago i-send.",
                    ts,
                    ts,
                    1 if DEMO_MODE else 0,
                    ts,
                    mid,
                    final_loan_type,
                ),
            )
            created += 1

        # Comments on your Page's posts arrive separately from DMs, as
        # "feed" changes, not "messaging" events. A comment is NOT a
        # message - replying to it needs a different Send API call (a
        # "private reply" keyed by comment_id, valid 7 days from the
        # comment), so these get their own lane into the same queue.
        for change in entry.get("changes", []):
            if change.get("field") != "feed":
                continue
            value = change.get("value", {})
            if value.get("item") != "comment" or value.get("verb") != "add":
                continue
            comment_id = value.get("comment_id")
            post_id = value.get("post_id")
            commenter = value.get("from", {})
            commenter_name = commenter.get("name") or "Unknown Commenter"
            comment_text = value.get("message", "")
            if not comment_id:
                continue

            if find_existing_pending_by_comment(db, comment_id):
                continue  # webhook redelivery of a comment we already queued

            if AUTO_PUBLIC_ACK:
                # Best effort, generic, no personal or financial info, so
                # the public thread never looks ignored while the real
                # private answer waits for the consultant's approval.
                post_public_comment_reply(comment_id, pick_public_ack_message(comment_id))

            ts = now_ms()
            item_id = str(uuid.uuid4())
            db.execute(
                """INSERT INTO queue
                   (id, lead_name, lead_psid, platform, incoming_text, draft_reply,
                    status, created_at, updated_at, demo, duplicate_count, first_seen_at,
                    source, comment_id, post_id)
                   VALUES (?, ?, NULL, 'Facebook Comment', ?, ?, 'pending', ?, ?, ?, 0, ?, 'comment', ?, ?)""",
                (
                    item_id,
                    commenter_name,
                    comment_text,
                    "Hi po! Salamat sa inyong komento, pakisabi po ang karagdagang detalye para matulungan po namin kayo.",
                    ts,
                    ts,
                    1 if DEMO_MODE else 0,
                    ts,
                    comment_id,
                    post_id,
                ),
            )
            created += 1
    db.commit()
    return jsonify({"ok": True, "created": created}), 200


@app.route("/api/queue", methods=["GET"])
def list_queue():
    db = get_db()
    rows = db.execute(
        "SELECT * FROM queue WHERE status='pending' ORDER BY created_at ASC"
    ).fetchall()
    return jsonify([row_to_dict(r) for r in rows])


@app.route("/api/queue", methods=["POST"])
def create_queue_item():
    """Manual/testing entry point, or for n8n to push a drafted item directly
    (bypassing the raw Meta webhook) with lead_name, lead_psid, incoming_text,
    draft_reply already filled in."""
    body = request.get_json(silent=True) or {}
    lead_psid = body.get("leadPsid", "")
    ts = now_ms()
    db = get_db()

    existing = find_existing_pending(db, lead_psid) if lead_psid else None
    if existing:
        incoming = body.get("incomingText", "")
        merged_text = (existing["incoming_text"] or "") + ("\n" + incoming if incoming else "")
        db.execute(
            """UPDATE queue SET incoming_text=?, updated_at=?,
               duplicate_count=duplicate_count+1 WHERE id=?""",
            (merged_text, ts, existing["id"]),
        )
        db.commit()
        return jsonify({"ok": True, "id": existing["id"], "merged": True}), 200

    item_id = str(uuid.uuid4())
    db.execute(
        """INSERT INTO queue
           (id, lead_name, lead_psid, platform, incoming_text, draft_reply,
            status, created_at, updated_at, demo, duplicate_count, first_seen_at)
           VALUES (?, ?, ?, ?, ?, ?, 'pending', ?, ?, ?, 0, ?)""",
        (
            item_id,
            body.get("leadName", "Unknown Lead"),
            lead_psid,
            body.get("platform", "Messenger"),
            body.get("incomingText", ""),
            body.get("draftReply", ""),
            ts,
            ts,
            1 if DEMO_MODE else 0,
            ts,
        ),
    )
    db.commit()
    return jsonify({"ok": True, "id": item_id, "merged": False}), 201


@app.route("/api/queue/<item_id>/send", methods=["POST"])
def send_item(item_id):
    body = request.get_json(silent=True) or {}
    text = body.get("text", "").strip()
    db = get_db()
    row = db.execute("SELECT * FROM queue WHERE id=?", (item_id,)).fetchone()
    if not row:
        return jsonify({"ok": False, "error": "not found"}), 404
    if not text:
        return jsonify({"ok": False, "error": "empty text"}), 400

    has_psid = bool(row["lead_psid"])
    if has_psid:
        send_sender_action(row["lead_psid"], "typing_off")
        ok, info = send_to_messenger(text, psid=row["lead_psid"])
    elif row["comment_id"]:
        # First-ever contact with this lead: they only commented, never
        # messaged us. This is a "private reply", valid within 7 days of
        # their comment, and Meta hands back their real PSID on success
        # so every message after this one can use the normal DM path.
        ok, info = send_to_messenger(text, comment_id=row["comment_id"])
    elif row["post_id"]:
        ok, info = send_to_messenger(text, post_id=row["post_id"])
    else:
        return jsonify({"ok": False, "error": "no psid, comment_id, or post_id on file for this lead"}), 400

    ts = now_ms()
    if ok:
        resolved_psid = info.get("recipient_id") if isinstance(info, dict) else None
        if resolved_psid and not has_psid:
            db.execute("UPDATE queue SET lead_psid=? WHERE id=?", (resolved_psid, item_id))
        db.execute(
            "UPDATE queue SET status='sent', sent_text=?, updated_at=?, demo=?, error=NULL WHERE id=?",
            (text, ts, 1 if DEMO_MODE else 0, item_id),
        )
        db.commit()
        return jsonify({"ok": True, "demo": DEMO_MODE, "info": info})
    else:
        db.execute(
            "UPDATE queue SET status='send_failed', updated_at=?, error=? WHERE id=?",
            (ts, json.dumps(info), item_id),
        )
        db.commit()
        return jsonify({"ok": False, "demo": DEMO_MODE, "error": info}), 502


@app.route("/api/queue/<item_id>/react", methods=["POST"])
def react_to_item(item_id):
    """React to the lead's original message with an emoji, the way a real
    Filipino Facebook Page admin would (love/like/haha/wow/sad/angry, or
    pass a raw emoji directly in 'emoji'). Call with {"reaction": null}
    or sender_action unreact to remove it."""
    body = request.get_json(silent=True) or {}
    reaction_name = body.get("reaction")
    raw_emoji = body.get("emoji")

    db = get_db()
    row = db.execute("SELECT * FROM queue WHERE id=?", (item_id,)).fetchone()
    if not row:
        return jsonify({"ok": False, "error": "not found"}), 404
    if not row["incoming_mid"]:
        return jsonify({"ok": False, "error": "no message id on file for this lead (older item, or demo data)"}), 400

    if reaction_name is None and raw_emoji is None:
        ok, info = send_sender_action(row["lead_psid"], "unreact", {"message_id": row["incoming_mid"]})
    else:
        emoji = raw_emoji or REACTION_EMOJI.get(reaction_name)
        if not emoji:
            return jsonify({"ok": False, "error": "unknown reaction, use one of: " + ", ".join(REACTION_EMOJI)}), 400
        ok, info = send_sender_action(
            row["lead_psid"], "react", {"message_id": row["incoming_mid"], "reaction": emoji}
        )

    if ok:
        return jsonify({"ok": True, "demo": DEMO_MODE, "info": info})
    return jsonify({"ok": False, "demo": DEMO_MODE, "error": info}), 502


@app.route("/api/queue/<item_id>/delete", methods=["POST"])
def delete_item(item_id):
    db = get_db()
    ts = now_ms()
    db.execute("UPDATE queue SET status='deleted', updated_at=? WHERE id=?", (ts, item_id))
    db.commit()
    return jsonify({"ok": True})


@app.route("/api/queue/<item_id>/status", methods=["GET"])
def item_status(item_id):
    """For the automation to poll: has this been sent yet, or not?"""
    db = get_db()
    row = db.execute("SELECT * FROM queue WHERE id=?", (item_id,)).fetchone()
    if not row:
        return jsonify({"ok": False, "error": "not found"}), 404
    return jsonify({"ok": True, "item": row_to_dict(row)})


@app.route("/api/summary", methods=["GET"])
def summary():
    """Daily or weekly leads-handled summary, plus average response time
    for leads that were sent (first_seen_at -> updated_at on send)."""
    range_param = request.args.get("range", "daily")
    window_ms = 24 * 60 * 60 * 1000 if range_param == "daily" else 7 * 24 * 60 * 60 * 1000
    since = now_ms() - window_ms

    db = get_db()
    rows = db.execute("SELECT * FROM queue WHERE created_at >= ?", (since,)).fetchall()

    sent = [r for r in rows if r["status"] == "sent"]
    deleted = [r for r in rows if r["status"] == "deleted"]
    failed = [r for r in rows if r["status"] == "send_failed"]
    pending = [r for r in rows if r["status"] == "pending"]
    duplicates_merged = sum(r["duplicate_count"] or 0 for r in rows)

    response_times = []
    for r in sent:
        start = r["first_seen_at"] or r["created_at"]
        if start and r["updated_at"]:
            response_times.append((r["updated_at"] - start) / 60000.0)
    avg_response_minutes = round(sum(response_times) / len(response_times), 1) if response_times else None

    sla_breaches = sum(
        1 for r in pending
        if (now_ms() - (r["first_seen_at"] or r["created_at"] or now_ms())) / 60000.0 >= SLA_MINUTES
    )

    return jsonify({
        "range": range_param,
        "windowHours": window_ms // 3600000,
        "sentCount": len(sent),
        "deletedCount": len(deleted),
        "failedCount": len(failed),
        "pendingCount": len(pending),
        "duplicatesMerged": duplicates_merged,
        "avgResponseMinutes": avg_response_minutes,
        "slaMinutesThreshold": SLA_MINUTES,
        "currentSlaBreaches": sla_breaches,
    })


# Always initialize the DB at import time, not just when run directly,
# so this also works correctly under a production server like gunicorn
# (which imports this module instead of executing it as __main__).
init_db()

if __name__ == "__main__":
    print("Asialink Approvals backend starting on port", PORT)
    print("DEMO_MODE =", DEMO_MODE, "(set PAGE_ACCESS_TOKEN to go live)")
    app.run(host="0.0.0.0", port=PORT)
