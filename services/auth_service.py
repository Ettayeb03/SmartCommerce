from uuid import uuid4

from argon2 import PasswordHasher
from argon2.exceptions import InvalidHash, VerificationError

from config.database import connect, now

HASHER = PasswordHasher()
DUMMY_HASH = HASHER.hash(uuid4().hex)


def add_user(username, email, password, role):
    username, email = username.strip().lower(), email.strip().lower()
    if not username or "@" not in email or len(password) < 12 or role not in {"admin", "analyst"}:
        raise ValueError("Identifiant, courriel, rôle valide et mot de passe de 12 caractères minimum requis.")
    with connect() as db:
        db.execute("INSERT INTO users VALUES (?,?,?,?,?,?,1)",
                   (uuid4().hex, username, email, HASHER.hash(password), role, now()))


def authenticate(username, password):
    with connect() as db:
        records = db.rows("SELECT * FROM users WHERE username=?", (username.strip().lower(),))
    record = records[0] if records else None
    try:
        HASHER.verify(record["password_hash"] if record else DUMMY_HASH, password)
    except (VerificationError, InvalidHash):
        return None
    return record["user_id"] if record and record["is_active"] else None


def get_user(user_id):
    with connect() as db:
        users = db.rows("SELECT user_id,username,role FROM users WHERE user_id=? AND is_active=1", (user_id,))
    return users[0] if users else None


def update_user(actor_id, user_id, role, active):
    if role not in {"admin", "analyst"} or actor_id == user_id:
        raise ValueError("Votre propre rôle et votre propre statut sont protégés.")
    with connect() as db:
        db.execute("UPDATE users SET role=?, is_active=? WHERE user_id=?", (role, int(active), user_id))
