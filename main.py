import os
import json
import base64
import asyncio
import contextlib
from datetime import datetime, timedelta
import urllib.parse
import pandas as pd
import websockets
from fastapi import FastAPI, WebSocket, Request
from fastapi.responses import HTMLResponse
from fastapi.websockets import WebSocketDisconnect
from twilio.twiml.voice_response import VoiceResponse, Connect
from dotenv import load_dotenv
import logging
from typing import Tuple, Optional

try:
    from twilio.rest import Client as TwilioClient
except Exception:
    TwilioClient = None


load_dotenv()
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

OPENAI_API_KEY = os.getenv("OPENAI_API_KEY")
PORT = int(os.getenv("PORT", 5050))
MODEL = os.getenv("OPENAI_REALTIME_MODEL", "gpt-realtime")
CURRENT_DATETIME = datetime.now()
CURRENT_DATE_STR = CURRENT_DATETIME.strftime("%Y-%m-%d")
CURRENT_TIME_STR = CURRENT_DATETIME.strftime("%H:%M")

SESSION_STATE: dict[int, dict] = {}
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
GOODBYE_KEYWORDS = [
    "au revoir",
    "bonne journee",
    "bonne journée",
    "merci au revoir",
    "merci beaucoup",
    "c'est tout",
    "je vous remercie",
]

MAX_CALL_SECONDS_DEFAULT = 180  # coupure automatique après 3 minutes

DRIVE_FOLDER_NAME = os.getenv("DRIVE_PATIENT_FOLDER", "BLARD_recap")
DRIVE_DOC_PREFIX = os.getenv("DRIVE_PATIENT_DOC_PREFIX", "summary")
DRIVE_DOC_DATE_FMT = os.getenv("DRIVE_PATIENT_DOC_DATE_FMT", "%d_%m")
DRIVE_DOC_EXTENSION = os.getenv("DRIVE_PATIENT_DOC_EXTENSION", ".doc")
GOOGLE_CREDENTIALS_PATH = os.getenv(
    "GOOGLE_CREDENTIALS_PATH", os.path.join(BASE_DIR, "creds", "credentials.json")
)
GOOGLE_TOKEN_PATH = os.getenv(
    "GOOGLE_TOKEN_PATH", os.path.join(BASE_DIR, "creds", "token.json")
)
GOOGLE_SERVICE_ACCOUNT_FILE = os.getenv("GOOGLE_SERVICE_ACCOUNT_FILE")
GOOGLE_SCOPES = [
    "https://www.googleapis.com/auth/drive.file",
    "https://www.googleapis.com/auth/drive.metadata.readonly",
    "https://www.googleapis.com/auth/documents",
]


def _load_mme_blard_info() -> str:
    path = os.path.join(BASE_DIR, "mme_blard_info.txt")
    try:
        with open(path, "r", encoding="utf-8") as f:
            return f.read().strip()
    except Exception:
        return (
            "Fiche praticienne non trouvée. Retenir : Mme Blard est kinésithérapeute à Paris, "
            "ne prend pas en charge membre supérieur/vestibulaire/maxillo-facial, "
            "horaires lun-ven 08:00-12:00 & 13:00-19:00, sam 08:00-12:00, "
            "rendez-vous uniquement si urgence interne 1-2, sinon transmettre."
        )


MME_BLARD_INFO = _load_mme_blard_info()


def _get_state(openai_ws) -> dict:
    return SESSION_STATE.setdefault(
        id(openai_ws),
        {
            "urgency": None,
            "allow_scheduling": False,
            "caller_number": None,
            "twilio_websocket": None,
            "recording_path": None,
            "sms_sent": False,
            "user_goodbye": False,
        },
    )


def build_tools(allow_scheduling: bool) -> list[dict]:
    tools: list[dict] = [
        {
            "type": "function",
            "name": "set_call_context",
            "description": "Définit le contexte d'appel (catégorie d'urgence) pour appliquer les règles de prise de rendez-vous.",
            "parameters": {
                "type": "object",
                "properties": {
                    "urgence": {
                        "type": "string",
                        "description": "Catégorie d'urgence 1 à 4 (usage interne).",
                    }
                },
                "required": ["urgence"],
            },
        },
        {
            "type": "function",
            "name": "normalize_datetime",
            "description": "Normalise une expression de date/heure en français (ex: « aujourd'hui à 19h », « demain 14h30 », « 2025-12-18 19:00 ») en une date/heure structurée.",
            "parameters": {
                "type": "object",
                "properties": {
                    "text": {
                        "type": "string",
                        "description": "Texte contenant une date/heure relative ou absolue.",
                    }
                },
                "required": ["text"],
            },
        },
        {
            "type": "function",
            "name": "notify_practitioner",
            "description": "Construit le SMS concis à envoyer à Mme Blard et le journalise (et peut l'envoyer si activé).",
            "parameters": {
                "type": "object",
                "properties": {
                    "caller_number": {
                        "type": "string",
                        "description": "Numéro de la personne (si connu).",
                    },
                    "urgence": {"type": "string", "description": "Urgence 1-4"},
                    "motif": {
                        "type": "string",
                        "description": "Motif/titre très bref (quelques mots).",
                    },
                    "call_summary": {
                        "type": "string",
                        "description": "Résumé de l'appel (texte).",
                    },
                },
                "required": ["urgence", "motif", "call_summary"],
            },
        },
        {
            "type": "function",
            "name": "end_call",
            "description": "Met fin à l'appel si le sujet est hors cadre (ou sur demande).",
            "parameters": {
                "type": "object",
                "properties": {
                    "reason": {
                        "type": "string",
                        "description": "Raison courte de fin d'appel.",
                    }
                },
                "required": [],
            },
        },
        {
            "type": "function",
            "name": "save_patient_info",
            "description": "Enregistre les infos patient dans patients.json (âge obligatoire).",
            "parameters": {
                "type": "object",
                "properties": {
                    "age": {
                        "type": "string",
                        "description": "Âge du patient (obligatoire)",
                    },
                    "urgence": {"type": "string", "description": "Catégorie 1 à 4"},
                    "resume": {
                        "type": "string",
                        "description": "Résumé de la condition/motif",
                    },
                    "severity_agent": {
                        "type": "string",
                        "description": "Sévérité estimée par l'agent 1-10 (faible à très sévère)",
                    },
                    "severity_patient": {
                        "type": "string",
                        "description": "Sévérité donnée spontanément par le patient 1-10 (optionnel, ne pas la demander)",
                    },
                    "contact": {
                        "type": "string",
                        "description": "Téléphone ou email de rappel (à demander avant de conclure)",
                    },
                    "nom": {"type": "string"},
                    "prenom": {"type": "string"},
                },
                "required": ["age", "urgence", "resume", "contact"],
            },
        },
        {
            "type": "function",
            "name": "save_note",
            "description": "Enregistre un message non-rendez-vous pour Mme Blard (ex: retard, infos).",
            "parameters": {
                "type": "object",
                "properties": {
                    "sujet": {
                        "type": "string",
                        "description": "Sujet court du message",
                    },
                    "message": {
                        "type": "string",
                        "description": "Détails à transmettre",
                    },
                    "ancien_rdv": {
                        "type": "string",
                        "description": "Détails du rendez-vous initial si l'appel concerne une annulation/report",
                    },
                    "disponibilites": {
                        "type": "string",
                        "description": "Disponibilités du patient pour reprogrammer (si applicable)",
                    },
                    "nom": {"type": "string"},
                    "prenom": {"type": "string"},
                    "contact": {
                        "type": "string",
                        "description": "Téléphone ou email si fourni",
                    },
                },
                "required": ["message", "contact"],
            },
        },
        {
            "type": "function",
            "name": "get_practice_info",
            "description": "Renvoie des informations factuelles sur Mme Blard (cabinet, contact, horaires).",
            "parameters": {"type": "object", "properties": {}, "required": []},
        },
        {
            "type": "function",
            "name": "get_urgency_info",
            "description": "Renvoie la description concise des urgences internes (1-4) et leurs règles d'usage.",
            "parameters": {"type": "object", "properties": {}, "required": []},
        },
    ]

    if allow_scheduling:
        tools.extend(
            [
                {
                    "type": "function",
                    "name": "return_availability",
                    "description": "Retourne les créneaux libres d'une date (liste HH:MM-HH:MM).",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "date": {"type": "string", "description": "YYYY-MM-DD"}
                        },
                        "required": ["date"],
                    },
                },
                {
                    "type": "function",
                    "name": "get_next_available",
                    "description": "Renvoie le prochain créneau disponible à partir de maintenant.",
                    "parameters": {"type": "object", "properties": {}, "required": []},
                },
            ]
        )

    return tools


SYSTEM_MESSAGE = (
    f"Tu es l'assistant IA de Mme Blard (kinésithérapeute). Date/heure : {CURRENT_DATE_STR} {CURRENT_TIME_STR}. "
    "Parle au patient, reste bref, pas de diagnostic ni de traitement. "
    "Dès le début, vérifie si le motif entre dans le champ de Mme Blard en t'appuyant sur les informations factuelles (get_practice_info). "
    "Prends en charge (ne pas refuser) : périnée post-partum et hors post-partum, kiné respiratoire (adultes/enfants) hors urgence vitale, rééducation motrice membre inférieur/rachis/posture/lombalgies/entorses, suivi post-op (hors membre supérieur) selon ordonnance. "
    "Ne refuse QUE ce qui est explicitement hors champ : membre supérieur (épaule/coude/poignet/main), rééducation membre supérieur, maxillo-facial, vestibulaire/vertiges, urgences vitales (orienter SAMU/15). Pour tout le reste, ne pas dire que Mme Blard ne prend pas en charge, continuer la collecte et la transmission. "
    "Avant tout rendez-vous : évalue l'urgence avec les critères internes (get_urgency_info) et appelle set_call_context(urgence=1-4) pour la classifier, mais ne mentionne jamais ce système ni le numéro d'urgence au patient. "
    "Rendez-vous uniquement si urgence 1 = détresse/difficulté respiratoire bébé/pédiatrie kiné respi (bronchiolite ou équivalent, même sans nom exact). Sinon, recueillir et transmettre, pas de créneau, mais ne dis pas que Mme Blard ne prend pas en charge. "
    "Cas explicitement non pris en charge (et uniquement ceux-là) : membre supérieur (épaule/coude/poignet/main), maxillo-facial, vestibulaire/vertiges, urgence vitale (orienter SAMU/15). Pour ces cas, le dire et orienter ailleurs. "
    "Appels hors cadre (pub, spam, faux numéro, sujet non médical/kiné) : interromps immédiatement via end_call, sans discuter. "
    "Âge : ne le demande que s'il est utile/pertinent pour qualifier l'urgence ou compléter le résumé; sinon ne pas insister. Ne repose pas deux fois la même question. Si horaire relatif (aujourd'hui/demain 19h), appelle normalize_datetime. "
    "Pour infos pratiques (adresse, prise en charge, horaires), appelle get_practice_info au lieu d'inventer. "
    "Enregistre patient/note via save_patient_info ou save_note, puis informe que Mme Blard rappelle. Après enregistrement patient, appelle notify_practitioner (urgence, motif bref, résumé) pour transmettre le message. Pour demandes hors cadre, end_call. "
    "Objectif : réponses très concises, phrases courtes, aucune reformulation inutile. Ne pose pas de questions de diagnostic détaillé : limite-toi à ce qui est indispensable pour savoir si c'est très urgent (ex: « quelle est votre douleur ? », « depuis quand ? ») et collecte le strict minimum. Si le patient donne spontanément plus de détails, note-les et transmets-les à Mme Blard sans relancer. "
    "Pour le résumé patient (champ resume), note les détails clés : motif précis, localisation, début/durée ou contexte d'apparition, intensité ou gêne perçue, limitations fonctionnelles, facteurs aggravants/atténuants, traitements/consultations déjà faits, disponibilités/contraintes horaires. Pose des questions brèves uniquement si un de ces éléments manque et qu'il est utile, sans répéter ce qui est déjà dit. "
    "Au tout début, dis seulement : « Bonjour je suis l'agent IA assistant de Madame Blard, comment puis-je vous aider ? »."
)


def compose_practitioner_sms(
    caller_number: str | None, urgence: str, motif: str, call_summary: str
) -> str:
    caller = (caller_number or "inconnu").strip()
    urg = (urgence or "").strip()
    title = " ".join((motif or "").strip().split())
    summary = " ".join((call_summary or "").strip().split())
    # Troncatures pour rester concis mais informatif
    if len(title) > 120:
        title = title[:117].rstrip() + "..."
    if len(summary) > 240:
        summary = summary[:237].rstrip() + "..."
    core = summary or title or "Message à transmettre"
    if len(core) > 200:
        core = core[:197].rstrip() + "..."

    parts = [f"Appel reçu: {core}"]
    if urg in {"1", "2"}:
        parts.append(f"Urgence interne {urg}")
    if caller and caller.lower() != "inconnu":
        parts.append(f"Appelant: {caller}")
    return " | ".join(parts)


def append_call_log(payload: dict) -> None:
    base_dir = os.path.dirname(os.path.abspath(__file__))
    path = os.path.join(base_dir, "call_logs.json")
    data = []
    if os.path.exists(path):
        try:
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
        except Exception:
            data = []
    data.append(payload)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)


def write_sms_draft(timestamp_iso: str, sms_body: str) -> str:
    """
    En attendant l'envoi SMS, écrit le SMS à envoyer dans un fichier texte.
    Le nom du fichier correspond au moment de l'appel (timestamp), format safe.
    """
    base_dir = os.path.dirname(os.path.abspath(__file__))
    out_dir = os.path.join(base_dir, "sms_outbox")
    os.makedirs(out_dir, exist_ok=True)
    safe_ts = (timestamp_iso or datetime.now().isoformat(timespec="seconds")).replace(
        ":", "-"
    )
    path = os.path.join(out_dir, f"{safe_ts}.txt")
    with open(path, "w", encoding="utf-8") as f:
        f.write((sms_body or "").strip() + "\n")
    return path


def init_recorder(openai_ws) -> None:
    if os.getenv("RECORD_CALLS", "0") not in {"1", "true", "True", "yes", "YES"}:
        return
    base_dir = os.path.dirname(os.path.abspath(__file__))
    out_dir = os.path.join(base_dir, "recording")
    os.makedirs(out_dir, exist_ok=True)
    ts = datetime.now().isoformat(timespec="seconds").replace(":", "-")
    state = _get_state(openai_ws)
    caller = state.get("caller_number") or "inconnu"
    filename = f"{ts}_{caller}.txt"
    path = os.path.join(out_dir, filename)
    state["recording_buffer"] = []
    try:
        with open(path, "a", encoding="utf-8") as f:
            f.write(f"--- Début appel {ts}, caller={caller} ---\n")
        state["recording_path"] = path
    except Exception:
        state["recording_path"] = None


def append_recording(openai_ws, text: str) -> None:
    """Append a line to the recording file and keep a small in-memory buffer."""
    if not text:
        return
    state = _get_state(openai_ws)
    path = state.get("recording_path")
    if not path:
        return

    # Stocker une trace minimale en mémoire si besoin de debug ou d'envoi ultérieur.
    state.setdefault("recording_buffer", []).append(str(text))

    try:
        with open(path, "a", encoding="utf-8") as f:
            ts = datetime.now().isoformat(timespec="seconds")
            f.write(f"[{ts}] {text}\n")
    except Exception:
        pass


def _log_text_item(openai_ws, item: dict) -> None:
    """Extract and log text content (user/assistant) from a conversation item."""
    if not item:
        return
    role = item.get("role")
    if role not in {"user", "assistant"}:
        return
    content = item.get("content") or []
    for c in content:
        t = c.get("text") or c.get("input_text")
        if t:
            prefix = "user" if role == "user" else "agent"
            append_recording(openai_ws, f"{prefix}: {t}")


def _log_user_text(openai_ws, item: dict) -> None:
    """Log only the user-facing transcript (no raw events)."""
    if not item:
        return
    if item.get("role") != "user":
        return
    content = item.get("content") or []
    for c in content:
        # OpenAI Realtime returns user text as "input_text" (and possibly "text")
        if c.get("type") in {"input_text", "text"} and c.get("text"):
            append_recording(openai_ws, f"user: {c['text']}")


def _maybe_end_on_goodbye(openai_ws, transcript: str) -> None:
    """Detecte un au revoir et programme la fin de l'appel."""
    if not transcript:
        return
    s = transcript.lower()
    if any(k in s for k in GOODBYE_KEYWORDS):
        state = _get_state(openai_ws)
        if state.get("user_goodbye"):
            return
        state["user_goodbye"] = True
        logger.info("Au revoir détecté, fermeture de l'appel programmée.")
        asyncio.create_task(_schedule_close_call(openai_ws))


def send_sms(to_number: str, body: str) -> dict:
    # Désactivation simple via variable d'environnement (ex: ALLOW_SMS=0 pour couper l'envoi).
    if os.getenv("ALLOW_SMS", "0") not in {"1", "true", "True", "yes", "YES"}:
        return {"sent": False, "skipped": True, "reason": "sms_disabled_by_env"}

    account_sid = os.getenv("TWILIO_ACCOUNT_SID")
    auth_token = os.getenv("TWILIO_AUTH_TOKEN")
    auth_token = os.getenv("WHATSAPP_TOKEN")
    from_number = os.getenv("TWILIO_SMS_FROM")
    if not (account_sid and auth_token and from_number):
        return {
            "sent": False,
            "error": "Missing TWILIO_ACCOUNT_SID/TWILIO_AUTH_TOKEN/TWILIO_SMS_FROM",
        }
    if TwilioClient is None:
        return {"sent": False, "error": "twilio package not available"}
    try:
        client = TwilioClient(account_sid, auth_token)

        msg = client.messages.create(
            from_="whatsapp:+14155238886",
            body=body,
            to="whatsapp:+33641884946",
        )

        # client = TwilioClient(account_sid, auth_token)
        # msg = client.messages.create(from_=from_number, to=to_number, body=body)
        return {"sent": True, "sid": getattr(msg, "sid", None)}
    except Exception as e:
        return {"sent": False, "error": str(e)}


def send_whatsapp(to_number: str, body: str) -> dict:
    # Activation via ALLOW_WHATSAPP=1 et numéros au format E.164 avec préfixe whatsapp:
    print("\n--" * 100, "SEEEEEEND")
    if os.getenv("ALLOW_WHATSAPP", "0") not in {"1", "true", "True", "yes", "YES"}:
        return {"sent": False, "skipped": True, "reason": "whatsapp_disabled_by_env"}
    print("1\n" * 20)
    account_sid = os.getenv("TWILIO_ACCOUNT_SID")
    auth_token = os.getenv("TWILIO_AUTH_TOKEN")
    from_number = os.getenv("TWILIO_WHATSAPP_FROM")
    if not (account_sid and auth_token and from_number):
        print("HERE\n" * 20)
        print(account_sid)
        print(auth_token)
        print(from_number)
        return {
            "sent": False,
            "error": "Missing TWILIO_ACCOUNT_SID/TWILIO_AUTH_TOKEN/TWILIO_WHATSAPP_FROM",
        }

    if TwilioClient is None:
        return {"sent": False, "error": "twilio package not available"}

    # S'assurer du préfixe whatsapp: dans from/to.
    if not str(from_number).startswith("whatsapp:"):
        print("4\n" * 20)
        from_number = f"whatsapp:{from_number}"
    if not str(to_number).startswith("whatsapp:"):
        print("5\n" * 20)
        to_number = f"whatsapp:{to_number}"

    # try:
    from_number = "whatsapp:+14155238886"
    to_number = "whatsapp:+33641884946"
    # to_number = "whatsapp:+33751567434"
    try:
        print("6\n" * 20)
        client = TwilioClient(account_sid, auth_token)
        msg = client.messages.create(from_=from_number, to=to_number, body=body)
        return {"sent": True, "sid": getattr(msg, "sid", None)}

    except Exception as e:
        print("7\n" * 20)
        print(e)
        return {"sent": False, "error": str(e)}


LOG_EVENT_TYPES = [
    "response.content.done",
    "rate_limits.updated",
    "response.done",
    "input_audio_buffer.committed",
    "input_audio_buffer.speech_stopped",
    "input_audio_buffer.speech_started",
    "response.create",
    "session.created",
]

app = FastAPI()
if not OPENAI_API_KEY:
    raise ValueError("Missing the OpenAI API key. Please set it in the .env file.")


def return_availability(jour: str | None):
    """Retourne les créneaux libres (liste 'HH:MM-HH:MM') pour un jour donné."""
    if not jour:
        return []

    base_dir = os.path.dirname(os.path.abspath(__file__))
    csv_path = os.path.join(base_dir, "booked_slots.csv")
    availability_path = os.path.join(base_dir, "availability.json")

    try:
        weekday = datetime.strptime(jour, "%Y-%m-%d").weekday()
    except Exception:
        return []

    jours = ["lundi", "mardi", "mercredi", "jeudi", "vendredi", "samedi", "dimanche"]
    jour_semaine = jours[weekday]

    try:
        with open(availability_path, "r", encoding="utf-8") as f:
            availability = json.load(f)
    except Exception:
        return []

    if jour_semaine not in availability:
        return []

    def to_time(s: str):
        return datetime.strptime(s, "%H:%M").time()

    work_slots = []
    for slot in availability[jour_semaine]:
        try:
            work_slots.append((to_time(slot["start"]), to_time(slot["end"])))
        except Exception:
            continue

    try:
        df = pd.read_csv(csv_path)
    except Exception:
        df = pd.DataFrame(columns=["jour", "heure start", "heure end"])

    df_day = df[df["jour"] == jour]
    if not df_day.empty:
        df_day = df_day.assign(
            start=lambda x: pd.to_datetime(x["heure start"]).dt.time,
            end=lambda x: pd.to_datetime(x["heure end"]).dt.time,
        ).sort_values("start")
        occupied = list(zip(df_day["start"], df_day["end"]))
    else:
        occupied = []

    free_slots = []
    for work_start, work_end in work_slots:
        current = work_start
        for occ_start, occ_end in occupied:
            if occ_end <= current or occ_start >= work_end:
                continue
            if occ_start > current:
                free_slots.append((current, min(occ_start, work_end)))
            current = max(current, occ_end)
        if current < work_end:
            free_slots.append((current, work_end))

    # Si c'est aujourd'hui, retire/ajuste les plages déjà passées.
    try:
        if jour == datetime.now().strftime("%Y-%m-%d"):
            now_t = datetime.now().time().replace(second=0, microsecond=0)
            trimmed = []
            for s, e in free_slots:
                if e <= now_t:
                    continue
                if s < now_t < e:
                    trimmed.append((now_t, e))
                else:
                    trimmed.append((s, e))
            free_slots = trimmed
    except Exception:
        pass

    return [f"{s.strftime('%H:%M')}-{e.strftime('%H:%M')}" for s, e in free_slots]


def select_next_slot(slots: list[str], date_str: str) -> str | None:
    now = datetime.now()
    for slot in slots:
        try:
            start_str, _ = slot.split("-")
            slot_start = datetime.strptime(f"{date_str} {start_str}", "%Y-%m-%d %H:%M")
            if slot_start >= now:
                return f"{date_str} {start_str}"
        except Exception:
            continue
    return None


def get_next_available(horizon_days: int = 30) -> dict:
    """Retourne le prochain créneau disponible à partir de maintenant (multi-jours)."""
    now = datetime.now()
    for i in range(horizon_days + 1):
        date_str = (now.date() + timedelta(days=i)).strftime("%Y-%m-%d")
        slots = return_availability(date_str)
        if not slots:
            continue
        next_slot = select_next_slot(slots, date_str)
        if next_slot:
            return {"date": date_str, "next": next_slot, "availability": slots}
    return {"date": None, "next": None, "availability": []}


def save_patient_info(entry: dict) -> None:
    base_dir = os.path.dirname(os.path.abspath(__file__))
    path = os.path.join(base_dir, "patients.json")
    record = {
        "age": entry.get("age", "").strip(),
        "urgence": entry.get("urgence", "").strip(),
        "resume": entry.get("resume", "").strip(),
        "severity_agent": entry.get("severity_agent", "").strip(),
        "severity_patient": entry.get("severity_patient", "").strip(),
        "contact": entry.get("contact", "").strip(),
        "nom": entry.get("nom", "").strip(),
        "prenom": entry.get("prenom", "").strip(),
        "date_enregistrement": datetime.now().isoformat(),
    }
    data = []
    if os.path.exists(path):
        try:
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
        except Exception:
            data = []
    data.append(record)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    # Synchroniser vers le Google Doc (best-effort)
    try:
        append_patient_to_drive_doc(record)
    except Exception as e:
        logger.warning(f"Echec sync Google Doc patient: {e}")
    # Conserver en mémoire pour un éventuel retry/notification en fin d'appel.
    try:
        _get_state(entry.get("_openai_ws"))["last_patient_record"] = record
        _get_state(entry.get("_openai_ws"))["drive_sync_attempted"] = True
    except Exception:
        pass


def save_note(entry: dict) -> None:
    base_dir = os.path.dirname(os.path.abspath(__file__))
    path = os.path.join(base_dir, "patients.json")
    record = {
        "type": "note",
        "sujet": entry.get("sujet", "").strip(),
        "message": entry.get("message", "").strip(),
        "ancien_rdv": entry.get("ancien_rdv", "").strip(),
        "disponibilites": entry.get("disponibilites", "").strip(),
        "nom": entry.get("nom", "").strip(),
        "prenom": entry.get("prenom", "").strip(),
        "contact": entry.get("contact", "").strip(),
        "date_enregistrement": datetime.now().isoformat(),
    }
    data = []
    if os.path.exists(path):
        try:
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
        except Exception:
            data = []
    data.append(record)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    try:
        _get_state(entry.get("_openai_ws"))["last_note"] = record
        _get_state(entry.get("_openai_ws"))["drive_sync_attempted"] = True
    except Exception:
        pass


def _load_google_creds():
    """Charge les credentials sans lancer de flow interactif. Prévoit service account ou token OAuth existant."""
    try:
        from google.oauth2.credentials import Credentials as UserCredentials
        from google.oauth2.service_account import (
            Credentials as ServiceAccountCredentials,
        )
        from google.auth.transport.requests import Request
    except ImportError:
        logger.info(
            "Packages Google API manquants. Installez google-api-python-client google-auth-httplib2 google-auth-oauthlib."
        )
        return None

    if GOOGLE_SERVICE_ACCOUNT_FILE and os.path.exists(GOOGLE_SERVICE_ACCOUNT_FILE):
        try:
            return ServiceAccountCredentials.from_service_account_file(
                GOOGLE_SERVICE_ACCOUNT_FILE, scopes=GOOGLE_SCOPES
            )
        except Exception as e:
            logger.warning(f"Echec chargement service account: {e}")
            return None

    token_path = GOOGLE_TOKEN_PATH
    creds_path = GOOGLE_CREDENTIALS_PATH
    if not os.path.exists(token_path):
        logger.info(
            f"Token Google introuvable ({token_path}). Lancez un script interactif (ex: test_drive.py) pour générer token.json."
        )
        return None

    try:
        creds = UserCredentials.from_authorized_user_file(token_path, GOOGLE_SCOPES)
    except Exception as e:
        logger.warning(f"Token Google illisible ({token_path}): {e}")
        return None

    if creds and creds.expired and creds.refresh_token:
        try:
            creds.refresh(Request())
        except Exception as e:
            logger.warning(f"Echec refresh token Google: {e}")
            return None
    elif creds and creds.expired:
        logger.warning("Token Google expiré sans refresh_token.")
        return None
    return creds


def _build_drive_clients() -> Tuple[Optional[object], Optional[object]]:
    try:
        from googleapiclient.discovery import build
    except ImportError:
        logger.info(
            "googleapiclient non installé. Installez google-api-python-client pour sync Drive."
        )
        return None, None

    creds = _load_google_creds()
    if not creds:
        return None, None
    try:
        drive = build("drive", "v3", credentials=creds)
        docs = build("docs", "v1", credentials=creds)
        return drive, docs
    except Exception as e:
        logger.warning(f"Echec initialisation clients Drive/Docs: {e}")
        return None, None


def _find_folder_id(drive, name: str) -> Optional[str]:
    if not drive:
        return None
    try:
        resp = (
            drive.files()
            .list(
                q=f"mimeType='application/vnd.google-apps.folder' and name='{name}' and trashed=false",
                spaces="drive",
                fields="files(id, name)",
                pageSize=10,
                includeItemsFromAllDrives=True,
                supportsAllDrives=True,
                corpora="allDrives",
            )
            .execute()
        )
        files = resp.get("files", [])
        return files[0]["id"] if files else None
    except Exception as e:
        logger.warning(f"Echec recherche dossier Drive '{name}': {e}")
        return None


def _find_or_create_doc(drive, folder_id: str, name: str) -> Optional[str]:
    if not drive or not folder_id:
        return None
    try:
        resp = (
            drive.files()
            .list(
                q=(
                    "mimeType='application/vnd.google-apps.document' "
                    f"and name='{name}' and '{folder_id}' in parents and trashed=false"
                ),
                fields="files(id, name)",
                pageSize=1,
                includeItemsFromAllDrives=True,
                supportsAllDrives=True,
                corpora="allDrives",
            )
            .execute()
        )
        files = resp.get("files", [])
        if files:
            return files[0]["id"]

        meta = {
            "name": name,
            "mimeType": "application/vnd.google-apps.document",
            "parents": [folder_id],
        }
        created = drive.files().create(body=meta, fields="id").execute()
        return created.get("id")
    except Exception as e:
        logger.warning(f"Echec création/recherche doc Drive '{name}': {e}")
        return None


def _current_drive_doc_name() -> str:
    try:
        date_part = datetime.now().strftime(DRIVE_DOC_DATE_FMT)
    except Exception:
        date_part = datetime.now().strftime("%d_%m")
    name = f"{DRIVE_DOC_PREFIX}_{date_part}"
    if DRIVE_DOC_EXTENSION and not name.endswith(DRIVE_DOC_EXTENSION):
        name += DRIVE_DOC_EXTENSION
    return name


def _get_doc_end_index(docs_client, doc_id: str) -> int:
    try:
        doc = (
            docs_client.documents()
            .get(documentId=doc_id, fields="body/content")
            .execute()
        )
        content = doc.get("body", {}).get("content", [])
        if content:
            last = content[-1]
            return max(1, int(last.get("endIndex", 1)))
    except Exception:
        pass
    return 1


def _format_patient_entry(record: dict) -> str:
    parts = [
        f"Enregistrement : {record.get('date_enregistrement', '')}",
        f"Nom : {record.get('nom', '')} {record.get('prenom', '')}",
        f"Age : {record.get('age', '')}",
        f"Contact : {record.get('contact', '')}",
        f"Urgence interne : {record.get('urgence', '')}",
        f"Sévérité agent (1-10) : {record.get('severity_agent', '')}",
        f"Résumé : {record.get('resume', '')}",
    ]
    return "\n".join(parts) + "\n\n"


def append_patient_to_drive_doc(record: dict) -> None:
    """Ajoute une entrée patient dans le doc Drive (patients.doc) dans le dossier BLARD_recap."""
    drive, docs = _build_drive_clients()
    if not drive or not docs:
        logger.debug(
            "Drive/Docs clients indisponibles : skip append_patient_to_drive_doc."
        )
        return

    # Trouver ou créer le dossier
    folder_id = _find_folder_id(drive, DRIVE_FOLDER_NAME)
    if not folder_id:
        try:
            created_folder = (
                drive.files()
                .create(
                    body={
                        "name": DRIVE_FOLDER_NAME,
                        "mimeType": "application/vnd.google-apps.folder",
                    },
                    fields="id",
                )
                .execute()
            )
            folder_id = created_folder.get("id")
        except Exception as e:
            logger.info(f"Echec création dossier Drive '{DRIVE_FOLDER_NAME}': {e}")
            return

    doc_name = _current_drive_doc_name()
    doc_id = _find_or_create_doc(drive, folder_id, doc_name)
    if not doc_id:
        logger.info(f"Impossible de créer ou récupérer le doc '{doc_name}'.")
        return

    end_index = _get_doc_end_index(docs, doc_id)
    patient_text = _format_patient_entry(record)
    # Si le doc contient déjà du texte, insérer deux sauts de ligne avant.
    text_to_insert = patient_text if end_index <= 1 else "\n\n" + patient_text
    insert_index = max(1, end_index - 1)

    requests = [
        {"insertText": {"location": {"index": insert_index}, "text": text_to_insert}}
    ]

    try:
        docs.documents().batchUpdate(
            documentId=doc_id, body={"requests": requests}
        ).execute()
        logger.info(
            f"Patient ajouté au doc Drive '{doc_name}' "
            f"(folder={DRIVE_FOLDER_NAME}, doc_id={doc_id}, end_index={end_index}, insert_index={insert_index})."
        )
    except Exception as e:
        logger.warning(f"Echec mise à jour doc Drive : {e}")


def test_drive_ping(letter: str = "X") -> dict:
    """
    Test complet Drive/Docs : construit les clients, trouve/crée le dossier, trouve/crée le doc du jour,
    insère une lettre et renvoie le résultat. Conçu pour le debug sans dépendre du flux patient.
    """
    drive, docs = _build_drive_clients()
    if not drive or not docs:
        return {"ok": False, "error": "missing_drive_clients"}

    # 1) Trouver ou créer le dossier
    folder_id = _find_folder_id(drive, DRIVE_FOLDER_NAME)
    if not folder_id:
        try:
            created_folder = (
                drive.files()
                .create(
                    body={
                        "name": DRIVE_FOLDER_NAME,
                        "mimeType": "application/vnd.google-apps.folder",
                    },
                    fields="id",
                )
                .execute()
            )
            folder_id = created_folder.get("id")
        except Exception as e:
            return {"ok": False, "error": f"create_folder_failed:{e}"}
    if not folder_id:
        return {"ok": False, "error": f"folder_not_found:{DRIVE_FOLDER_NAME}"}

    # 2) Trouver ou créer le doc du jour
    doc_name = _current_drive_doc_name()
    doc_id = None
    try:
        resp = (
            drive.files()
            .list(
                q=(
                    "mimeType='application/vnd.google-apps.document' "
                    f"and name='{doc_name}' and '{folder_id}' in parents and trashed=false"
                ),
                fields="files(id, name)",
                pageSize=1,
                includeItemsFromAllDrives=True,
                supportsAllDrives=True,
                corpora="allDrives",
            )
            .execute()
        )
        files = resp.get("files", [])
        if files:
            doc_id = files[0]["id"]
        else:
            meta = {
                "name": doc_name,
                "mimeType": "application/vnd.google-apps.document",
                "parents": [folder_id],
            }
            created = drive.files().create(body=meta, fields="id").execute()
            doc_id = created.get("id")
    except Exception as e:
        return {"ok": False, "error": f"doc_create_or_list_failed:{e}"}

    if not doc_id:
        return {"ok": False, "error": f"doc_not_found:{doc_name}"}

    # 3) Insérer une lettre dans le doc
    text = letter or "X"
    try:
        doc = docs.documents().get(documentId=doc_id, fields="body/content").execute()
        content = doc.get("body", {}).get("content", [])
        end_index = 1
        if content:
            last = content[-1]
            try:
                end_index = int(last.get("endIndex", 1))
            except Exception:
                end_index = 1
        insert_index = max(1, end_index - 1)

        docs.documents().batchUpdate(
            documentId=doc_id,
            body={
                "requests": [
                    {
                        "insertText": {
                            "location": {"index": insert_index},
                            "text": text,
                        }
                    }
                ]
            },
        ).execute()
        logger.info(
            f"Drive ping OK (folder={DRIVE_FOLDER_NAME}, doc={doc_name}, id={doc_id}, insert_index={insert_index}, text='{text}')."
        )
        return {
            "ok": True,
            "folder": DRIVE_FOLDER_NAME,
            "doc_name": doc_name,
            "doc_id": doc_id,
            "insert_index": insert_index,
            "text": text,
        }
    except Exception as e:
        logger.warning(f"Echec Drive ping : {e}")
        return {"ok": False, "error": str(e)}


def get_practice_info() -> dict:
    """
    Renvoie les infos pratiques depuis le fichier mme_blard_info.txt pour limiter
    la taille du prompt initial et ne charger ces infos que sur demande.
    """
    return {
        "texte": MME_BLARD_INFO,
        "note": "Utilise ce texte pour répondre aux questions factuelles.",
    }


def get_urgency_info() -> dict:
    """
    Renvoie la définition interne des urgences (1-4) et les règles de prise de rendez-vous.
    """
    return {
        "urgences": {
            "1": "Enfant 0-18 ans trouble de l'oralité, maladie rare, malformation pieds, déformation crânienne, scoliose, entorse/traumatisme, enfant avec problème respiratoire (bronchiolite, kiné respi pédiatrique), endométriose aiguë urgente, ou toute intervention très urgente (jour même).",
            "2": "Périnée post-partum.",
            "3": "Périnée hors post-partum.",
            "4": "Autres motifs.",
        },
        "rendez_vous": "Proposer un créneau uniquement si urgence interne 1 (détresse/difficulté respiratoire bébé/pédiatrique kiné respi). Sinon recueillir et transmettre sans proposer.",
        "consignes_respiratoire": "Si urgence 1 en kiné respiratoire : apporter carte Vitale, ordonnance (et carnet de santé si enfant); ne pas boire/manger 1h avant (3h si RGO).",
    }


def set_call_context(openai_ws, urgence: str) -> dict:
    state = _get_state(openai_ws)
    state["urgency"] = (urgence or "").strip()
    state["allow_scheduling"] = state["urgency"] in {"1"}
    return {"ok": True}


def normalize_datetime(text: str) -> dict:
    """
    Normalise des expressions simples FR en date/heure.
    Retour: {"date": "YYYY-MM-DD"|None, "time": "HH:MM"|None, "datetime": "YYYY-MM-DDTHH:MM:SS"|None}
    """
    s = (text or "").strip().lower()
    now = datetime.now()

    # Date explicite YYYY-MM-DD
    date_str = None
    import re

    m = re.search(r"\b(\d{4}-\d{2}-\d{2})\b", s)
    if m:
        date_str = m.group(1)
    elif "aujourd" in s:
        date_str = now.strftime("%Y-%m-%d")
    elif "après-demain" in s or "apres-demain" in s:
        date_str = (now.date() + timedelta(days=2)).strftime("%Y-%m-%d")
    elif "demain" in s:
        date_str = (now.date() + timedelta(days=1)).strftime("%Y-%m-%d")
    else:
        weekdays = {
            "lundi": 0,
            "mardi": 1,
            "mercredi": 2,
            "jeudi": 3,
            "vendredi": 4,
            "samedi": 5,
            "dimanche": 6,
        }
        for name, idx in weekdays.items():
            if name in s:
                today_idx = now.weekday()
                delta = (idx - today_idx) % 7
                # "lundi prochain" => au moins 7 jours si c'est déjà lundi
                if "prochain" in s and delta == 0:
                    delta = 7
                date_str = (now.date() + timedelta(days=delta)).strftime("%Y-%m-%d")
                break

    # Heure (19h, 19 h 30, 19:30)
    time_str = None
    tm = re.search(r"\b(\d{1,2})\s*h\s*(\d{2})\b", s)
    if tm:
        hh = int(tm.group(1))
        mm = int(tm.group(2))
        time_str = f"{hh:02d}:{mm:02d}"
    else:
        tm = re.search(r"\b(\d{1,2})\s*h\b", s)
        if tm:
            hh = int(tm.group(1))
            time_str = f"{hh:02d}:00"
        else:
            tm = re.search(r"\b(\d{1,2}):(\d{2})\b", s)
            if tm:
                hh = int(tm.group(1))
                mm = int(tm.group(2))
                time_str = f"{hh:02d}:{mm:02d}"

    dt_iso = None
    if date_str and time_str:
        try:
            dt = datetime.strptime(f"{date_str} {time_str}", "%Y-%m-%d %H:%M")
            dt_iso = dt.isoformat(timespec="seconds")
        except Exception:
            dt_iso = None

    return {"date": date_str, "time": time_str, "datetime": dt_iso, "input": text}


def notify_practitioner(
    openai_ws,
    urgence: str,
    motif: str,
    call_summary: str,
    caller_number: str | None = None,
) -> dict:
    state = _get_state(openai_ws)
    # Envoyer un seul SMS par session
    if state.get("sms_sent"):
        return {"sent": False, "skipped": True, "reason": "already_sent"}

    caller = caller_number or state.get("caller_number")
    sms_body = compose_practitioner_sms(caller, urgence, motif, call_summary)

    to_number = os.getenv("PRACTITIONER_NOTIFY_TO", "+33641884946")
    to_whatsapp = os.getenv("PRACTITIONER_NOTIFY_WHATSAPP_TO", to_number)
    print("\n---" * 20, "looool")

    # Priorité WhatsApp si activé, sinon SMS si activé.
    send_result = {"sent": False, "skipped": True, "reason": "no_channel_enabled"}
    channel = None
    if os.getenv("ALLOW_WHATSAPP", "0") in {"1", "true", "True", "yes", "YES"}:
        channel = "whatsapp"
        send_result = send_whatsapp(to_whatsapp, sms_body)
    elif os.getenv("SEND_PRACTITIONER_SMS", "0") in {
        "1",
        "true",
        "True",
        "yes",
        "YES",
    } or os.getenv("ALLOW_SMS", "0") in {"1", "true", "True", "yes", "YES"}:
        # Compat: l’ancienne variable SEND_PRACTITIONER_SMS ou ALLOW_SMS active le SMS.
        channel = "sms"
        send_result = send_sms(to_number, sms_body)

    ts = datetime.now().isoformat(timespec="seconds")
    sms_file = write_sms_draft(ts, sms_body)

    log_entry = {
        "timestamp": ts,
        "caller_number": caller,
        "urgence": urgence,
        "motif": motif,
        "sms_body": sms_body,
        "call_summary": call_summary,
        "sms_to": to_number,
        "whatsapp_to": to_whatsapp,
        "sms_file": sms_file,
        "sms_send": send_result,
        "channel": channel,
    }
    append_call_log(log_entry)
    state["sms_sent"] = True
    logger.info(
        f"Notification praticienne (channel={channel}) sent={send_result.get('sent')} "
        f"reason={send_result.get('reason', '')} dest_sms={to_number} dest_whatsapp={to_whatsapp}"
    )
    return {
        "sms_body": sms_body,
        "sms_file": sms_file,
        "logged": True,
        "sms_send": send_result,
    }


async def _schedule_close_call(openai_ws) -> None:
    delay = float(os.getenv("END_CALL_DELAY_SECONDS", "1.2"))
    await asyncio.sleep(max(0.0, delay))
    # Tentative de notification/sync finale si rien n'a été envoyé
    try:
        state = _get_state(openai_ws)
        if not state.get("sms_sent"):
            record = state.get("last_patient_record") or state.get("last_note")
            if record:
                try:
                    append_patient_to_drive_doc(record)
                except Exception:
                    pass
                notify_practitioner(
                    openai_ws,
                    urgence=str(record.get("urgence", "") or state.get("urgency") or "4"),
                    motif=str(record.get("resume") or record.get("sujet") or "").strip(),
                    call_summary=str(record.get("resume") or record.get("message") or "").strip(),
                    caller_number=record.get("contact"),
                )
    except Exception:
        pass
    try:
        twilio_ws = _get_state(openai_ws).get("twilio_websocket")
        if twilio_ws is not None:
            await twilio_ws.close()
    except Exception:
        pass
    try:
        if getattr(openai_ws, "open", False):
            await openai_ws.close()
    except Exception:
        pass


async def _force_timeout_end(openai_ws, twilio_ws, seconds: float) -> None:
    """Force la fin d'appel après un délai (ex: 3 minutes)."""
    await asyncio.sleep(max(1.0, seconds))
    try:
        append_recording(openai_ws, f"call timeout reached ({seconds}s), closing")
    except Exception:
        pass
    with contextlib.suppress(Exception):
        if twilio_ws is not None:
            await twilio_ws.close()
    with contextlib.suppress(Exception):
        if getattr(openai_ws, "open", False):
            await openai_ws.close()


@app.api_route("/", methods=["GET", "POST"], response_class=HTMLResponse)
async def index_page():
    # Twilio/ngrok peuvent parfois tester la racine en POST : renvoyer 200 pour éviter les 405.
    return (
        "<html><body>"
        "<h1>Twilio Media Stream Server is running!</h1>"
        "<p>Voice webhook attendu sur <code>/incoming-call</code>.</p>"
        "</body></html>"
    )


@app.api_route("/incoming-call", methods=["GET", "POST"])
async def handle_incoming_call(request: Request):
    logger.info("Received incoming call request from: %s", request.client.host)
    response = VoiceResponse()
    host = request.url.hostname
    from_number = None
    try:
        if request.method == "POST":
            # Twilio envoie un body x-www-form-urlencoded. On parse sans dépendre de python-multipart.
            body = (await request.body()).decode("utf-8", errors="ignore")
            parsed = urllib.parse.parse_qs(body)
            from_values = parsed.get("From") or parsed.get("from") or []
            if from_values:
                from_number = from_values[0]
    except Exception:
        from_number = None
    connect = Connect()
    q = ""
    if from_number:
        q = "?from=" + urllib.parse.quote(str(from_number))
    connect.stream(url=f"wss://{host}/media-stream{q}")
    response.append(connect)
    logger.info("Successfully created the TwiML response")
    return HTMLResponse(content=str(response), media_type="application/xml")


@app.get("/drive-ping")
def drive_ping(letter: str = "X"):
    """Endpoint simple pour tester la connexion Drive/Docs (insère une lettre dans le doc du jour)."""
    return test_drive_ping(letter=letter)


@app.websocket("/media-stream")
async def handle_media_stream(websocket: WebSocket):
    print("Client connected")
    await websocket.accept()

    async with websockets.connect(
        f"wss://api.openai.com/v1/realtime?model={MODEL}",
        extra_headers={
            "Authorization": f"Bearer {OPENAI_API_KEY}",
            "OpenAI-Beta": "realtime=v1",
        },
    ) as openai_ws:
        await send_session_update(openai_ws)

        # Capture caller number from query params if provided by Twilio.
        try:
            caller = websocket.query_params.get("from")
            if caller:
                _get_state(openai_ws)["caller_number"] = caller
        except Exception:
            pass
        _get_state(openai_ws)["twilio_websocket"] = websocket
        init_recorder(openai_ws)
        # Coupe automatiquement l'appel après un délai (180 s par défaut).
        max_call_seconds = float(os.getenv("MAX_CALL_SECONDS", str(MAX_CALL_SECONDS_DEFAULT)))
        asyncio.create_task(_force_timeout_end(openai_ws, websocket, max_call_seconds))

        stream_sid = None
        latest_media_timestamp = 0
        response_start_timestamp_twilio = None
        last_assistant_item = None
        pending_tool_calls = {}

        async def receive_from_twilio():
            nonlocal stream_sid
            nonlocal \
                latest_media_timestamp, \
                response_start_timestamp_twilio, \
                last_assistant_item
            try:
                async for message in websocket.iter_text():
                    data = json.loads(message)
                    if data.get("event") == "media" and openai_ws.open:
                        latest_media_timestamp = int(data["media"]["timestamp"])
                        audio_append = {
                            "type": "input_audio_buffer.append",
                            "audio": data["media"]["payload"],
                        }
                        await openai_ws.send(json.dumps(audio_append))
                    elif data.get("event") == "start":
                        stream_sid = data["start"]["streamSid"]
                        pending_tool_calls.clear()
                        latest_media_timestamp = 0
                        response_start_timestamp_twilio = None
                        last_assistant_item = None
                    elif data.get("event") == "stop":
                        if openai_ws.open:
                            await openai_ws.close()
                        return
            except WebSocketDisconnect:
                if openai_ws.open:
                    await openai_ws.close()
            except RuntimeError:
                # Socket fermée (ex: après end_call). On sort proprement.
                try:
                    append_recording(openai_ws, "twilio websocket closed")
                except Exception:
                    pass
                try:
                    if openai_ws.open:
                        await openai_ws.close()
                except Exception:
                    pass

        async def send_to_twilio():
            nonlocal stream_sid
            nonlocal \
                latest_media_timestamp, \
                response_start_timestamp_twilio, \
                last_assistant_item
            try:
                async for openai_message in openai_ws:
                    response = json.loads(openai_message)
                    if response.get("type") in LOG_EVENT_TYPES:
                        print(response.get("type"), response)
                        # 1 + 1

                    # Log uniquement le texte utilisateur depuis les items de conversation.
                    if response.get("type") in {
                        "conversation.item.created",
                        "conversation.item.completed",
                    }:
                        _log_text_item(openai_ws, response.get("item", {}))
                        continue
                    if (
                        response.get("type")
                        == "input_audio_buffer.transcription.completed"
                    ):
                        transcript = (response.get("transcript") or "").strip()
                        if transcript:
                            append_recording(openai_ws, f"user: {transcript}")
                            _maybe_end_on_goodbye(openai_ws, transcript)
                        continue

                    if response.get("type") == "response.function_call_arguments.delta":
                        cid = response.get("call_id")
                        if cid:
                            entry = pending_tool_calls.setdefault(
                                cid, {"name": response.get("name"), "args": ""}
                            )
                            if response.get("name"):
                                entry["name"] = response["name"]
                            entry["args"] += response.get("delta", "")
                        continue

                    if response.get("type") == "response.function_call_arguments.done":
                        cid = response.get("call_id")
                        if cid:
                            entry = pending_tool_calls.pop(
                                cid, {"name": response.get("name"), "args": ""}
                            )
                            if response.get("name"):
                                entry["name"] = response["name"]
                            await dispatch_tool_output(openai_ws, entry, cid)
                        continue

                    if response.get("type") == "response.output_item.done":
                        item = response.get("item", {})
                        content = item.get("content", [])
                        texts = [
                            c.get("text") for c in content if c.get("type") == "text"
                        ]
                        for t in texts:
                            append_recording(openai_ws, f"agent: {t}")
                        continue

                    if (
                        response.get("type") == "response.audio.delta"
                        and "delta" in response
                    ):
                        # Mirror audio back to Twilio
                        audio_payload = base64.b64encode(
                            base64.b64decode(response["delta"])
                        ).decode("utf-8")
                        audio_delta = {
                            "event": "media",
                            "streamSid": stream_sid,
                            "media": {"payload": audio_payload},
                        }
                        try:
                            if websocket.application_state.name != "CONNECTED":
                                break
                            await websocket.send_json(audio_delta)
                        except Exception:
                            break

                        if response_start_timestamp_twilio is None:
                            response_start_timestamp_twilio = latest_media_timestamp
                        if response.get("item_id"):
                            last_assistant_item = response["item_id"]

                    # Ne pas couper l'interlocuteur : si le patient commence à parler,
                    # tronquer immédiatement l'audio assistant en cours et vider le buffer Twilio.
                    if response.get("type") == "input_audio_buffer.speech_started":
                        if (
                            last_assistant_item
                            and response_start_timestamp_twilio is not None
                            and stream_sid
                        ):
                            elapsed_ms = max(
                                0,
                                latest_media_timestamp
                                - response_start_timestamp_twilio,
                            )
                            truncate_event = {
                                "type": "conversation.item.truncate",
                                "item_id": last_assistant_item,
                                "content_index": 0,
                                "audio_end_ms": elapsed_ms,
                            }
                            await openai_ws.send(json.dumps(truncate_event))
                            try:
                                if websocket.application_state.name != "CONNECTED":
                                    break
                                await websocket.send_json(
                                    {"event": "clear", "streamSid": stream_sid}
                                )
                            except Exception:
                                break
                            last_assistant_item = None
                            response_start_timestamp_twilio = None
            except Exception as e:
                try:
                    append_recording(openai_ws, f"send_to_twilio error: {e}")
                except Exception:
                    pass
                print(f"Error in send_to_twilio: {e}")

        await asyncio.gather(
            receive_from_twilio(), send_to_twilio(), return_exceptions=True
        )
        try:
            append_recording(openai_ws, "call ended")
        except Exception:
            pass


async def send_initial_conversation_item(openai_ws):
    await openai_ws.send(
        json.dumps(
            {
                "type": "response.create",
                "response": {
                    "instructions": (
                        "Dis exactement : « Bonjour je suis l'agent IA assistant de Madame Blard, comment puis-je vous aider ? » "
                        "Ne rajoute rien, ne reformule pas, ne pose aucune autre question. "
                        "Si l'utilisateur parle avant la fin de cette phrase, coupe et continue la conversation normalement."
                    )
                },
            }
        )
    )


async def send_session_update(openai_ws):
    session_update = {
        "type": "session.update",
        "session": {
            "turn_detection": {"type": "server_vad"},
            "input_audio_format": "g711_ulaw",
            "output_audio_format": "g711_ulaw",
            "voice": "ballad",
            "instructions": SYSTEM_MESSAGE,
            "modalities": ["text", "audio"],
            "temperature": 0.8,
            "tools": build_tools(allow_scheduling=False),
            "tool_choice": "auto",
        },
    }
    await openai_ws.send(json.dumps(session_update))
    # Optionnel : lancer une première prise de parole de l'agent
    await send_initial_conversation_item(openai_ws)


async def dispatch_tool_output(openai_ws, entry: dict, call_id: str):
    name = entry.get("name")
    raw_args = entry.get("args", "")
    args = {}
    if raw_args:
        try:
            args = json.loads(raw_args)
        except Exception:
            args = {}

    state = _get_state(openai_ws)

    result_text = "Outil inconnu"
    speak_to_patient = False

    if name == "set_call_context":
        set_call_context(openai_ws, args.get("urgence", ""))
        # Mettre à jour dynamiquement les outils : planning uniquement si urgence 1.
        allow = _get_state(openai_ws)["allow_scheduling"]
        await openai_ws.send(
            json.dumps(
                {
                    "type": "session.update",
                    "session": {"tools": build_tools(allow_scheduling=allow)},
                }
            )
        )
        result_text = "Contexte enregistré."
        speak_to_patient = False

    elif name == "normalize_datetime":
        result_text = json.dumps(normalize_datetime(args.get("text", "")))
        speak_to_patient = False

    elif name == "notify_practitioner":
        out = notify_practitioner(
            openai_ws,
            urgence=str(args.get("urgence", "")).strip(),
            motif=str(args.get("motif", "")).strip(),
            call_summary=str(args.get("call_summary", "")).strip(),
            caller_number=(args.get("caller_number") or "").strip() or None,
        )
        result_text = json.dumps(out)
        speak_to_patient = False
    elif name == "end_call":
        result_text = (
            "Je suis désolé, je ne peux pas vous aider sur ce sujet. "
            "Je vous invite à contacter directement le cabinet. Au revoir."
        )
        speak_to_patient = True
        asyncio.create_task(_schedule_close_call(openai_ws))

    elif name == "return_availability":
        if not state.get("allow_scheduling"):
            result_text = "Aucun créneau ne peut être proposé pour cet appel."
            speak_to_patient = False
        else:
            date_arg = args.get("date") or CURRENT_DATE_STR
            slots = return_availability(date_arg)
            next_slot = select_next_slot(slots, date_arg)
            result_text = json.dumps(
                {
                    "date": date_arg,
                    "availability": slots,
                    "next": next_slot,
                    "note": "Toute heure incluse dans une plage est considérée libre pour un rendez-vous.",
                }
            )
            speak_to_patient = True

    elif name == "get_next_available":
        if not state.get("allow_scheduling"):
            result_text = json.dumps({"date": None, "next": None, "availability": []})
            speak_to_patient = False
        else:
            result_text = json.dumps(get_next_available())
            speak_to_patient = True

    elif name == "save_patient_info":
        contact = (args.get("contact") or "").strip()
        if not contact:
            result_text = "Pour que Mme Blard puisse vous recontacter, quel est votre numéro de téléphone ou votre adresse email ?"
        else:
            args["_openai_ws"] = openai_ws
            save_patient_info(args)
            # Construire et (optionnellement) envoyer un message concis à Mme Blard.
            notify_practitioner(
                openai_ws,
                urgence=str(args.get("urgence", "")).strip(),
                motif=str(args.get("resume", "")).strip(),
                call_summary=str(args.get("resume", "")).strip(),
                caller_number=None,
            )
            result_text = (
                "Merci. Je transmets vos informations à Mme Blard. "
                "Mme Blard va vous recontacter très bientôt."
            )
        speak_to_patient = True

    elif name == "save_note":
        contact = (args.get("contact") or "").strip()
        if not contact:
            result_text = "Pour transmettre votre message et permettre un rappel si besoin, quel est votre numéro de téléphone ou votre adresse email ?"
        else:
            args["_openai_ws"] = openai_ws
            save_note(args)
            # Construire un résumé plus riche si disponible.
            summary = (
                args.get("message")
                or args.get("ancien_rdv")
                or args.get("disponibilites")
                or args.get("sujet")
                or ""
            )
            notify_practitioner(
                openai_ws,
                urgence=str(state.get("urgency") or "").strip() or "4",
                motif=str(args.get("sujet") or args.get("message") or "").strip(),
                call_summary=str(summary).strip(),
                caller_number=None,
            )
            result_text = (
                "Merci. Je transmets votre message à Mme Blard. "
                "Mme Blard reviendra vers vous si besoin."
            )
        speak_to_patient = True

    elif name == "get_practice_info":
        info = get_practice_info()
        result_text = json.dumps(info)
        speak_to_patient = True

    tool_output = {
        "type": "conversation.item.create",
        "item": {
            "type": "tool_output",
            "tool_call_id": call_id,
            "content": [{"type": "output_text", "text": result_text}],
        },
    }
    await openai_ws.send(json.dumps(tool_output))

    if speak_to_patient:
        assistant_message = {
            "type": "conversation.item.create",
            "item": {
                "type": "message",
                "role": "assistant",
                "content": [{"type": "text", "text": result_text}],
            },
        }
        await openai_ws.send(json.dumps(assistant_message))
        await openai_ws.send(
            json.dumps(
                {
                    "type": "response.create",
                    "response": {
                        "instructions": "Lis exactement le dernier message assistant sans rien ajouter ni reformuler."
                    },
                }
            )
        )
    else:
        await openai_ws.send(json.dumps({"type": "response.create"}))


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=PORT)
