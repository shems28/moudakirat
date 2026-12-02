#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
================================================================================
WHATSAPP EDUGEN BOT (ARABE) — VERSION 4.6 « FIREBASE CLOUD RUN + FIRESTORE »
================================================================================
Architecture 100% Serverless (0 $/mois dans les quotas gratuits Google Cloud) :
1. PERSISTANCE CLOUD FIRESTORE (ZÉRO SQLITE / ZÉRO DISQUE) :
   - Remplace SQLite par `google-cloud-firestore` (ADC natif sur Cloud Run ou
     clé JSON Service Account).
   - Optimisation Free-Tier Firestore : le catalogue Drive est stocké en buckets
     par `(cycle_id, matiere_id)` (`drive_catalog_buckets`) avec cache mémoire
     15 min -> 1 seule lecture Firestore par matière au lieu de centaines !
   - Les fichiers clonés du client sont stockés directement dans la commande
     `orders/{order_id}` (1 seule écriture au lieu de N écritures).
2. EXÉCUTION SERVERLESS CLOUD RUN (`min-instances=0`) :
   - Suppression de la boucle `asyncio` infinie : les relances 30 min / 18 h sont
     déclenchées par **Cloud Scheduler** (3 jobs gratuits/mois) via
     `POST /cron/relances` protégé par `X-Cron-Secret`.
   - Par défaut sur Cloud Run (`USE_BACKGROUND_TASKS=false`), le webhook attend
     la fin du traitement avant de répondre `200 OK` pour éviter le gel CPU
     serverless (la déduplication atomique Firestore sur `event.id` protège
     contre tout retry Zernio).
3. FONCTIONNALITÉS CONSERVÉES (v4.5) :
   - Zernio API v1 (carte aperçu tout-en-un PDF Page 1 + titres + CTA).
   - Vision IA Gemini sur reçus Photo (JPG/PNG/WEBP) ET PDF BaridiMob/CCP.
   - Livraison par clonage de dossier Google Drive + partage Éditeur (`writer`).
   - Service Client IA appliquant les modifications demandées via Google Docs
     API (`documents.batchUpdate`), Google Drive API et `python-docx`.
================================================================================
"""

import os
import re
import io
import gc
import sys
import json
import time
import hmac
import uuid
import random
import base64
import csv
import zipfile
import xml.etree.ElementTree as ET
import hashlib
import logging
from collections import deque
import smtplib
import socket
import asyncio
import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from email.message import EmailMessage
from typing import Dict, Any, List, Optional, Tuple
import contextvars
from contextlib import asynccontextmanager, contextmanager

import httpx
from fastapi import FastAPI, Request, HTTPException, BackgroundTasks, Header, Query, Cookie
from fastapi.responses import JSONResponse, HTMLResponse, RedirectResponse, PlainTextResponse

try:
    import psycopg2
    from psycopg2 import pool as pg_pool
    from psycopg2.extras import Json as PgJson, execute_values as pg_execute_values
    PSYCOPG2_AVAILABLE = True
except ImportError:
    psycopg2 = None  # type: ignore
    pg_pool = None  # type: ignore
    PgJson = None  # type: ignore
    pg_execute_values = None  # type: ignore
    PSYCOPG2_AVAILABLE = False

try:
    from google.cloud import firestore
    from google.api_core.exceptions import AlreadyExists
    FIRESTORE_AVAILABLE = True
except ImportError:
    FIRESTORE_AVAILABLE = False
    AlreadyExists = Exception  # type: ignore

try:
    from pypdf import PdfReader, PdfWriter
    PYPDF_AVAILABLE = True
except ImportError:
    PYPDF_AVAILABLE = False

try:
    import docx as python_docx
    PYTHON_DOCX_AVAILABLE = True
except ImportError:
    PYTHON_DOCX_AVAILABLE = False

try:
    from google.oauth2 import service_account
    from googleapiclient.discovery import build
    from googleapiclient.http import MediaIoBaseDownload, MediaFileUpload
    GOOGLE_DRIVE_AVAILABLE = True
except ImportError:
    GOOGLE_DRIVE_AVAILABLE = False

try:
    from google import genai
    from google.genai import types as genai_types
    GEMINI_AVAILABLE = True
except ImportError:
    GEMINI_AVAILABLE = False


# ==============================================================================
# 1. CONFIGURATION CLOUD RUN + FIRESTORE + ZERNIO
# ==============================================================================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("WhatsAppBotCloudRunV46")

_BACKEND_LOG_RING: deque = deque(maxlen=300)

class _RingBufferLogHandler(logging.Handler):
    def emit(self, record: logging.LogRecord) -> None:
        try:
            ts = time.strftime("%H:%M:%S", time.gmtime(record.created + 3600))
            _BACKEND_LOG_RING.append(f"[{ts} DZ] {record.levelname}: {record.getMessage()}")
        except Exception:
            pass

_ring_handler = _RingBufferLogHandler()
_ring_handler.setLevel(logging.INFO)
logger.addHandler(_ring_handler)


class Config:
    # --- Zernio API v1 ---
    ZERNIO_API_KEY: str = os.getenv("ZERNIO_API_KEY", "").strip()
    ZERNIO_ACCOUNT_ID: str = os.getenv("ZERNIO_ACCOUNT_ID", "").strip()
    ZERNIO_WEBHOOK_SECRET: str = os.getenv("ZERNIO_WEBHOOK_SECRET", "").strip()
    ZERNIO_API_BASE_URL: str = os.getenv("ZERNIO_API_BASE_URL", "https://zernio.com/api/v1").strip().rstrip("/")
    ZERNIO_DIRECT_UPLOAD_MAX_BYTES: int = 4 * 1024 * 1024
    ZERNIO_MEDIA_TTL_DAYS: int = int(os.getenv("ZERNIO_MEDIA_TTL_DAYS", "6"))

    # --- Sécurité Cloud Scheduler & Cloud Run ---
    CRON_SECRET: str = os.getenv("CRON_SECRET", "").strip()
    # False par défaut sur Cloud Run (CPU throttled après réponse) ; True si --no-cpu-throttling
    USE_BACKGROUND_TASKS: bool = os.getenv("USE_BACKGROUND_TASKS", "true").strip().lower() == "true"
    ADMIN_PANEL_PASSWORD: str = os.getenv("ADMIN_PANEL_PASSWORD", "").strip()
    GITHUB_TOKEN: str = os.getenv("GITHUB_TOKEN", "").strip()
    GITHUB_REPO: str = os.getenv("GITHUB_REPO", "shems28/moudakirat").strip()
    GITHUB_BRANCH: str = os.getenv("GITHUB_BRANCH", "main").strip()
    RENDER_DEPLOY_HOOK_URL: str = os.getenv("RENDER_DEPLOY_HOOK_URL", "").strip()
    # --- Base de données Neon PostgreSQL (prioritaire si DATABASE_URL défini, zéro limite 429) ---
    DATABASE_URL: str = os.getenv("DATABASE_URL", os.getenv("NEON_DATABASE_URL", "")).strip()
    FIRESTORE_PROJECT_ID: str = os.getenv("FIRESTORE_PROJECT_ID", os.getenv("GOOGLE_CLOUD_PROJECT", "").strip())
    FIRESTORE_DATABASE: str = os.getenv("FIRESTORE_DATABASE", "(default).strip()")

    # --- Paiement BaridiMob & CCP ---
    PAYMENT_MODE: str = os.getenv("PAYMENT_MODE", "auto").strip().lower()
    ADMIN_WHATSAPP: str = os.getenv("ADMIN_WHATSAPP", "213550000000").strip()
    ADMIN_CONVERSATION_ID: str = os.getenv("ADMIN_CONVERSATION_ID", "").strip()
    ADMIN_NOTIFY_AUTO: bool = os.getenv("ADMIN_NOTIFY_AUTO", "false").strip().lower() == "true"
    CCP_RIP: str = os.getenv("CCP_RIP", "00799999002692739218").strip()
    CCP_COMPTE: str = os.getenv("CCP_COMPTE", "0026927392 Clé 18").strip()
    CCP_TITULAIRE: str = os.getenv("CCP_TITULAIRE", "Ilhem BOUCHERIT").strip()
    AI_CONFIDENCE_THRESHOLD: float = float(os.getenv("AI_CONFIDENCE_THRESHOLD", "0.85"))

    # --- Google Drive Source (EduGen_Catalogue_v4) & Dossier Destination des Clones Clients ---
    EDUGEN_V4_DEFAULT_ID: str = "1qM3BjqmeVW-AJTVzoAheDWTnziN2hA3N"
    EDUGEN_V4_FOLDER_ID: str = os.getenv("EDUGEN_V4_FOLDER_ID", "1qM3BjqmeVW-AJTVzoAheDWTnziN2hA3N").strip()
    FICHES_FINALES_FOLDER_ID: str = os.getenv("EDUGEN_V4_FOLDER_ID", "1qM3BjqmeVW-AJTVzoAheDWTnziN2hA3N").strip()
    CLIENT_CLONES_PARENT_FOLDER_ID: str = os.getenv("CLIENT_CLONES_PARENT_FOLDER_ID", "").strip()
    OCR_RUN_FOLDER_ID: str = os.getenv("OCR_RUN_FOLDER_ID", "10wQlbjF3lsZLTQ0vhoy26Wf6PvQe7KwH").strip()
    INDEX_WORKERS: int = int(os.getenv("INDEX_WORKERS", "3"))
    CLONE_WORKERS: int = int(os.getenv("CLONE_WORKERS", "5"))
    TRUNCATE_PREVIEW_TO_PAGE_1: bool = True
    MAX_FREE_SAMPLES_PER_USER: int = int(os.getenv("MAX_FREE_SAMPLES_PER_USER", "3"))

    # --- Grille Tarifaire par Cycle (DZD) ---
    LYCEE_YEAR_DZD: int = int(os.getenv("LYCEE_YEAR_DZD", "2000"))
    LYCEE_UNIT_DZD: int = int(os.getenv("LYCEE_UNIT_DZD", "1000"))
    LYCEE_SEQ_DZD: int = int(os.getenv("LYCEE_SEQ_DZD", "500"))
    LYCEE_MEGAPACK_DZD: int = int(os.getenv("LYCEE_MEGAPACK_DZD", "4800"))
    LYCEE_MEGAPACK_VIP_DZD: int = int(os.getenv("LYCEE_MEGAPACK_VIP_DZD", "6800"))

    COLLEGE_YEAR_DZD: int = int(os.getenv("COLLEGE_YEAR_DZD", "1500"))
    COLLEGE_UNIT_DZD: int = int(os.getenv("COLLEGE_UNIT_DZD", "800"))
    COLLEGE_SEQ_DZD: int = int(os.getenv("COLLEGE_SEQ_DZD", "500"))
    COLLEGE_MEGAPACK_DZD: int = int(os.getenv("COLLEGE_MEGAPACK_DZD", "5400"))
    COLLEGE_MEGAPACK_VIP_DZD: int = int(os.getenv("COLLEGE_MEGAPACK_VIP_DZD", "7400"))

    PRIMAIRE_YEAR_DZD: int = int(os.getenv("PRIMAIRE_YEAR_DZD", "1200"))
    PRIMAIRE_UNIT_DZD: int = int(os.getenv("PRIMAIRE_UNIT_DZD", "600"))
    PRIMAIRE_SEQ_DZD: int = int(os.getenv("PRIMAIRE_SEQ_DZD", "400"))
    PRIMAIRE_GEN_ALL_MATIERES_YEAR_DZD: int = int(os.getenv("PRIMAIRE_GEN_ALL_MATIERES_YEAR_DZD", "3000"))
    PRIMAIRE_GEN_ALL_MATIERES_UNIT_DZD: int = int(os.getenv("PRIMAIRE_GEN_ALL_MATIERES_UNIT_DZD", "1500"))
    PRIMAIRE_SPEC_FR_4AP_5AP_DZD: int = int(os.getenv("PRIMAIRE_SPEC_FR_4AP_5AP_DZD", "2000"))
    PRIMAIRE_SPEC_BER_4AP_5AP_DZD: int = int(os.getenv("PRIMAIRE_SPEC_BER_4AP_5AP_DZD", "2000"))
    PRIMAIRE_SPEC_EN_3AP_5AP_DZD: int = int(os.getenv("PRIMAIRE_SPEC_EN_3AP_5AP_DZD", "2800"))
    PRIMAIRE_SPEC_EPS_1AP_5AP_DZD: int = int(os.getenv("PRIMAIRE_SPEC_EPS_1AP_5AP_DZD", "3500"))

    ADDON_YEAR_DZD: int = int(os.getenv("ADDON_YEAR_DZD", "500"))
    ADAPTEE_SURCHARGE_DZD: int = int(os.getenv("ADAPTEE_SURCHARGE_DZD", "500"))
    ADDON_UNIT_SEQ_DZD: int = int(os.getenv("ADDON_UNIT_SEQ_DZD", "250"))
    ADDON_ALL_MATIERES_DZD: int = int(os.getenv("ADDON_ALL_MATIERES_DZD", "800"))
    ADDON_STANDALONE_DZD: int = int(os.getenv("ADDON_STANDALONE_DZD", "800"))

    # --- Relance 2 étapes & Remises ---
    MULTI_PACK_DISCOUNT_PCT: int = int(os.getenv("MULTI_PACK_DISCOUNT_PCT", "15"))
    RELANCE_STAGE_1_MINUTES: int = int(os.getenv("RELANCE_STAGE_1_MINUTES", "120"))   # Wave 1: 2h (Rule 03/05)
    RELANCE_STAGE_2_MINUTES: int = int(os.getenv("RELANCE_STAGE_2_MINUTES", "960"))   # Wave 2: 16h / 20:30 DZ (Rule 03/05)
    PERSONAL_CONTACT_DENYLIST: str = os.getenv("PERSONAL_CONTACT_DENYLIST", "").strip()
    SOCIAL_PROOF_FOLDER_ID: str = os.getenv("SOCIAL_PROOF_FOLDER_ID", "").strip()
    RELANCE_FLASH_DISCOUNT_PCT: int = int(os.getenv("RELANCE_FLASH_DISCOUNT_PCT", "10"))

    # --- Google Credentials & IA (Chaîne gratuite : GroqCloud -> OpenRouter -> Gemini) ---
    GOOGLE_SERVICE_ACCOUNT_JSON: str = os.getenv("GOOGLE_SERVICE_ACCOUNT_JSON", "").strip()
    GROQ_API_KEY: str = (os.getenv("GROQ_API_KEY") or os.getenv("GROQ_KEY") or "").strip().strip('"').strip("'")
    GROQ_MODEL: str = (os.getenv("GROQ_MODEL") or "llama-3.3-70b-versatile").strip()
    GROQ_WHISPER_MODEL: str = (os.getenv("GROQ_WHISPER_MODEL") or "whisper-large-v3-turbo").strip()
    OPENROUTER_API_KEY: str = (os.getenv("OPENROUTER_API_KEY") or os.getenv("OPENROUTER_KEY") or "").strip().strip('"').strip("'")
    OPENROUTER_MODEL: str = (os.getenv("OPENROUTER_MODEL") or "openrouter/free").strip()
    GEMINI_API_KEY: str = os.getenv("GEMINI_API_KEY", "").strip()
    GEMINI_MODEL: str = os.getenv("GEMINI_MODEL", "gemini-2.5-flash").strip()
    GEMINI_FALLBACK_MODELS: List[str] = [
        os.getenv("GEMINI_MODEL", "gemini-2.5-flash").strip(),
        "gemini-2.5-flash-lite",
        "gemini-2.0-flash",
    ]

    # --- Email SMTP & Livraison ZIP ---
    SMTP_HOST: str = os.getenv("SMTP_HOST", "smtp.gmail.com").strip()
    SMTP_PORT: int = int(os.getenv("SMTP_PORT", "465"))
    SMTP_USER: str = os.getenv("SMTP_USER", "").strip()
    SMTP_PASSWORD: str = os.getenv("SMTP_PASSWORD", "").strip()
    SMTP_FROM: str = os.getenv("SMTP_FROM", "").strip()
    EMAIL_MAX_ZIP_MB: float = float(os.getenv("EMAIL_MAX_ZIP_MB", "19.9"))
    RESEND_API_KEY: str = os.getenv("RESEND_API_KEY", "").strip()
    BREVO_API_KEY: str = os.getenv("BREVO_API_KEY", "").strip()
    EMAIL_PART_MAX_MB: float = float(os.getenv("EMAIL_PART_MAX_MB", "19.9"))
    CEREBRAS_API_KEY: str = os.getenv("CEREBRAS_API_KEY", "").strip()
    MISTRAL_API_KEY: str = os.getenv("MISTRAL_API_KEY", "").strip()
    SENDER_NAME: str = os.getenv("SENDER_NAME", "حقيبة الأستاذ الجزائرية - مذكرات بيداغوجية").strip()


# ==============================================================================
# 2. CATALOGUE PÉDAGOGIQUE, PÔLES & TARIFICATION
# ==============================================================================
CYCLES = {
    "cycle_primaire": "الطور الابتدائي",
    "cycle_moyen": "الطور المتوسط",
    "cycle_lycee": "الطور الثانوي",
}

DRIVE_CYCLE_FOLDER_MAP = {
    "01 - Cycle Primaire (AP)": "cycle_primaire",
    "02 - Cycle Moyen (AM)": "cycle_moyen",
    "03 - Cycle Secondaire (AS)": "cycle_lycee",
}

PRIMAIRE_GENERALISTE_MATIERES_BY_LEVEL: Dict[str, List[str]] = {
    "1AP": ["mat_arabe", "mat_maths", "mat_est", "mat_islamiya", "mat_civique", "mat_arts", "mat_musique"],
    "2AP": ["mat_arabe", "mat_maths", "mat_est", "mat_islamiya", "mat_civique", "mat_arts", "mat_musique"],
    "3AP": ["mat_arabe", "mat_maths", "mat_histgeo", "mat_est", "mat_islamiya", "mat_civique", "mat_arts", "mat_musique"],
    "4AP": ["mat_arabe", "mat_maths", "mat_histgeo", "mat_est", "mat_islamiya", "mat_civique", "mat_arts", "mat_musique"],
    "5AP": ["mat_arabe", "mat_maths", "mat_histgeo", "mat_est", "mat_islamiya", "mat_civique", "mat_arts", "mat_musique"],
}

PRIMAIRE_SPECIALISTE_MATIERES = ["mat_francais", "mat_anglais", "mat_eps", "mat_amazigh"]

LYCEE_POLES: Dict[str, List[str]] = {
    "pole_lycee_sc": ["mat_maths", "mat_physique", "mat_snv", "mat_tech_genie", "mat_info"],
    "pole_lycee_lit": ["mat_arabe", "mat_philo", "mat_histgeo", "mat_islamiya", "mat_gestion_eco_droit", "mat_eps", "mat_arts", "mat_musique"],
    "pole_lycee_lang": ["mat_francais", "mat_anglais", "mat_espagnol", "mat_allemand", "mat_italien", "mat_amazigh"],
}

MOYEN_POLES: Dict[str, List[str]] = {
    "pole_moyen_fond": ["mat_arabe", "mat_maths", "mat_physique", "mat_snv", "mat_histgeo", "mat_islamiya", "mat_civique"],
    "pole_moyen_lang_spe": ["mat_francais", "mat_anglais", "mat_amazigh", "mat_info", "mat_eps", "mat_arts", "mat_musique"],
}

PRICING_BY_CYCLE: Dict[str, Dict[str, int]] = {
    "cycle_lycee": {
        "type_annee": Config.LYCEE_YEAR_DZD, "type_unite": Config.LYCEE_UNIT_DZD, "type_sequence": Config.LYCEE_SEQ_DZD,
        "type_megapack": Config.LYCEE_MEGAPACK_DZD, "type_megapack_vip": Config.LYCEE_MEGAPACK_VIP_DZD,
        "addon_year": Config.ADDON_YEAR_DZD, "addon_unit": Config.ADDON_UNIT_SEQ_DZD,
        "addon_multi": Config.ADDON_ALL_MATIERES_DZD, "addon_standalone": Config.ADDON_STANDALONE_DZD,
    },
    "cycle_moyen": {
        "type_annee": Config.COLLEGE_YEAR_DZD, "type_unite": Config.COLLEGE_UNIT_DZD, "type_sequence": Config.COLLEGE_SEQ_DZD,
        "type_megapack": Config.COLLEGE_MEGAPACK_DZD, "type_megapack_vip": Config.COLLEGE_MEGAPACK_VIP_DZD,
        "addon_year": Config.ADDON_YEAR_DZD, "addon_unit": Config.ADDON_UNIT_SEQ_DZD,
        "addon_multi": Config.ADDON_ALL_MATIERES_DZD, "addon_standalone": Config.ADDON_STANDALONE_DZD,
    },
    "cycle_primaire": {
        "type_annee": Config.PRIMAIRE_YEAR_DZD, "type_unite": Config.PRIMAIRE_UNIT_DZD, "type_sequence": Config.PRIMAIRE_SEQ_DZD,
        "type_gen_all_matieres_year": Config.PRIMAIRE_GEN_ALL_MATIERES_YEAR_DZD,
        "type_gen_all_matieres_unit": Config.PRIMAIRE_GEN_ALL_MATIERES_UNIT_DZD,
        "addon_year": Config.ADDON_YEAR_DZD, "addon_unit": Config.ADDON_UNIT_SEQ_DZD,
        "addon_multi": Config.ADDON_ALL_MATIERES_DZD, "addon_standalone": Config.ADDON_STANDALONE_DZD,
    },
}

SUPPLEMENTS_CATALOG: Dict[str, Dict[str, Any]] = {
    "supp_examens_distrib": {
        "id": "supp_examens_distrib",
        "title": "الفروض والاختبارات + التدرجات السنوية",
        "short_btn": "اختبارات وتدرجات",
        "resource_codes": ["00", "01"],
        "desc": "التدرجات السنوية الرسمية + الفروض والاختبارات الفصلية (T1-T2-T3) مع التصحيح",
    },
    "supp_td_tp_integration": {
        "id": "supp_td_tp_integration",
        "title": "الأعمال الموجهة (TD/TP) + وضعيات الإدماج والمعالجة",
        "short_btn": "TD/TP + إدماج",
        "resource_codes": ["03", "04"],
        "desc": "حصص TD/TP + وضعيات الإدماج + حصص المعالجة البيداغوجية وشبكات التشخيص",
    },
    "supp_videos_pptx": {
        "id": "supp_videos_pptx",
        "title": "العروض التقديمية (PowerPoint) + الفيديوهات والصوتيات",
        "short_btn": "PowerPoint وفيديو",
        "resource_codes": ["05", "06"],
        "desc": "عروض PPTX جاهزة للعرض في القسم + Flashcards + الصوتيات والفيديوهات",
    },
}

SUBJECT_METADATA: Dict[str, Dict[str, Any]] = {
    "mat_all_ap": {"title": "جميع مواد القسم", "drive_names": [], "cycles": ["cycle_primaire"], "primaire_levels": 5},
    "mat_arabe": {"title": "اللغة العربية وآدابها", "drive_names": ["Langue arabe", "arabe"], "cycles": ["cycle_primaire", "cycle_moyen", "cycle_lycee"], "primaire_levels": 5},
    "mat_francais": {"title": "اللغة الفرنسية (Français)", "drive_names": ["Langue française"], "cycles": ["cycle_primaire", "cycle_moyen", "cycle_lycee"], "primaire_levels": 2},
    "mat_anglais": {"title": "اللغة الإنجليزية (English)", "drive_names": ["Langue anglais Corrigé", "Langue anglaise"], "cycles": ["cycle_primaire", "cycle_moyen", "cycle_lycee"], "primaire_levels": 3},
    "mat_maths": {"title": "الرياضيات (Mathématiques)", "drive_names": ["Mathématiques"], "cycles": ["cycle_primaire", "cycle_moyen", "cycle_lycee"], "primaire_levels": 5},
    "mat_physique": {"title": "العلوم الفيزيائية والتكنولوجيا", "drive_names": ["Sciences physiques", "Sciences physiques et technologie"], "cycles": ["cycle_moyen", "cycle_lycee"], "primaire_levels": 0},
    "mat_snv": {"title": "علوم الطبيعة والحياة (SVT)", "drive_names": ["Sciences de la Nature et de la Vie (SVT)", "Sciences de la nature et de la vie (SVT)"], "cycles": ["cycle_moyen", "cycle_lycee"], "primaire_levels": 0},
    "mat_est": {"title": "التربية العلمية والتكنولوجية", "drive_names": ["Éducation scientifique et technologique"], "cycles": ["cycle_primaire"], "primaire_levels": 5},
    "mat_histgeo": {"title": "التاريخ والجغرافيا", "drive_names": ["Histoire-Géographie", "Histoire et Géographie"], "cycles": ["cycle_primaire", "cycle_moyen", "cycle_lycee"], "primaire_levels": 3},
    "mat_islamiya": {"title": "التربية / العلوم الإسلامية", "drive_names": ["Éducation islamique", "Sciences islamiques"], "cycles": ["cycle_primaire", "cycle_moyen", "cycle_lycee"], "primaire_levels": 5},
    "mat_civique": {"title": "التربية المدنية", "drive_names": ["Éducation civique"], "cycles": ["cycle_primaire", "cycle_moyen"], "primaire_levels": 5},
    "mat_amazigh": {"title": "اللغة الأمازيغية (Tamaziɣt)", "drive_names": ["Langue amazighe"], "cycles": ["cycle_primaire", "cycle_moyen", "cycle_lycee"], "primaire_levels": 2},
    "mat_eps": {"title": "التربية البدنية والرياضية (EPS)", "drive_names": ["Éducation physique et sportive (EPS)"], "cycles": ["cycle_primaire", "cycle_moyen", "cycle_lycee"], "primaire_levels": 5},
    "mat_arts": {"title": "التربية الفنية التشكيلية", "drive_names": ["Éducation artistique (Arts plastiques)"], "cycles": ["cycle_primaire", "cycle_moyen", "cycle_lycee"], "primaire_levels": 5},
    "mat_musique": {"title": "التربية الموسيقية", "drive_names": ["Éducation musicale"], "cycles": ["cycle_primaire", "cycle_moyen", "cycle_lycee"], "primaire_levels": 5},
    "mat_info": {"title": "الإعلام الآلي (Informatique)", "drive_names": ["Informatique"], "cycles": ["cycle_moyen", "cycle_lycee"], "primaire_levels": 0},
    "mat_philo": {"title": "الفلسفة (Philosophie)", "drive_names": ["Philosophie", "Philosophie, Droit et Économie"], "cycles": ["cycle_lycee"], "primaire_levels": 0},
    "mat_espagnol": {"title": "اللغة الإسبانية (Español)", "drive_names": ["Langue espagnole"], "cycles": ["cycle_lycee"], "primaire_levels": 0},
    "mat_allemand": {"title": "اللغة الألمانية (Deutsch)", "drive_names": ["Langue allemande"], "cycles": ["cycle_lycee"], "primaire_levels": 0},
    "mat_italien": {"title": "اللغة الإيطالية (Italiano)", "drive_names": ["Langue italienne"], "cycles": ["cycle_lycee"], "primaire_levels": 0},
    "mat_tech_genie": {
        "title": "التكنولوجيا والهندسة",
        "drive_names": ["Technologie", "Génie mécanique", "Génie civil", "Génie électrique", "Génie des procédés"],
        "cycles": ["cycle_lycee"], "primaire_levels": 0,
    },
    "mat_gestion_eco_droit": {
        "title": "التسيير المحاسبي، الاقتصاد والقانون",
        "drive_names": ["Comptabilité et gestion financière", "Économie et Management", "Droit"],
        "cycles": ["cycle_lycee"], "primaire_levels": 0,
    },
}

ANNEES_PAR_CYCLE = {
    "cycle_primaire": [
        {"id": f"an_{i}ap", "level_code": f"{i}AP", "title": f"السنة {i} ابتدائي ({i}AP)", "description": f"كل المواد ({Config.PRIMAIRE_GEN_ALL_MATIERES_YEAR_DZD} دج) أو مادة ({Config.PRIMAIRE_YEAR_DZD} دج)"}
        for i in range(1, 6)
    ] + [{"id": "an_megapack_ap", "level_code": "ALL_AP", "title": "الحقيبة الشاملة للابتدائي", "description": "جميع المستويات بتخفيض خاص"}],
    "cycle_moyen": [
        {"id": f"an_{i}am", "level_code": f"{i}AM", "title": f"السنة {i} متوسط ({i}AM)", "description": f"السنة {Config.COLLEGE_YEAR_DZD} دج | الوحدة {Config.COLLEGE_UNIT_DZD} دج"}
        for i in range(1, 5)
    ] + [{"id": "an_megapack_am", "level_code": "ALL_AM", "title": f"شامل 1AM-4AM ({Config.COLLEGE_MEGAPACK_DZD} دج)", "description": "السنوات الأربع كاملة"}],
    "cycle_lycee": [
        {"id": f"an_{i}as", "level_code": f"{i}AS", "title": f"السنة {i} ثانوي ({i}AS)", "description": f"السنة {Config.LYCEE_YEAR_DZD} دج (كل الشعب) | الوحدة {Config.LYCEE_UNIT_DZD} دج"}
        for i in range(1, 4)
    ] + [{"id": "an_megapack_as", "level_code": "ALL_AS", "title": f"شامل 1AS-3AS ({Config.LYCEE_MEGAPACK_DZD} دج)", "description": "السنوات الثلاث كاملة لجميع الشعب"}],
}


def get_annees_for_primaire_specialiste(matiere_id: str) -> List[Dict[str, str]]:
    if matiere_id in ("mat_francais", "mat_amazigh"):
        p_mp = Config.PRIMAIRE_SPEC_FR_4AP_5AP_DZD if matiere_id == "mat_francais" else Config.PRIMAIRE_SPEC_BER_4AP_5AP_DZD
        return [
            {"id": "an_4ap", "level_code": "4AP", "title": "السنة 4 ابتدائي (4AP)", "description": f"السنة {Config.PRIMAIRE_YEAR_DZD} دج | الوحدة {Config.PRIMAIRE_UNIT_DZD} دج"},
            {"id": "an_5ap", "level_code": "5AP", "title": "السنة 5 ابتدائي (5AP)", "description": f"السنة {Config.PRIMAIRE_YEAR_DZD} دج | الوحدة {Config.PRIMAIRE_UNIT_DZD} دج"},
            {"id": "an_megapack_ap", "level_code": "ALL_AP", "title": f"باقة 4AP+5AP ({p_mp} دج)", "description": "المستويان 4AP + 5AP كاملان"},
        ]
    if matiere_id == "mat_anglais":
        return [
            {"id": f"an_{i}ap", "level_code": f"{i}AP", "title": f"السنة {i} ابتدائي ({i}AP)", "description": f"السنة {Config.PRIMAIRE_YEAR_DZD} دج | الوحدة {Config.PRIMAIRE_UNIT_DZD} دج"}
            for i in (3, 4, 5)
        ] + [{"id": "an_megapack_ap", "level_code": "ALL_AP", "title": f"باقة 3AP-5AP ({Config.PRIMAIRE_SPEC_EN_3AP_5AP_DZD} دج)", "description": "المستويات الثلاثة كاملة"}]
    return list(ANNEES_PAR_CYCLE["cycle_primaire"][:5]) + [
        {"id": "an_megapack_ap", "level_code": "ALL_AP", "title": f"باقة 1AP-5AP ({Config.PRIMAIRE_SPEC_EPS_1AP_5AP_DZD} دج)", "description": "المستويات الخمسة كاملة"}
    ]


def get_base_price_for_selection(cycle_id: str, matiere_id: str, annee_id: str, type_id: str) -> int:
    if type_id == "type_gen_all_matieres_year":
        return Config.PRIMAIRE_GEN_ALL_MATIERES_YEAR_DZD
    if type_id == "type_gen_all_matieres_unit":
        return Config.PRIMAIRE_GEN_ALL_MATIERES_UNIT_DZD
    if cycle_id == "cycle_primaire" and type_id in ("type_megapack", "type_megapack_vip"):
        mp_map = {
            "mat_francais": Config.PRIMAIRE_SPEC_FR_4AP_5AP_DZD,
            "mat_amazigh": Config.PRIMAIRE_SPEC_BER_4AP_5AP_DZD,
            "mat_anglais": Config.PRIMAIRE_SPEC_EN_3AP_5AP_DZD,
            "mat_eps": Config.PRIMAIRE_SPEC_EPS_1AP_5AP_DZD,
        }
        base_mp = mp_map.get(matiere_id, Config.PRIMAIRE_GEN_ALL_MATIERES_YEAR_DZD)
        return base_mp + (2 * Config.ADDON_ALL_MATIERES_DZD) if type_id == "type_megapack_vip" else base_mp
    cycle_prices = PRICING_BY_CYCLE.get(cycle_id, PRICING_BY_CYCLE["cycle_moyen"])
    return cycle_prices.get(type_id, cycle_prices["type_annee"])


def get_addon_unit_price(cycle_id: str, matiere_id: str, type_id: str) -> int:
    if matiere_id == "mat_all_ap" or type_id in ("type_gen_all_matieres_year", "type_gen_all_matieres_unit", "type_megapack"):
        return Config.ADDON_ALL_MATIERES_DZD
    if type_id == "type_annee":
        return Config.ADDON_YEAR_DZD
    if type_id in ("type_unite", "type_sequence"):
        return Config.ADDON_UNIT_SEQ_DZD
    return Config.ADDON_STANDALONE_DZD


# ==============================================================================
# 3. BASE DE DONNÉES CLOUD FIRESTORE (OPTIMISÉE FREE TIER)
# ==============================================================================
def _load_service_account_creds(scopes: Optional[List[str]] = None):
    raw_cfg = Config.GOOGLE_SERVICE_ACCOUNT_JSON.strip()
    if not raw_cfg or not GOOGLE_DRIVE_AVAILABLE:
        return None
    try:
        if raw_cfg.startswith("{"):
            return service_account.Credentials.from_service_account_info(json.loads(raw_cfg), scopes=scopes)
        if os.path.exists(raw_cfg):
            return service_account.Credentials.from_service_account_file(raw_cfg, scopes=scopes)
    except Exception as e:
        logger.error(f"Erreur chargement Service Account JSON: {e}")
    return None




# ==============================================================================
# 3B. CONFIGURATION DYNAMIQUE DU PANEL ADMIN (FIRESTORE LIVE, SANS REDÉPLOIEMENT)
# ==============================================================================
DEFAULT_WELCOME_MESSAGE = (
    "مرحباً! أنا مساعد *الأستاذة إلهام بوشريط*.\n"
    "لأي مستوى دراسي تبحث عن المذكرات أو الاختبارات؟"
)

# Équipe pédagogique collaboratrice (Femmes en langues, Hommes en sciences, Amazigh berbère)
DEFAULT_SUBJECT_TEACHERS: Dict[str, Dict[str, str]] = {
    "mat_arabe": {"gender": "F", "name_ar": "الأستاذة سميرة بن عمر", "name_fr": "Mme Samira Benamar", "role": "أستاذة اللغة العربية وآدابها"},
    "mat_francais": {"gender": "F", "name_ar": "الأستاذة نسرين بوعلام", "name_fr": "Mme Nesrine Boualem", "role": "أستاذة اللغة الفرنسية"},
    "mat_anglais": {"gender": "F", "name_ar": "الأستاذة إلهام بوشريط", "name_fr": "Madame Ilhem BOUCHERIT", "role": "أستاذة اللغة الإنجليزية ومنسّقة المشروع"},
    "mat_amazigh": {"gender": "F", "name_ar": "الأستاذة تينهينان آيت قاسي", "name_fr": "Mme Tinhinane Ait Kaci", "role": "أستاذة اللغة الأمازيغية (Tamaziɣt)"},
    "mat_espagnol": {"gender": "F", "name_ar": "الأستاذة لينا منصوري", "name_fr": "Mme Lina Mansouri", "role": "أستاذة اللغة الإسبانية"},
    "mat_allemand": {"gender": "F", "name_ar": "الأستاذة ياسمين خالدي", "name_fr": "Mme Yasmine Khaldi", "role": "أستاذة اللغة الألمانية"},
    "mat_italien": {"gender": "F", "name_ar": "الأستاذة أمينة زروقي", "name_fr": "Mme Amina Zerrouki", "role": "أستاذة اللغة الإيطالية"},
    "mat_maths": {"gender": "M", "name_ar": "الأستاذ كريم بن علي", "name_fr": "M. Karim Benali", "role": "أستاذ الرياضيات"},
    "mat_physique": {"gender": "M", "name_ar": "الأستاذ رضا حماني", "name_fr": "M. Reda Hamani", "role": "أستاذ العلوم الفيزيائية والتكنولوجيا"},
    "mat_snv": {"gender": "M", "name_ar": "الأستاذ يوسف قاسمي", "name_fr": "M. Youcef Kacemi", "role": "أستاذ علوم الطبيعة والحياة (SVT)"},
    "mat_est": {"gender": "M", "name_ar": "الأستاذ نبيل ساحلي", "name_fr": "M. Nabil Sahli", "role": "أستاذ التربية العلمية والتكنولوجية"},
    "mat_info": {"gender": "M", "name_ar": "الأستاذ أمين بوضياف", "name_fr": "M. Amine Boudiaf", "role": "أستاذ الإعلام الآلي"},
    "mat_tech_genie": {"gender": "M", "name_ar": "الأستاذ سفيان مزياني", "name_fr": "M. Sofiane Meziani", "role": "أستاذ التكنولوجيا والهندسة"},
    "mat_gestion_eco_droit": {"gender": "M", "name_ar": "الأستاذ وليد بلقاسم", "name_fr": "M. Walid Belkacem", "role": "أستاذ التسيير المحاسبي والاقتصاد والقانون"},
    "mat_ap_1ap": {"gender": "F", "name_ar": "الأستاذة فاطمة الزهراء بن سعيد", "name_fr": "Mme Fatima Zohra Bensaid", "role": "أستاذة السنة الأولى ابتدائي (1AP) — جميع المواد"},
    "mat_ap_2ap": {"gender": "F", "name_ar": "الأستاذة إيمان قداش", "name_fr": "Mme Imene Kaddache", "role": "أستاذة السنة الثانية ابتدائي (2AP) — جميع المواد"},
    "mat_ap_3ap": {"gender": "F", "name_ar": "الأستاذة خديجة مرسلي", "name_fr": "Mme Khadidja Morsli", "role": "أستاذة السنة الثالثة ابتدائي (3AP) — جميع المواد"},
    "mat_ap_4ap": {"gender": "F", "name_ar": "الأستاذة حياة بوعزيز", "name_fr": "Mme Hayet Bouaziz", "role": "أستاذة السنة الرابعة ابتدائي (4AP) — جميع المواد"},
    "mat_ap_5ap": {"gender": "F", "name_ar": "الأستاذة نوال دريسي", "name_fr": "Mme Nawel Drissi", "role": "أستاذة السنة الخامسة ابتدائي (5AP) — جميع المواد"},
    "mat_histgeo": {"gender": "F", "name_ar": "الأستاذة مريم شريف", "name_fr": "Mme Meriem Cherif", "role": "أستاذة التاريخ والجغرافيا"},
    "mat_islamiya": {"gender": "M", "name_ar": "الأستاذ عبد الرحمن طالبي", "name_fr": "M. Abderrahmane Talebi", "role": "أستاذ العلوم الإسلامية"},
    "mat_civique": {"gender": "F", "name_ar": "الأستاذة سارة براهيمي", "name_fr": "Mme Sara Brahimi", "role": "أستاذة التربية المدنية"},
    "mat_philo": {"gender": "M", "name_ar": "الأستاذ عادل بوزيد", "name_fr": "M. Adel Bouzid", "role": "أستاذ الفلسفة"},
    "mat_eps": {"gender": "M", "name_ar": "الأستاذ طارق معمري", "name_fr": "M. Tarek Maamri", "role": "أستاذ التربية البدنية والرياضية"},
    "mat_arts": {"gender": "F", "name_ar": "الأستاذة رانيا حداد", "name_fr": "Mme Rania Haddad", "role": "أستاذة التربية الفنية التشكيلية"},
    "mat_musique": {"gender": "F", "name_ar": "الأستاذة كوثر عيساوي", "name_fr": "Mme Kaouther Aissaoui", "role": "أستاذة التربية الموسيقية"},
}

DEFAULT_TRIGGER_KEYWORDS = [
    "مذكرات", "مذكرة", "تحضير", "حقيبة", "عينة", "عيّنة", "السعر", "سعر", "بكم", "شحال",
    "ابتدائي", "متوسط", "ثانوي", "بكالوريا", "شهادة", "فروض", "اختبارات", "توزيع", "مخطط",
    "moudakirat", "moudakirats", "fiche", "fiches", "pack", "prix", "tarif", "menu", "start",
    "primaire", "moyen", "secondaire", "lycee", "lycée", "cem", "1ap", "2ap", "3ap", "4ap", "5ap",
    "1am", "2am", "3am", "4am", "1as", "2as", "3as", "edugen", "عرض", "إعلان", "اعلان", "مهتم", "مهتمة",
]



SERVER_STARTED_AT: float = time.time()
LAST_PING_AT: float = 0.0
LAST_CRON_AT: float = 0.0

DEFAULT_FAQ_RULES: List[Dict[str, Any]] = [
    {
        "id": "faq_word",
        "keywords": ["word", "docx", "تعديل", "قابل للتعديل", "وورد", "modifiable"],
        "reply": "نعم أستاذ(ة)! جميع المذكرات تُسلّم في مجلد *Google Drive* خاص بك بصيغة *Word (.docx)* قابلة للتعديل 100 % (تغيير اسم الأستاذ، المؤسسة، التاريخ، أو تعديل التمارين بكل حرية).",
    },
    {
        "id": "faq_paiement",
        "keywords": ["baridimob", "ccp", "بريدي", "الدفع", "كيفاش نخلص", "طريقة الدفع", "paiement"],
        "reply": "الدفع سهل وسريع عبر *BaridiMob* أو *CCP البريد الجزائري*. بعد اختيار الباقة ومعاينة العينة المجانية، تصلك معلومات الحساب وتصلك حقيبتك فور إرسال صورة أو PDF الوصل.",
    },
    {
        "id": "faq_livraison",
        "keywords": ["كيفاش توصل", "التسليم", "livraison", "drive", "درايف", "ايميل", "gmail"],
        "reply": "التسليم فوري وآلي خلال ثوانٍ بعد تأكيد الوصل: ننشئ لك *نسخة خاصة من المجلد على Google Drive* مربوطة ببريدك *Gmail* بصلاحية المحرر (تبقى معك مدى الحياة).",
    },
    {
        "id": "faq_sav",
        "keywords": ["ضمان", "مشكلة", "مساعدة", "garantie", "sav", "تحديث"],
        "reply": "لديك خدمة ما بعد البيع (SAV) مجانية بعد الشراء: يمكنك طلب أي تعديل أو إعادة إرسال رابط مجلدك في أي وقت بكتابة *« خدمة العملاء »* أو طلب التحدث مباشرة مع *Madame Ilhem BOUCHERIT*.",
    },
]


def match_instant_faq(text_body: str, cfg: Dict[str, Any]) -> Optional[str]:
    t = (text_body or "").strip().lower()
    if not t or len(t) > 180:
        return None
    rules = cfg.get("faq_rules") if isinstance(cfg.get("faq_rules"), list) else DEFAULT_FAQ_RULES
    for r in rules:
        kws = r.get("keywords") or []
        if isinstance(kws, str):
            kws = [x.strip() for x in kws.split(",") if x.strip()]
        if any(str(k).strip().lower() in t for k in kws if str(k).strip()):
            rep = str(r.get("reply") or "").strip()
            if rep:
                return rep
    return None


# ==============================================================================
# 3C. MOTEUR MOUDAKIRATS v3.1 SANS-API (QC HR01-HR12, BLOOM, ANTI-IA, AUTO-REPAIR, MEN 2026-2027, OCR_RUN)
# ==============================================================================
USABLE_PAGE_WIDTH_DXA = 11189  # A4 (11906) - 2 * 0.25" (360) = 11186..11189 dxa
INNER_COL1_WIDTH_DXA = 8712

AI_JARGON_REPLACEMENTS_EN = {
    r"\bdelve into\b": "explore", r"\bdelves into\b": "explores", r"\btapestry\b": "variety",
    r"\btestament to\b": "proof of", r"\bunlocking potential\b": "developing skills",
    r"\bsynergistic\b": "cooperative", r"\bparadigm\b": "model", r"\bholistic\b": "complete",
    r"\bmultifaceted\b": "varied", r"\butilize\b": "use", r"\butilizing\b": "using",
    r"\bleverage\b": "use", r"\bspearhead\b": "lead", r"\bpivotal\b": "key",
    r"\bseamless\b": "smooth", r"\bseamlessly\b": "smoothly", r"\bfoster\b": "encourage",
    r"\bunderscore\b": "highlight",
}
AI_JARGON_REPLACEMENTS_AR = {
    r"الغوص في أعماق": "دراسة وتحليل", r"نسيج متعدد الأوجه": "تنوع واسع",
    r"إطلاق العنان": "تنمية وتطوير", r"حجر الزاوية": "ركيزة أساسية",
    r"رسم ملامح": "تحديد", r"في نهاية المطاف": "في الختام",
    r"مما لا شك فيه": "من المؤكد", r"تسليط الضوء على": "إبراز", r"بشكل سلس": "بانسيابية",
}
AI_JARGON_REPLACEMENTS_FR = {
    r"\bplonger dans\b": "étudier", r"\btapisserie\b": "diversité", r"\bholistique\b": "global",
    r"\bparadigme\b": "modèle", r"\bsynergique\b": "coopératif", r"\bcatalyseur\b": "moteur",
    r"\bfaçonner\b": "construire",
}

BLOOM_VERBS = {
    "en": {
        1: set("define list name recall recognize recognise identify label match state repeat select spell pronounce".split()),
        2: set("describe explain summarize summarise paraphrase classify discuss interpret predict report restate translate infer give".split()),
        3: set("apply use demonstrate complete solve show perform carry conduct practise practice employ implement".split()),
        4: set("analyze analyse compare contrast distinguish examine differentiate organize organise deduce extract categorize outline".split()),
        5: set("evaluate justify judge critique assess defend argue recommend validate rate".split()),
        6: set("create write compose design produce plan develop formulate construct draft present invent act".split()),
    },
    "fr": {
        1: set("identifier nommer reconnaître repérer citer définir énumérer épeler prononcer sélectionner associer".split()),
        2: set("décrire expliquer résumer reformuler classer interpréter prédire traduire".split()),
        3: set("appliquer utiliser employer compléter résoudre démontrer réaliser conjuguer accorder".split()),
        4: set("analyser comparer distinguer examiner différencier déduire relever extraire catégoriser".split()),
        5: set("évaluer justifier juger critiquer argumenter défendre valider".split()),
        6: set("créer rédiger écrire produire composer concevoir élaborer formuler présenter imaginer".split()),
    },
    "ar": {
        1: set("يتعرف يذكر يسمي يحدد يعدد يقرأ يكرر يسترجع يعين يختار يطابق".split()),
        2: set("يصف يشرح يفسر يلخص يستخلص يعلل يصنف يترجم يميز يوضح".split()),
        3: set("يطبق يحسب يستعمل يوظف يحل ينجز يعرب يرسم يبرهن يقيس".split()),
        4: set("يحلل يقارن يفرق يستنتج يفكك يستنبط يمايز يفصل يستقرئ".split()),
        5: set("يقيم يقوم يحكم ينقد يبرر يدافع يفاضل يوازن يدحض".split()),
        6: set("ينتج يحرر يؤلف يصمم يبتكر يبني يصوغ ينشئ".split()),
    },
}
BLOOM_VAGUE = {
    "en": set("understand know learn appreciate realize realise enjoy grasp comprehend think believe".split()),
    "fr": set("savoir connaître apprendre apprécier comprendre réaliser penser croire".split()),
    "ar": set("يفهم يعرف يتعلم يدرك يحس يشعر يعي يهتم يتيقن".split()),
}
_BLOOM_PREFIX = re.compile(
    r"^\s*(swbat|students\s+will\s+be\s+able\s+to|learners\s+will\s+be\s+able\s+to|les\s+élèves\s+seront\s+capables\s+de|l'élève\s+sera\s+capable\s+de|أن\s+يكون\s+المتعلم\s+قادراً\s+على|أن\s+يكون\s+التلميذ\s+قادراً\s+على|أن|يهدف\s+الدرس\s+إلى)\s*[:,]?\s*",
    re.I,
)


def check_bloom_objectives(objectives: List[str], lang: str = "ar", min_count: int = 2) -> Dict[str, Any]:
    """Vérifie les objectifs pédagogiques selon la taxonomie de Bloom (0 token, sans IA)."""
    if lang not in BLOOM_VERBS:
        return {"lang": lang, "levels": [], "issues": [], "ok": True}
    verbs, vague = BLOOM_VERBS[lang], BLOOM_VAGUE[lang]
    issues, levels = [], []
    if len(objectives) < min_count:
        issues.append(f"Bloom: seulement {len(objectives)} objectif(s) (< {min_count}).")
    for i, obj in enumerate(objectives, 1):
        text = _BLOOM_PREFIX.sub("", str(obj)).strip().lower()
        first = re.sub(r"[^\w\u0600-\u06FFéèêàâîôûç'-]", "", text.split()[0]) if text.split() else ""
        if first in vague:
            issues.append(f"Verbe vague non observable '{first}' (obj {i}).")
            continue
        lvl = next((l for l, vs in verbs.items() if first in vs), None)
        if lvl is not None:
            levels.append(lvl)
    if levels and max(levels) < 3:
        issues.append("Aucun objectif n'atteint le niveau Appliquer (3) ou supérieur.")
    return {"lang": lang, "levels": levels, "issues": issues, "ok": len(issues) == 0}


def clean_ai_jargon_and_markdown(text: str) -> Tuple[str, int]:
    """Nettoie le jargon IA (AR/FR/EN), les balises Markdown résiduelles et URLs (sans IA)."""
    cleaned = text
    changes = 0
    for mapping in (AI_JARGON_REPLACEMENTS_AR, AI_JARGON_REPLACEMENTS_FR, AI_JARGON_REPLACEMENTS_EN):
        for pat, rep in mapping.items():
            new_c, n = re.subn(pat, rep, cleaned, flags=re.I)
            if n:
                cleaned = new_c
                changes += n
    # Supprimer Markdown brut (**texte**, ### titre)
    new_c, n1 = re.subn(r"\*\*([^*]+)\*\*", r"\1", cleaned)
    new_c, n2 = re.subn(r"(?m)^\s*#{1,6}\s+", "", new_c)
    changes += n1 + n2
    return new_c, changes


CALENDRIER_MEN_2026_2027: Dict[str, Any] = {
    "annee_scolaire": "2026-2027",
    "pays": "DZ",
    "rentree_eleves": "2026-09-06",
    "vacances": [
        {"nom": "Automne", "debut": "2026-10-27", "fin": "2026-11-02"},
        {"nom": "Hiver", "debut": "2026-12-17", "fin": "2027-01-03"},
        {"nom": "Printemps", "debut": "2027-03-18", "fin": "2027-04-04"},
    ],
    "trimestres": {
        "T1": {"debut": "2026-09-06", "fin": "2026-12-17", "examens": "2026-12-06 → 2026-12-10", "semaines_utiles": 13},
        "T2": {"debut": "2027-01-03", "fin": "2027-03-18", "examens": "2027-03-07 → 2027-03-11", "semaines_utiles": 10},
        "T3": {"debut": "2027-04-04", "fin": "2027-05-27", "examens": "2027-05-23 → 2027-05-27", "semaines_utiles": 7},
    },
}


def allocate_units_to_trimesters_men(unit_titles: List[str]) -> Dict[str, List[str]]:
    """Répartit automatiquement une liste d'unités/projets sur T1/T2/T3 selon les semaines utiles MEN 2026-2027."""
    n = len(unit_titles)
    if n == 0:
        return {"T1": [], "T2": [], "T3": []}
    weights = [13, 10, 7]
    total_w = sum(weights)
    c1 = max(1, round(n * weights[0] / total_w))
    c2 = max(0, round(n * weights[1] / total_w))
    if c1 + c2 > n:
        c2 = max(0, n - c1)
    return {"T1": unit_titles[:c1], "T2": unit_titles[c1:c1 + c2], "T3": unit_titles[c1 + c2:]}


def classify_pedagogical_resource(file_name: str, folder_path: str = "") -> Dict[str, str]:
    """Classifie sans IA une ressource du dossier ocr_run (Manuel OCR, Guide Didactique, Tadarouj, Programme, Examen)."""
    hay = f"{folder_path} {file_name}".lower()
    if any(k in hay for k in ("tadarouj", "تدرج", "progression", "توزيع", "مخطط سنوي")):
        cat = "PROGRESSION_TADAROUJ"
    elif any(k in hay for k in ("guide", "دليل", "didactique", "accompagnement", "الوثيقة المرافقة")):
        cat = "GUIDE_DIDACTIQUE"
    elif any(k in hay for k in ("extraction.json", "ocr", "manuel", "كتاب", "textbook", "pages")):
        cat = "OCR_MANUEL"
    elif any(k in hay for k in ("programme", "منهاج", "curriculum", "référentiel", "مناهج")):
        cat = "PROGRAMME_OFFICIEL"
    elif any(k in hay for k in ("exam", "فرض", "اختبار", "تقويم", "bac", "bem")):
        cat = "EVALUATION_EXAMEN"
    else:
        cat = "AUTRE_RESSOURCE"

    m_lvl = re.search(r"\b([1-5]ap|[1-4]am|[1-3]as)\b", hay, re.I)
    level_code = m_lvl.group(1).upper() if m_lvl else "GENERAL"
    if level_code.endswith("AP"):
        cycle = "cycle_primaire"
    elif level_code.endswith("AM"):
        cycle = "cycle_moyen"
    elif level_code.endswith("AS"):
        cycle = "cycle_lycee"
    elif any(k in hay for k in ("primaire", "ابتدائي")):
        cycle = "cycle_primaire"
    elif any(k in hay for k in ("moyen", "متوسط", "cem")):
        cycle = "cycle_moyen"
    elif any(k in hay for k in ("lycee", "lycée", "secondaire", "ثانوي")):
        cycle = "cycle_lycee"
    else:
        cycle = "tous_cycles"

    _MAT_ALIASES = {
        "mat_maths": ("maths", "math", "رياضيات"), "mat_physique": ("physique", "فيزياء"),
        "mat_snv": ("svt", "snv", "علوم الطبيعة"), "mat_arabe": ("arabe", "العربية"),
        "mat_francais": ("francais", "français", "الفرنسية"), "mat_anglais": ("anglais", "english", "الإنجليزية"),
        "mat_amazigh": ("amazigh", "tamazight", "الأمازيغية"), "mat_histgeo": ("histoire", "geographie", "تاريخ", "جغرافيا"),
        "mat_islamiya": ("islam", "إسلامية"), "mat_philo": ("philo", "فلسفة"),
        "mat_info": ("info", "إعلام آلي"), "mat_civique": ("civique", "مدنية"),
        "mat_espagnol": ("espagnol", "إسبانية"), "mat_allemand": ("allemand", "ألمانية"),
        "mat_italien": ("italien", "إيطالية"), "mat_eps": ("eps", "بدنية"),
    }
    mat_id = "general"
    for mid, meta in SUBJECT_METADATA.items():
        if mid == "mat_all_ap":
            continue
        tokens = [meta["title"].lower()] + [d.lower() for d in meta.get("drive_names", [])] + list(_MAT_ALIASES.get(mid, ()))
        if any(tok and tok in hay for tok in tokens):
            mat_id = mid
            break
    return {"category": cat, "cycle_id": cycle, "level_code": level_code, "matiere_id": mat_id}


_FORBIDDEN_PLACEHOLDERS = [
    "[todo]", "[tbd]", "[xx]", "[...]", "[insert", "lorem ipsum", "à compléter", "[اسم الأستاذ]", "[video_a_valider]",
]
_DECORATIVE_EMOJIS = ("🚀", "🔥", "✨", "🎉", "😀", "😍", "👍", "💯", "🥳")


def run_moudakirats_qc_on_docx_bytes(file_bytes: bytes, file_name: str = "") -> Dict[str, Any]:
    """Audit complet Sans-API d'un .docx selon Moudakirats Engine v3.1 (QCHardRulesInspectorV3 + core/qc.py + core/bloom.py)."""
    checks: Dict[str, Dict[str, Any]] = {}
    if not file_bytes or file_bytes[:2] != b"PK":
        return {
            "file_name": file_name, "score": 0, "status": "FAIL",
            "summary": "Fichier non-DOCX ou corrompu", "failed_rules": ["FORMAT"],
            "checks": {"FORMAT": {"ok": False, "detail": "Archive ZIP/DOCX invalide"}},
            "checked_at": int(time.time()),
        }

    try:
        zf = zipfile.ZipFile(io.BytesIO(file_bytes))
        doc_xml = zf.read("word/document.xml").decode("utf-8", errors="ignore")
        media_files = [n for n in zf.namelist() if n.startswith("word/media/")]
        root = ET.fromstring(doc_xml)
    except Exception as e:
        return {
            "file_name": file_name, "score": 0, "status": "FAIL",
            "summary": f"Erreur lecture XML DOCX: {e}", "failed_rules": ["XML"],
            "checks": {"XML": {"ok": False, "detail": str(e)[:120]}},
            "checked_at": int(time.time()),
        }

    ns = {"w": "http://schemas.openxmlformats.org/wordprocessingml/2006/main"}
    W = f"{{{ns['w']}}}"
    all_texts = [el.text or "" for el in root.findall(".//w:t", ns)]
    full_text = " ".join(all_texts)
    low_text = full_text.lower()
    word_count = len([w for w in re.split(r"\s+", full_text) if w])
    body = root.find("w:body", ns)
    top_tables = body.findall("w:tbl", ns) if body is not None else root.findall(".//w:tbl", ns)
    all_tables = root.findall(".//w:tbl", ns)

    # Calcul exact usable_dxa depuis <w:sectPr>
    usable_dxa = USABLE_PAGE_WIDTH_DXA
    sectPr = root.find(".//w:sectPr", ns)
    if sectPr is not None:
        pgSz = sectPr.find("w:pgSz", ns)
        pgMar = sectPr.find("w:pgMar", ns)
        if pgSz is not None and pgMar is not None:
            pw = int(pgSz.attrib.get(f"{W}w", "11906") or "11906")
            ml = int(pgMar.attrib.get(f"{W}left", "360") or "360")
            mr = int(pgMar.attrib.get(f"{W}right", "360") or "360")
            if pw - ml - mr > 4000:
                usable_dxa = pw - ml - mr

    # HR02: Structure 3-en-1
    has_fiche = any(k in low_text for k in ("مذكرة", "الهدف التعلمي", "سير الدرس", "الوضعية", "fiche", "lesson", "objectif", "swbat"))
    has_eleve = any(k in low_text for k in ("بطاقة التلميذ", "ورقة العمل", "التلميذ", "تطبيق", "élève", "eleve", "worksheet", "task"))
    has_corrige = any(k in low_text for k in ("الحل النموذجي", "التصحيح", "الإجابة", "corrigé", "corrige", "answer", "key"))
    checks["HR02"] = {"ok": has_fiche and (has_eleve or has_corrige), "detail": f"Fiche={has_fiche}, Eleve={has_eleve}, Corrige={has_corrige}"}

    # HR03: Zéro placeholder, zéro URL, zéro Markdown brut, zéro jargon IA, zéro emoji décoratif
    found_ph = [p for p in _FORBIDDEN_PLACEHOLDERS if p in low_text]
    found_em = [e for e in _DECORATIVE_EMOJIS if e in full_text]
    has_url = bool(re.search(r"https?://|www\.", low_text))
    has_md = bool(re.search(r"\*\*[^*]+\*\*|###\s", full_text))
    _, jargon_hits = clean_ai_jargon_and_markdown(full_text)
    hr03_ok = not found_ph and not found_em and not has_url and not has_md and jargon_hits == 0
    checks["HR03"] = {"ok": hr03_ok, "detail": "Propre (0 IA/URL/MD)" if hr03_ok else f"PH={len(found_ph)}, URL={has_url}, MD={has_md}, Jargon={jargon_hits}"}

    # HR04: Grille critériée MEN (م1-م4 / Barème)
    has_m14 = any(k in low_text for k in ("م1", "م2", "م3", "م4", "الوجاهة", "الانسجام", "الإتقان", "barème", "critères", "rubric"))
    checks["HR04"] = {"ok": has_m14, "detail": "Grille MEN présente" if has_m14 else "Grille م1-م4 / barème absente"}

    # HR06: Feuille élève + tâches
    has_tasks = any(k in low_text for k in ("نشاط", "تمرين", "المهمة", "exercice", "activité", "task", "activity"))
    checks["HR06"] = {"ok": has_tasks, "detail": "Tâches élève OK" if has_tasks else "Aucune tâche élève détectée"}

    # HR07: Haute densité didactique + observations enseignant
    has_obs = any(k in low_text for k in ("ملاحظات", "التقييم الذاتي", "بعد الحصة", "observation", "reflection", "auto-évaluation"))
    checks["HR07"] = {"ok": word_count >= 180 and len(all_tables) >= 2, "detail": f"{word_count} mots, {len(all_tables)} tableaux, obs={has_obs}"}

    # HR09: Remédiation différenciée / ticket de sortie
    has_rem = any(k in low_text for k in ("معالجة", "للمتعثرين", "للمتفوقين", "تذكرة الخروج", "remédiation", "remediation", "exit ticket"))
    checks["HR09"] = {"ok": has_rem, "detail": "Remédiation/Exit ticket OK" if has_rem else "Absent"}

    # HR10: Inspection géométrique exacte QCHardRulesInspectorV3 (tblW == usable_dxa, gridCol sum, row tcW sum, bidiVisual)
    hr10_issues = []
    is_arabic_doc = bool(re.search(r"[\u0600-\u06FF]", full_text))
    for idx, tbl in enumerate(top_tables[:12]):
        tblPr = tbl.find("w:tblPr", ns)
        tblW_el = tblPr.find("w:tblW", ns) if tblPr is not None else None
        w_val = int(tblW_el.attrib.get(f"{W}w", "0") or "0") if tblW_el is not None else 0
        w_type = tblW_el.attrib.get(f"{W}type", "dxa") if tblW_el is not None else "dxa"
        if w_type == "dxa" and abs(w_val - usable_dxa) > 120:
            hr10_issues.append(f"T{idx}:w={w_val}!={usable_dxa}")
        elif w_type == "pct" and w_val < 4800:
            hr10_issues.append(f"T{idx}:pct={w_val}")
        if is_arabic_doc and (tblPr is None or tblPr.find("w:bidiVisual", ns) is None):
            hr10_issues.append(f"T{idx}:no_bidi")
    checks["HR10"] = {"ok": bool(top_tables) and len(hr10_issues) == 0, "detail": f"usable={usable_dxa}dxa, OK ({len(top_tables)} tbls)" if (bool(top_tables) and not hr10_issues) else "; ".join(hr10_issues[:4]) or "Aucun tableau"}

    # HR11: Pagination 2 feuilles dédiées
    has_pg_break = bool(root.findall(".//w:br[@w:type='page']", ns)) or ("✂" in full_text) or ("w:pageBreakBefore" in doc_xml)
    checks["HR11"] = {"ok": has_pg_break, "detail": "2 feuilles détectées"if has_pg_break else "Pas de saut de page / "}

    # HR12: Colorisation rouge (#C00000) / ZWJ / Visuels embarqués
    has_red = any(c in doc_xml.upper() for c in ('W:VAL="C00000"', 'W:VAL="CC0000"', 'W:VAL="B91C1C"', 'W:VAL="FF0000"'))
    has_zwj = "\u200d" in full_text
    has_img = len(media_files) > 0
    checks["HR12"] = {"ok": has_red or has_img or has_zwj, "detail": f"Rouge={has_red}, ZWJ={has_zwj}, Imgs={len(media_files)}"}

    # BLOOM (bonus sans IA sur les lignes d'objectifs)
    lang_guess = "ar" if is_arabic_doc else ("fr" if any(w in low_text for w in ("objectif", "séance", "élève")) else "en")
    obj_lines = [t.strip() for t in all_texts if len(t.strip()) > 15 and any(k in t.lower() for k in ("أن ", "swbat", "capable de", "يتعرف", "يطبق", "يحلل", "يقارن", "يصف", "يشرح"))][:6]
    bloom_res = check_bloom_objectives(obj_lines, lang=lang_guess, min_count=1) if obj_lines else {"ok": True, "levels": [], "issues": []}
    checks["BLOOM"] = {"ok": bloom_res["ok"], "detail": f"Niveaux={bloom_res['levels']}" if bloom_res["ok"] else "; ".join(bloom_res["issues"][:2])}

    weights = {"HR02": 16, "HR03": 14, "HR04": 10, "HR06": 10, "HR07": 10, "HR09": 8, "HR10": 14, "HR11": 8, "HR12": 6, "BLOOM": 4}
    score = sum(weights[k] for k, v in checks.items() if v["ok"])
    failed_rules = [k for k, v in checks.items() if not v["ok"]]
    status = "PASS" if score >= 80 else ("WARN" if score >= 60 else "FAIL")
    return {
        "file_name": file_name, "score": score, "status": status,
        "word_count": word_count, "table_count": len(all_tables), "image_count": len(media_files),
        "usable_dxa": usable_dxa, "failed_rules": failed_rules, "checks": checks,
        "checked_at": int(time.time()),
    }


def auto_repair_docx_bytes(file_bytes: bytes) -> Tuple[bytes, Dict[str, Any]]:
    """Auto-réparation Sans-API d'un .docx : nettoie jargon IA/Markdown (HR03) + impose pleine largeur DXA & RTL (HR10)."""
    if not PYTHON_DOCX_AVAILABLE:
        raise RuntimeError("python-docx non disponible")
    from docx.oxml import OxmlElement
    from docx.oxml.ns import qn
    from docx.shared import Inches

    doc = python_docx.Document(io.BytesIO(file_bytes))
    fixes = {"jargon_md_cleaned": 0, "tables_hr10_fixed": 0, "rtl_fixed": 0}

    # 1. Marges Profil v3.1 (0.25" G/D, 0.22" H/B -> 11189 dxa)
    for sec in doc.sections:
        sec.page_width = Inches(8.27)
        sec.page_height = Inches(11.69)
        sec.left_margin = Inches(0.25)
        sec.right_margin = Inches(0.25)
        sec.top_margin = Inches(0.22)
        sec.bottom_margin = Inches(0.22)

    all_text_sample = " ".join(p.text for p in doc.paragraphs[:20])
    is_ar = bool(re.search(r"[\u0600-\u06FF]", all_text_sample))

    # 2. Nettoyer jargon IA & Markdown sur paragraphes + cellules
    for p in doc.paragraphs:
        if p.text:
            cleaned, n = clean_ai_jargon_and_markdown(p.text)
            if n:
                p.text = cleaned
                fixes["jargon_md_cleaned"] += n
    for tbl in doc.tables:
        tblPr = tbl._tbl.tblPr
        # Imposer 100% largeur utile DXA (HR10)
        tblW = tblPr.find(qn("w:tblW"))
        if tblW is None:
            tblW = OxmlElement("w:tblW")
            tblPr.append(tblW)
        tblW.set(qn("w:w"), str(USABLE_PAGE_WIDTH_DXA))
        tblW.set(qn("w:type"), "dxa")
        fixes["tables_hr10_fixed"] += 1

        if is_ar and tblPr.find(qn("w:bidiVisual")) is None:
            tblPr.append(OxmlElement("w:bidiVisual"))
            fixes["rtl_fixed"] += 1

        for row in tbl.rows:
            for cell in row.cells:
                for p in cell.paragraphs:
                    if p.text:
                        cleaned, n = clean_ai_jargon_and_markdown(p.text)
                        if n:
                            p.text = cleaned
                            fixes["jargon_md_cleaned"] += n

    out = io.BytesIO()
    doc.save(out)
    return out.getvalue(), fixes



RESOURCE_TYPE_LABELS: Dict[str, str] = {
    "00": "00 - Progressions & Tadarouj",
    "01": "01 - Plans & Distributions",
    "02": "02 - Fiches de Séances & Cours (3-en-1)",
    "03": "03 - TD, TP & Remédiation",
    "04": "04 - Évaluations, Devoirs & Examens",
    "05": "05 - Flashcards & Vocabulaire",
    "06": "06 - Multimédia, Audio & Vidéos",
    "07": "07 - Compendiums, Audits & Archives",
}


CYCLES_I18N: Dict[str, Dict[str, str]] = {
    "ar": {
        "cycle_primaire": "الطور الابتدائي",
        "cycle_moyen": "الطور المتوسط",
        "cycle_lycee": "الطور الثانوي",
    },
    "fr": {
        "cycle_primaire": "Cycle Primaire",
        "cycle_moyen": "Cycle Moyen (CEM)",
        "cycle_lycee": "Cycle Secondaire",
    },
    "en": {
        "cycle_primaire": "Primary School",
        "cycle_moyen": "Middle School",
        "cycle_lycee": "High School",
    },
}

SUBJECT_TITLES_I18N: Dict[str, Dict[str, str]] = {
    "mat_anglais": {"ar": "اللغة الإنجليزية (English)", "fr": "Anglais (English)", "en": "English"},
    "mat_francais": {"ar": "اللغة الفرنسية (Français)", "fr": "Français", "en": "French (Français)"},
    "mat_arabe": {"ar": "اللغة العربية وآدابها", "fr": "Langue arabe", "en": "Arabic"},
    "mat_maths": {"ar": "الرياضيات (Mathématiques)", "fr": "Mathématiques", "en": "Mathematics"},
    "mat_physique": {"ar": "العلوم الفيزيائية", "fr": "Sciences physiques", "en": "Physics"},
    "mat_snv": {"ar": "علوم الطبيعة والحياة (SVT)", "fr": "Sciences naturelles (SVT)", "en": "Natural Sciences (SVT)"},
    "mat_est": {"ar": "التربية العلمية", "fr": "Éducation scientifique", "en": "Science Education"},
    "mat_histgeo": {"ar": "التاريخ والجغرافيا", "fr": "Histoire-Géographie", "en": "History & Geography"},
    "mat_islamiya": {"ar": "العلوم الإسلامية", "fr": "Sciences islamiques", "en": "Islamic Studies"},
    "mat_civique": {"ar": "التربية المدنية", "fr": "Éducation civique", "en": "Civic Education"},
    "mat_amazigh": {"ar": "اللغة الأمازيغية", "fr": "Langue amazighe", "en": "Tamazight"},
    "mat_eps": {"ar": "التربية البدنية (EPS)", "fr": "EPS", "en": "Physical Education"},
    "mat_arts": {"ar": "التربية التشكيلية", "fr": "Arts plastiques", "en": "Visual Arts"},
    "mat_musique": {"ar": "التربية الموسيقية", "fr": "Éducation musicale", "en": "Music"},
    "mat_info": {"ar": "الإعلام الآلي", "fr": "Informatique", "en": "Computer Science"},
    "mat_philo": {"ar": "الفلسفة", "fr": "Philosophie", "en": "Philosophy"},
    "mat_espagnol": {"ar": "اللغة الإسبانية", "fr": "Espagnol", "en": "Spanish"},
    "mat_allemand": {"ar": "اللغة الألمانية", "fr": "Allemand", "en": "German"},
    "mat_italien": {"ar": "اللغة الإيطالية", "fr": "Italien", "en": "Italian"},
    "mat_tech_genie": {"ar": "التكنولوجيا والهندسة", "fr": "Technologie & Génie", "en": "Technology & Engineering"},
    "mat_gestion_eco_droit": {"ar": "التسيير والاقتصاد والقانون", "fr": "Gestion, Éco & Droit", "en": "Management, Eco & Law"},
    "mat_all_ap": {"ar": "جميع مواد القسم", "fr": "Toutes les matières", "en": "All Class Subjects"},
}

GREETING_WORDS_ALL = {
    "bonjour", "bonsoir", "salut", "coucou", "bjr", "bsr", "slt",
    "hello", "hi", "hey", "good morning", "good afternoon", "good evening",
    "salam", "slm", "salam alaykum", "salem", "assalam",
    "السلام", "سلام", "مرحبا", "مرحباً", "اهلا", "أهلا", "أهلاً", "السلام عليكم", "صباح الخير", "مساء الخير",
}


def get_cycle_label(cycle_id: str, lang: str = "ar") -> str:
    l = lang if lang in ("ar", "fr", "en") else "ar"
    return CYCLES_I18N.get(l, CYCLES_I18N["ar"]).get(cycle_id, CYCLES.get(cycle_id, cycle_id))


def get_subject_label(matiere_id: str, lang: str = "ar") -> str:
    l = lang if lang in ("ar", "fr", "en") else "ar"
    if matiere_id in SUBJECT_TITLES_I18N:
        return SUBJECT_TITLES_I18N[matiere_id].get(l, SUBJECT_TITLES_I18N[matiere_id]["ar"])
    return SUBJECT_METADATA.get(matiere_id, {}).get("title", matiere_id)


def get_annees_localized(cycle_id: str, matiere_id: str = "", lang: str = "ar") -> List[Dict[str, str]]:
    base = (
        get_annees_for_primaire_specialiste(matiere_id)
        if (cycle_id == "cycle_primaire" and matiere_id in PRIMAIRE_SPECIALISTE_MATIERES)
        else ANNEES_PAR_CYCLE.get(cycle_id, [])
    )
    if lang == "ar":
        return base
    out: List[Dict[str, str]] = []
    for a in base:
        lc = a.get("level_code", "")
        if lc.startswith("ALL_"):
            if lang == "fr":
                title = f"Mega-Pack {lc.replace('ALL_', 'Tout ')}"
                desc = "Tous les niveaux du cycle à tarif réduit"
            else:
                title = f"Mega-Pack {lc.replace('ALL_', 'All ')}"
                desc = "All levels of this cycle at a discounted price"
        else:
            if lang == "fr":
                title = f"Niveau {lc}"
                desc = "Fiches modifiables Word + Google Drive"
            else:
                title = f"Level {lc}"
                desc = "Editable Word + Google Drive pack"
        out.append({"id": a["id"], "level_code": lc, "title": title[:24], "description": desc[:72]})
    return out


_META_DEFAULT_CTA_PATTERNS = (
    "puis-je en savoir plus",
    "je souhaite obtenir plus d'informations",
    "je veux plus d'informations",
    "can i get more info",
    "can i know more",
    "more information about this",
)

def _is_meta_default_cta(text: str) -> bool:
    """Rule 02: Détecte l'accroche française par défaut de Meta CTWA pour ne pas verrouiller la langue."""
    low = re.sub(r"\s+", " ", (text or "").strip().lower())
    if not low:
        return False
    return any(p in low for p in _META_DEFAULT_CTA_PATTERNS)


def detect_user_language(text: str, fallback: str = "ar") -> str:
    """Rule 02: Verrouille la langue sur le dernier message substantiel ('en' strict, 'ar' script arabe, 'fr' français/darija latine)."""
    t = (text or "").strip()
    if not t:
        return fallback if fallback in ("ar", "fr", "en") else "ar"
    if re.search(r"[\u0600-\u06FF]", t):
        return "ar"
    low = t.lower()

    en_words = (
        "hello", "hi", "hey", "good morning", "good afternoon", "good evening", "please", "thanks", "thank",
        "how much", "price", "want", "need", "looking", "lesson", "lessons", "plan", "plans", "sheet", "sheets",
        "subject", "year", "grade", "level", "levels", "english", "french", "high school", "middle school",
        "primary", "secondary", "speak", "talk", "human", "buy", "pay", "yes", "interested", "do you", "have you",
        "for", "with", "what", "which", "can", "could", "would", "files", "folder", "sample", "preview",
        "exam", "exams", "test", "tests", "worksheet", "worksheets", "teacher", "send", "available",
        "included", "include", "after delivery", "trust", "curriculum", "progression", "progressions",
    )
    fr_words = (
        "bonjour", "bonsoir", "salut", "coucou", "bjr", "bsr", "merci", "svp", "je", "vous", "veux", "voudrais",
        "fiche", "fiches", "matiere", "matière", "annee", "année", "niveau", "niveaux", "tarif", "prix", "combien",
        "francais", "français", "anglais", "secondaire", "moyen", "primaire", "lycee", "lycée", "college", "collège",
        "parler", "directement", "acheter", "payer", "comment", "oui", "non", "dossier", "menu",
        "pour", "avec", "sans", "dans", "tout", "tous", "interessé", "intéressé", "intéressée", "interesse",
        "devoir", "devoirs", "composition", "compositions", "examen", "examens", "cahier",
    )
    darija_latin_tokens = ("salam", "slm", "salem", "assalam", "chhal", "bghit", "kifach", "sahit", "baraka", "labas", "win", "kayan", "3andi", "andi")

    en_score = sum(1 for w in en_words if re.search(rf"(?<![a-z]){re.escape(w)}(?![a-z])", low))
    fr_score = sum(1 for w in fr_words if re.search(rf"(?<![a-zàâçéèêëîïôûùüÿ]){re.escape(w)}(?![a-zàâçéèêëîïôûùüÿ])", low))
    darija_hits = sum(1 for w in darija_latin_tokens if re.search(rf"(?<![a-z0-9]){re.escape(w)}(?![a-z0-9])", low))

    if re.search(r"[éèêëàâîïôùûç]", low):
        fr_score += 2
    if darija_hits > 0 and en_score == 0:
        return "fr"
    if en_score > fr_score and en_score > 0:
        return "en"
    if fr_score > en_score and fr_score > 0:
        return "fr"
    if en_score > 0 and en_score == fr_score:
        if any(re.search(rf"(?<![a-z]){w}(?![a-z])", low) for w in ("english", "hello", "hi", "please", "how much", "exams", "lesson", "teacher")):
            return "en"
        return "fr"
    return fallback if fallback in ("ar", "fr", "en") else "ar"


_DISPLAY_NAME_BANNED = {
    "allah", "alhamdulillah", "bismillah", "subhanallah", "inshallah", "mashallah", "elhamdoulilah",
    "prof", "professeur", "teacher", "admin", "user", "shop", "store", "boutique", "dz", "algerie", "algeria",
    "mama", "baba", "sad",
    "ماما", "بابا", "حزينة", "الرحمن", "الله", "الحمد", "بسم", "سبحان", "ربي", "يارب", "أستاذ", "استاذ", "أستاذة", "استاذة",
}

_AD_HEADLINE_LANG_FALLBACK = {
    "made-for-you lesson plans": "en",
    "مذكرات اللغة الفرنسية": "fr",
    "fiches pédagogiques de français": "fr",
    "مذكرات اللغة الألمانية": "ar",
}

def _detect_lang_from_ad_headline(referral_text: str) -> Optional[str]:
    low = (referral_text or "").strip().lower()
    if not low:
        return None
    for k, v in _AD_HEADLINE_LANG_FALLBACK.items():
        if k in low:
            return v
    return None

def strip_pii_for_training(text: str) -> str:
    """Supprime RIP (20 chiffres) et emails avant envoi au LLM d'apprentissage."""
    s = re.sub(r"\b00799999\d{12}\b", "[RIP_REDACTED]", str(text or ""))
    s = re.sub(r"\b[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}\b", "[EMAIL_REDACTED]", s)
    return s

def sanitize_whatsapp_display_name(raw_name: str, lang: str = "fr") -> str:
    """Rule 08: N'injecte le prénom WhatsApp que s'il s'agit d'un vrai prénom alphabétique propre (2-15 chars, 0 emoji/slogan)."""
    default_lbl = {"fr": "Oustadh(a)", "en": "Teacher", "ar": "أستاذ(ة)"}.get(lang, "Oustadh(a)")
    if not raw_name:
        return default_lbl
    cleaned = strip_emojis_pro(str(raw_name)).strip()
    if not cleaned or len(cleaned) < 2 or len(cleaned) > 15:
        return default_lbl
    if not re.fullmatch(r"[A-Za-zÀ-ÖØ-öø-ÿ\u0621-\u064A-]+", cleaned):
        return default_lbl
    if cleaned.lower() in _DISPLAY_NAME_BANNED:
        return default_lbl
    return cleaned


def _is_algeria_evening_prep_window(now_ts: Optional[int] = None) -> bool:
    """Rule 05: Fenêtre de préparation scolaire du soir (Samedi–Mardi, 20:00–22:59 heure d'Algérie UTC+1)."""
    ts = now_ts if now_ts is not None else int(time.time())
    dt = datetime.fromtimestamp(ts + 3600, tz=timezone.utc)
    return dt.weekday() in (5, 6, 0, 1) and 20 <= dt.hour <= 22


def _should_offer_pay_after_delivery(text_body: str, draft: Dict[str, Any], cart: List[Dict[str, Any]]) -> bool:
    """Rule 04: Détecte une hésitation confiance/prix ou un panier Lycée (2000+ DA) / Cycle complet (4800+ DA)."""
    low = (text_body or "").lower()
    trust_tokens = (
        "confiance", "arnaque", "garantie", "sur", "sûr", "fiable", "scam", "trust", "guarantee",
        "after delivery", "apres livraison", "après livraison", "hésite", "hesite", "cher", "trop cher",
        "ثقة", "مضمون", "بعد الاستلام", "خايف", "غالي", "نخاف", "احتيال",
    )
    if any(tok in low for tok in trust_tokens):
        return True
    items = list(cart or []) + ([draft] if draft and draft.get("sku") else [])
    for it in items:
        if str(it.get("level_code") or "").upper() in ("1AS", "2AS", "3AS"):
            return True
        if int(it.get("price_dzd") or 0) >= 2000:
            return True
    return False


def _is_greeting_message(text_body: str) -> bool:
    t = re.sub(r"[!?,.:؛،]+", " ", (text_body or "").strip().lower())
    t = re.sub(r"\s+", " ", t).strip()
    if not t:
        return False
    if t in GREETING_WORDS_ALL:
        return True
    # Salutations courtes du type "bonjour madame", "hello there", "السلام عليكم ورحمة الله"
    if len(t) <= 35 and any(t.startswith(g + " ") for g in ("bonjour", "bonsoir", "salut", "hello", "hi", "hey", "salam", "السلام عليكم", "مرحبا", "مرحباً")):
        return True
    return False

# Campagne Ads active par défaut : uniquement Anglais & Français
DEFAULT_ENABLED_SUBJECTS: List[str] = ["mat_anglais", "mat_francais"]

DEFAULT_AD_SUBJECT_KEYWORDS: Dict[str, List[str]] = {
    "mat_anglais": [
        "anglais", "english", "eng", "الإنجليزي", "الانجليزي", "الإنجليزية", "الانجليزية",
        "إنجليزية", "انجليزية", "انقليزية", "إنقليزية", "انكليزية", "إنكليزية",
        "لونغلي", "لونقلي", "أونغلي", "اونغلي", "أستاذ إنجليزية", "أستاذة إنجليزية",
        "مذكرات الإنجليزية", "مذكرات الانجليزية", "مذكرات انجليزية", "fiches anglais", "pack anglais",
    ],
    "mat_francais": [
        "français", "francais", "french", "fr", "الفرنسي", "الفرنسية", "فرنسية", "فرنسي",
        "فرونسي", "لفرونسي", "أستاذ فرنسية", "أستاذة فرنسية",
        "مذكرات الفرنسية", "مذكرات فرنسية", "fiches français", "fiches francais", "pack français", "pack francais",
    ],
    "mat_arabe": ["العربية", "عربية", "لغة عربية", "arabe", "أدب عربي", "الادب العربي"],
    "mat_maths": ["رياضيات", "الرياضيات", "maths", "math", "mathématiques", "mathematiques"],
    "mat_physique": ["فيزياء", "الفيزياء", "العلوم الفيزيائية", "physique"],
    "mat_snv": ["علوم الطبيعة", "علوم طبيعية", "svt", "snv", "العلوم الطبيعية"],
    "mat_est": ["تربية علمية", "التربية العلمية", "éducation scientifique", "education scientifique"],
    "mat_histgeo": ["تاريخ", "جغرافيا", "اجتماعيات", "الاجتماعيات", "histoire", "géographie", "geographie"],
    "mat_islamiya": ["إسلامية", "اسلامية", "العلوم الإسلامية", "التربية الإسلامية", "islamique"],
    "mat_civique": ["مدنية", "التربية المدنية", "civique"],
    "mat_amazigh": ["أمازيغية", "امازيغية", "الأمازيغية", "amazigh", "amazighe", "tamazight", "قبائلية"],
    "mat_eps": ["بدنية", "التربية البدنية", "رياضة", "eps", "sport"],
    "mat_arts": ["تشكيلية", "التربية التشكيلية", "فنية", "arts plastiques"],
    "mat_musique": ["موسيقية", "التربية الموسيقية", "musique"],
    "mat_info": ["إعلام آلي", "اعلام الي", "معلوماتية", "informatique"],
    "mat_philo": ["فلسفة", "الفلسفة", "philo", "philosophie"],
    "mat_espagnol": ["إسبانية", "اسبانية", "الإسبانية", "espagnol", "español", "spanish"],
    "mat_allemand": ["ألمانية", "المانية", "الألمانية", "allemand", "deutsch", "german"],
    "mat_italien": ["إيطالية", "ايطالية", "الإيطالية", "italien", "italiano", "italian"],
    "mat_tech_genie": ["تكنولوجيا", "هندسة", "génie", "genie", "technologie"],
    "mat_gestion_eco_droit": ["تسيير", "محاسبة", "اقتصاد", "قانون", "gestion", "comptabilité", "économie", "droit"],
}


def get_enabled_subjects(cfg: Optional[Dict[str, Any]] = None) -> List[str]:
    raw = (cfg or {}).get("enabled_subjects")
    if isinstance(raw, list) and len(raw) > 0:
        return [s for s in raw if s in SUBJECT_METADATA and s != "mat_all_ap"]
    if isinstance(raw, list) and len(raw) == 0:
        return []
    return list(DEFAULT_ENABLED_SUBJECTS)


def is_subject_enabled(matiere_id: str, cfg: Optional[Dict[str, Any]] = None) -> bool:
    if not (cfg or {}).get("restrict_menus_to_active_subjects", True):
        return True
    enabled = set(get_enabled_subjects(cfg))
    if matiere_id == "mat_all_ap":
        # Actif uniquement si au moins une matière généraliste primaire est activée
        gen_set = set(PRIMAIRE_GENERALISTE_MATIERES_BY_LEVEL["4AP"])
        return bool(enabled & gen_set)
    return matiere_id in enabled


def get_active_subjects_for_cycle(cycle_id: str, cfg: Optional[Dict[str, Any]] = None) -> List[str]:
    restrict = (cfg or {}).get("restrict_menus_to_active_subjects", True)
    enabled = set(get_enabled_subjects(cfg))
    out: List[str] = []
    for mid, meta in SUBJECT_METADATA.items():
        if mid == "mat_all_ap":
            continue
        if cycle_id not in (meta.get("cycles") or []):
            continue
        if restrict and mid not in enabled:
            continue
        out.append(mid)
    return out


def extract_referral_text(payload: Dict[str, Any], data: Dict[str, Any], message: Dict[str, Any], metadata: Dict[str, Any]) -> str:
    """Extrait le texte de la publicité Click-to-WhatsApp (Meta / Zernio referral) s'il est présent."""
    chunks: List[str] = []
    for container in (metadata, message, data, payload):
        if not isinstance(container, dict):
            continue
        ref = container.get("referral") or container.get("adReferral") or container.get("ctwa")
        if isinstance(ref, dict):
            for k in ("headline", "body", "title", "adTitle", "adBody", "sourceUrl", "source_url", "campaignName", "adName"):
                v = ref.get(k)
                if v and str(v).strip():
                    chunks.append(str(v).strip())
        elif isinstance(ref, str) and ref.strip():
            chunks.append(ref.strip())
        for k in ("adHeadline", "adTitle", "adBody", "campaignName", "referralHeadline", "referralBody"):
            v = container.get(k)
            if v and str(v).strip():
                chunks.append(str(v).strip())
    return " | ".join(dict.fromkeys(chunks))


def _keyword_matches_text(kw: str, text_low: str) -> bool:
    k = (kw or "").strip().lower()
    if not k or not text_low:
        return False
    # Tokens latins très courts (fr, en, eng, svt, eps, est) : bordures de mot strictes pour éviter faux positifs
    if len(k) <= 3 and re.fullmatch(r"[a-z0-9]+", k):
        return bool(re.search(rf"(?<![a-z0-9'’]){re.escape(k)}(?![a-z0-9])", text_low))
    return k in text_low


def _detect_level_and_cycle(text_low: str) -> Tuple[Optional[str], Optional[str]]:
    if not text_low:
        return None, None
    t_norm = text_low
    for word_ord, digit_ord in (
        ("première", "1ere"), ("premiere", "1ere"), ("deuxième", "2eme"), ("deuxieme", "2eme"),
        ("troisième", "3eme"), ("troisieme", "3eme"), ("quatrième", "4eme"), ("quatrieme", "4eme"),
        ("cinquième", "5eme"), ("cinquieme", "5eme"),
        ("first", "1st"), ("second", "2nd"), ("third", "3rd"), ("fourth", "4th"), ("fifth", "5th"),
    ):
        t_norm = re.sub(rf"\b{word_ord}\b", digit_ord, t_norm)

    m_ap = re.search(
        r"\b([1-5])\s*(?:ap|(?:ère|ere|ème|eme|e|st|nd|rd|th)?\s*(?:ap|ann[ée]e\s+primaire|primaire|year\s+primary|primary)|ابتدائي)\b",
        t_norm,
    )
    if m_ap:
        return f"an_{m_ap.group(1)}ap", "cycle_primaire"
    m_am = re.search(
        r"\b([1-4])\s*(?:am|(?:ère|ere|ème|eme|e|st|nd|rd|th)?\s*(?:am|ann[ée]e\s+(?:moyenne|moyen)|moyenne|moyen|cem|year\s+middle(?:\s+school)?|middle\s+school)|متوسط)\b",
        t_norm,
    )
    if m_am:
        return f"an_{m_am.group(1)}am", "cycle_moyen"
    m_as = re.search(
        r"\b([1-3])\s*(?:as|(?:ère|ere|ème|eme|e|st|nd|rd|th)?\s*(?:as|ann[ée]e\s+(?:secondaire|lyc[ée]e)|secondaire|lyc[ée]e|year\s+high(?:\s+school)?|high\s+school)|ثانوي)\b",
        t_norm,
    )
    if m_as:
        return f"an_{m_as.group(1)}as", "cycle_lycee"

    # Variantes textuelles arabes / examens nationaux
    if any(w in text_low for w in ("بكالوريا", "باك", "bac", "ثالثة ثانوي", "الثالثة ثانوي")):
        return "an_3as", "cycle_lycee"
    if any(w in text_low for w in ("ثانية ثانوي", "الثانية ثانوي")):
        return "an_2as", "cycle_lycee"
    if any(w in text_low for w in ("أولى ثانوي", "اولى ثانوي", "الأولى ثانوي")):
        return "an_1as", "cycle_lycee"
    if any(w in text_low for w in ("بيام", "bem", "رابعة متوسط", "الرابعة متوسط")):
        return "an_4am", "cycle_moyen"
    if any(w in text_low for w in ("ثالثة متوسط", "الثالثة متوسط")):
        return "an_3am", "cycle_moyen"
    if any(w in text_low for w in ("ثانية متوسط", "الثانية متوسط")):
        return "an_2am", "cycle_moyen"
    if any(w in text_low for w in ("أولى متوسط", "اولى متوسط", "الأولى متوسط")):
        return "an_1am", "cycle_moyen"
    if any(w in text_low for w in ("خامسة ابتدائي", "الخامسة ابتدائي")):
        return "an_5ap", "cycle_primaire"
    if any(w in text_low for w in ("رابعة ابتدائي", "الرابعة ابتدائي")):
        return "an_4ap", "cycle_primaire"
    if any(w in text_low for w in ("ثالثة ابتدائي", "الثالثة ابتدائي")):
        return "an_3ap", "cycle_primaire"

    # 2. Cycle seul
    if any(w in text_low for w in ("الطور الثانوي", "الثانوي", "ثانوي", "secondaire", "lycee", "lycée")):
        return None, "cycle_lycee"
    if any(w in text_low for w in ("الطور المتوسط", "المتوسط", "متوسط", "moyen", "cem", "collège", "college")):
        return None, "cycle_moyen"
    if any(w in text_low for w in ("الطور الابتدائي", "الابتدائي", "ابتدائي", "primaire")):
        return None, "cycle_primaire"
    return None, None


def detect_ad_intent(text_body: str, cfg: Optional[Dict[str, Any]] = None, referral_text: str = "") -> Dict[str, Any]:
    """Détecte de façon déterministe (0 ms, 0 quota) la matière, le cycle et le niveau mentionnés par la pub ou le prospect."""
    cfg = cfg or DEFAULT_PANEL_CONFIG
    kw_map = dict(DEFAULT_AD_SUBJECT_KEYWORDS)
    if isinstance(cfg.get("ad_subject_keywords"), dict):
        for k, v in cfg["ad_subject_keywords"].items():
            if isinstance(v, list):
                kw_map[k] = v
            elif isinstance(v, str):
                kw_map[k] = [x.strip() for x in re.split(r"[,;\n]+", v) if x.strip()]

    enabled_set = set(get_enabled_subjects(cfg))
    # Priorité aux matières actives lors du scan pour éviter toute ambiguïté
    ordered_subjects = list(get_enabled_subjects(cfg)) + [m for m in kw_map.keys() if m not in enabled_set]

    detected_matiere: Optional[str] = None
    matched_kw: str = ""
    source: str = ""

    for src_name, raw_txt in (("referral_ad", referral_text), ("user_message", text_body)):
        t_low = (raw_txt or "").strip().lower()
        if not t_low:
            continue
        for mid in ordered_subjects:
            for kw in kw_map.get(mid, []):
                if _keyword_matches_text(kw, t_low):
                    detected_matiere = mid
                    matched_kw = kw
                    source = src_name
                    break
            if detected_matiere:
                break
        if detected_matiere:
            break

    combined_low = f"{referral_text or ''} {text_body or ''}".strip().lower()
    detected_annee, detected_cycle = _detect_level_and_cycle(combined_low)

    return {
        "matiere_id": detected_matiere,
        "matiere_label": SUBJECT_METADATA.get(detected_matiere or "", {}).get("title", ""),
        "cycle_id": detected_cycle,
        "annee_id": detected_annee,
        "matched_keyword": matched_kw,
        "source": source or ("user_message" if (detected_cycle or detected_annee) else ""),
        "is_active": bool(detected_matiere and is_subject_enabled(detected_matiere, cfg)),
    }


def extract_drive_folder_id(raw: str, fallback: str = Config.EDUGEN_V4_DEFAULT_ID) -> str:
    """Extrait proprement un ID de dossier Google Drive depuis une URL complète ou un ID brut."""
    s = str(raw or "").strip()
    if not s:
        return fallback
    m = re.search(r"/folders/([A-Za-z0-9_-]{10,})", s)
    if m:
        return m.group(1)
    m2 = re.search(r"[?&]id=([A-Za-z0-9_-]{10,})", s)
    if m2:
        return m2.group(1)
    s = re.sub(r"[?#].*$", "", s).strip().strip("/")
    return s if re.fullmatch(r"[A-Za-z0-9_-]{10,}", s) else fallback


DEFAULT_PANEL_CONFIG: Dict[str, Any] = {
    "bot_enabled": True,
    "trigger_mode": "keywords_only",  # "keywords_only" | "all_except_blacklist"
    "trigger_keywords": DEFAULT_TRIGGER_KEYWORDS,
    "blacklist_phones": [],
    "menu_cooldown_hours": 12,
    "silent_on_off_topic": True,
    "human_pause_hours": 24,
    "auto_pause_on_manual_reply": True,
    "notify_human_requests": True,
    "notify_ads_prospects": False,
    "notify_receipt_hybrid": True,
    "relances_enabled": True,
    "admin_whatsapp": "",
    "welcome_message": DEFAULT_WELCOME_MESSAGE,
    "show_teacher_credits": True,
    "ai_assistant_enabled": True,
    "subject_teachers": DEFAULT_SUBJECT_TEACHERS,
    "feature_flags": {"enable_free_pdf_preview": True, "enable_voice_ai": True},
    "faq_rules": DEFAULT_FAQ_RULES,
    "github_repo": "",
    "github_branch": "main",
    "github_token": "",
    "render_deploy_hook_url": "",
    "ocr_run_folder_id": "10wQlbjF3lsZLTQ0vhoy26Wf6PvQe7KwH",
    "edugen_v4_folder_id": Config.EDUGEN_V4_FOLDER_ID,
    "enabled_subjects": list(DEFAULT_ENABLED_SUBJECTS),
    "restrict_menus_to_active_subjects": True,
    "auto_detect_ad_subject": True,
    "ad_subject_keywords": DEFAULT_AD_SUBJECT_KEYWORDS,
    "groq_api_key": "",
    "groq_model": Config.GROQ_MODEL,
    "openrouter_api_key": "",
    "openrouter_model": Config.OPENROUTER_MODEL,
}


def get_teacher_credit_line(matiere_id: str, cfg: Optional[Dict[str, Any]] = None, annee_id: str = "", lang: str = "ar") -> str:
    if cfg is not None and not cfg.get("show_teacher_credits", True):
        return ""
    teachers = (cfg or {}).get("subject_teachers") or DEFAULT_SUBJECT_TEACHERS
    lookup_key = matiere_id
    if matiere_id == "mat_all_ap" or (annee_id and annee_id.startswith("an_") and annee_id.endswith("ap") and matiere_id in ("mat_all_ap", "")):
        lvl = (annee_id or "").replace("an_", "").lower()
        if f"mat_ap_{lvl}" in teachers or f"mat_ap_{lvl}" in DEFAULT_SUBJECT_TEACHERS:
            lookup_key = f"mat_ap_{lvl}"
        else:
            lookup_key = "mat_ap_4ap"
    t = teachers.get(lookup_key) or DEFAULT_SUBJECT_TEACHERS.get(lookup_key)
    if not t:
        return ""
    icon = ""if str(t.get("gender", "F")).upper() == "F"else ""
    if lang == "fr":
        return f"*Préparé par* : {t.get('name_fr') or t.get('name_ar', '')}"
    if lang == "en":
        return f"*Prepared by* : {t.get('name_fr') or t.get('name_ar', '')}"
    return f"*إعداد* : {t.get('name_ar', '')} ({t.get('role', '')})"


def normalize_dz_phone(raw: str) -> str:
    digits = re.sub(r"\D+", "", str(raw or ""))
    if digits.startswith("00213"):
        digits = digits[2:]
    elif len(digits) == 10 and digits.startswith(("05", "06", "07")):
        digits = "213" + digits[1:]
    return digits


class FirestoreDatabase:
    """
    Couche de persistance Cloud Firestore optimisée pour rester à 0 $/mois :
    - Catalogue Drive groupé en 1 document par `(cycle_id, matiere_id)` + cache RAM 15 min.
    - Fichiers clonés stockés dans le document `orders/{order_id}` (1 write par commande).
    - Déduplication webhook atomique via `doc_ref.create(...)`.
    """

    LOCAL_CATALOG_CACHE_PATH = os.getenv("LOCAL_CATALOG_CACHE_PATH", "/tmp/edugen_v4_catalog_cache.json")
    LOCAL_CONFIG_CACHE_PATH = os.getenv("LOCAL_CONFIG_CACHE_PATH", "/tmp/edugen_v4_panel_config.json")

    def __init__(self):
        self.client = None
        self._catalog_mem_cache: Dict[str, Tuple[float, List[Dict[str, Any]]]] = {}
        self._all_files_cache: Tuple[float, List[Dict[str, Any]]] = (0.0, [])
        self._qc_reports_cache: Tuple[float, Dict[str, Dict[str, Any]]] = (0.0, {})
        self._sessions_cache: Tuple[float, List[Dict[str, Any]]] = (0.0, [])
        self._session_mem_cache: Dict[str, Dict[str, Any]] = {}
        self._dedup_mem_cache: Dict[str, float] = {}
        self._learning_mem_cache: Dict[str, Dict[str, Any]] = {}
        self._orders_mem_cache: Dict[int, Dict[str, Any]] = {}
        self._orders_mem_seq: int = 9000
        self._sample_quota_cache: Dict[str, List[str]] = {}
        self._preview_url_cache: Dict[str, Tuple[float, str, str]] = {}
        self._panel_config_cache: Tuple[float, Dict[str, Any]] = (0.0, {})
        self._quota_backoff_until: float = 0.0
        self._load_local_catalog_into_ram()
        self._init_client()

    @staticmethod
    def _is_quota_429(err: Exception) -> bool:
        s = str(err).lower()
        return "429" in s or "resourceexhausted" in s or "quota" in s or "rate limit" in s or "deadlineexceeded" in s or "504" in s

    def _is_firestore_paused(self) -> bool:
        return time.time() < self._quota_backoff_until

    def _trip_quota_breaker(self, err: Exception, cooldown_sec: int = 300) -> None:
        if self._is_quota_429(err):
            self._quota_backoff_until = time.time() + cooldown_sec
            logger.warning(f"Circuit-breaker Firestore activé pour {cooldown_sec}s suite à 429/timeout: {str(err)[:140]}")

    def _load_local_catalog_into_ram(self) -> None:
        try:
            if os.path.exists(self.LOCAL_CATALOG_CACHE_PATH):
                with open(self.LOCAL_CATALOG_CACHE_PATH, "r", encoding="utf-8") as fh:
                    data = json.load(fh)
                files = data.get("files") if isinstance(data, dict) else (data if isinstance(data, list) else [])
                if files:
                    now = time.time()
                    self._all_files_cache = (now, files)
                    by_b: Dict[str, List[Dict[str, Any]]] = {}
                    for r in files:
                        by_b.setdefault(f"{r.get('cycle_id','')}__{r.get('matiere_id','')}", []).append(r)
                    for bk, fl in by_b.items():
                        self._catalog_mem_cache[bk] = (now, fl)
        except Exception as e:
            logger.warning(f"Lecture cache local catalogue ignorée: {e}")

    def _save_local_catalog(self, files: List[Dict[str, Any]]) -> None:
        now = time.time()
        self._all_files_cache = (now, list(files))
        self._catalog_mem_cache.clear()
        by_b: Dict[str, List[Dict[str, Any]]] = {}
        for r in files:
            by_b.setdefault(f"{r.get('cycle_id','')}__{r.get('matiere_id','')}", []).append(r)
        for bk, fl in by_b.items():
            self._catalog_mem_cache[bk] = (now, fl)
        try:
            with open(self.LOCAL_CATALOG_CACHE_PATH, "w", encoding="utf-8") as fh:
                json.dump({"updated_at": int(now), "files": files}, fh, ensure_ascii=False)
        except Exception as e:
            logger.warning(f"Écriture cache local catalogue ignorée: {e}")

    def _init_client(self) -> None:
        if not FIRESTORE_AVAILABLE:
            logger.error("google-cloud-firestore non installé.")
            return
        try:
            creds = _load_service_account_creds()
            kwargs: Dict[str, Any] = {"database": Config.FIRESTORE_DATABASE}
            if Config.FIRESTORE_PROJECT_ID:
                kwargs["project"] = Config.FIRESTORE_PROJECT_ID
            if creds:
                kwargs["credentials"] = creds
            self.client = firestore.Client(**kwargs)
            logger.info(f"Cloud Firestore initialisé (project={self.client.project}, db={Config.FIRESTORE_DATABASE}).")
        except Exception as e:
            logger.error(f"Erreur initialisation Cloud Firestore: {e}")

    def _require(self):
        if self.client is None:
            raise RuntimeError("Client Firestore non initialisé.")
        return self.client

    def mark_event_if_new(self, event_id: str) -> bool:
        """Déduplication webhook 100% RAM (TTL 15 min) : 0 écriture Firestore par message (économise ~60% du quota)."""
        if not event_id:
            return True
        now = time.time()
        # Purge légère si > 2000 entrées
        if len(self._dedup_mem_cache) > 2000:
            cutoff = now - 900.0
            self._dedup_mem_cache = {k: ts for k, ts in self._dedup_mem_cache.items() if ts > cutoff}
        if event_id in self._dedup_mem_cache and (now - self._dedup_mem_cache[event_id]) < 900.0:
            return False
        self._dedup_mem_cache[event_id] = now
        return True

    def get_setting(self, key: str, default: str = "") -> str:
        if self.client is None or self._is_firestore_paused():
            return default
        try:
            doc = self.client.collection("bot_settings").document(key).get(timeout=4.0)
            return str(doc.to_dict().get("value", default)) if doc.exists else default
        except Exception as e:
            self._trip_quota_breaker(e)
            logger.warning(f"get_setting({key}) fallback défaut: {e}")
            return default

    def set_setting(self, key: str, value: str) -> None:
        if self.client is None or self._is_firestore_paused():
            return
        try:
            self.client.collection("bot_settings").document(key).set({"value": value, "updated_at": int(time.time())}, merge=True, timeout=4.0)
        except Exception as e:
            self._trip_quota_breaker(e)
            logger.warning(f"set_setting({key}) ignoré (quota/erreur): {e}")

    def get_payment_mode(self) -> str:
        return self.get_setting("payment_mode", Config.PAYMENT_MODE)

    def set_payment_mode(self, mode: str) -> None:
        self.set_setting("payment_mode", mode.lower())

    def get_admin_conversation_id(self) -> str:
        return self.get_setting("admin_conversation_id", Config.ADMIN_CONVERSATION_ID)

    def set_admin_conversation_id(self, conv_id: str) -> None:
        if conv_id:
            self.set_setting("admin_conversation_id", conv_id)

    def get_panel_config(self, force_refresh: bool = False) -> Dict[str, Any]:
        now = time.time()
        if not force_refresh and self._panel_config_cache[1] and (now - self._panel_config_cache[0]) < 60.0:
            return dict(self._panel_config_cache[1])
        cfg = dict(DEFAULT_PANEL_CONFIG)
        cfg["admin_whatsapp"] = normalize_dz_phone(Config.ADMIN_WHATSAPP)
        # Charger fallback local d'abord
        try:
            if os.path.exists(self.LOCAL_CONFIG_CACHE_PATH):
                with open(self.LOCAL_CONFIG_CACHE_PATH, "r", encoding="utf-8") as fh:
                    local_cfg = json.load(fh)
                if isinstance(local_cfg, dict):
                    for k, v in local_cfg.items():
                        if k in cfg:
                            cfg[k] = v
        except Exception:
            pass
        if self.client is not None and not self._is_firestore_paused():
            try:
                doc = self.client.collection("bot_settings").document("panel_config").get(timeout=4.0)
                if doc.exists:
                    stored = doc.to_dict() or {}
                    for k, v in stored.items():
                        if k in cfg:
                            cfg[k] = v
            except Exception as e:
                self._trip_quota_breaker(e)
                logger.warning(f"Erreur lecture panel_config Firestore (fallback local utilisé): {e}")
                if self._panel_config_cache[1]:
                    return dict(self._panel_config_cache[1])
        # Normaliser la blacklist
        raw_bl = cfg.get("blacklist_phones") or []
        cfg["blacklist_phones"] = sorted({normalize_dz_phone(p) for p in raw_bl if normalize_dz_phone(p)})
        if not cfg.get("admin_whatsapp"):
            cfg["admin_whatsapp"] = normalize_dz_phone(Config.ADMIN_WHATSAPP)
        if not cfg.get("github_repo"):
            cfg["github_repo"] = Config.GITHUB_REPO
        if not cfg.get("github_branch"):
            cfg["github_branch"] = Config.GITHUB_BRANCH
        merged_teachers = dict(DEFAULT_SUBJECT_TEACHERS)
        if isinstance(cfg.get("subject_teachers"), dict):
            merged_teachers.update(cfg["subject_teachers"])
        cfg["subject_teachers"] = merged_teachers
        merged_ad_kws = {k: list(v) for k, v in DEFAULT_AD_SUBJECT_KEYWORDS.items()}
        if isinstance(cfg.get("ad_subject_keywords"), dict):
            for k, v in cfg["ad_subject_keywords"].items():
                if isinstance(v, list):
                    merged_ad_kws[k] = [str(x).strip() for x in v if str(x).strip()]
                elif isinstance(v, str):
                    merged_ad_kws[k] = [x.strip() for x in re.split(r"[,;\n]+", v) if x.strip()]
        cfg["ad_subject_keywords"] = merged_ad_kws
        raw_v4 = str(cfg.get("edugen_v4_folder_id") or "").strip()
        if not raw_v4 or raw_v4 == "145tsrw_0s3z8QoYcWTcnXH6EH0Eyv-Uo":
            cfg["edugen_v4_folder_id"] = extract_drive_folder_id(Config.EDUGEN_V4_FOLDER_ID)
        else:
            cfg["edugen_v4_folder_id"] = extract_drive_folder_id(raw_v4)
        self._panel_config_cache = (now, dict(cfg))
        return cfg

    def save_panel_config(self, updates: Dict[str, Any]) -> Dict[str, Any]:
        cfg = self.get_panel_config(force_refresh=False)
        for k, v in updates.items():
            if k in DEFAULT_PANEL_CONFIG:
                cfg[k] = v
        cfg["blacklist_phones"] = sorted({normalize_dz_phone(p) for p in (cfg.get("blacklist_phones") or []) if normalize_dz_phone(p)})
        cfg["admin_whatsapp"] = normalize_dz_phone(cfg.get("admin_whatsapp") or Config.ADMIN_WHATSAPP)
        cfg["edugen_v4_folder_id"] = extract_drive_folder_id(cfg.get("edugen_v4_folder_id") or Config.EDUGEN_V4_FOLDER_ID)
        cfg["updated_at"] = int(time.time())
        self._panel_config_cache = (time.time(), dict(cfg))
        try:
            with open(self.LOCAL_CONFIG_CACHE_PATH, "w", encoding="utf-8") as fh:
                json.dump(cfg, fh, ensure_ascii=False)
        except Exception:
            pass
        if self.client is not None and not self._is_firestore_paused():
            try:
                self.client.collection("bot_settings").document("panel_config").set(cfg, merge=True, timeout=4.0)
            except Exception as e:
                self._trip_quota_breaker(e)
                logger.warning(f"save_panel_config Firestore (429/erreur, sauvé en local): {e}")
        return cfg

    def mute_phone(self, phone: str, hours: float, human_requested: bool = False, note: str = "") -> None:
        norm = normalize_dz_phone(phone)
        now = int(time.time())
        until = now + int(max(0.0, hours) * 3600)
        payload: Dict[str, Any] = {"muted_until": until, "updated_at": now}
        if human_requested:
            payload["human_requested"] = True
            payload["human_requested_at"] = now
        if note:
            payload["last_user_text"] = note[:200]
        if norm in self._session_mem_cache:
            self._session_mem_cache[norm].update(payload)
        if self.client is not None and not self._is_firestore_paused():
            try:
                self.client.collection("user_sessions").document(norm).set(payload, merge=True)
            except Exception as e:
                self._trip_quota_breaker(e)

    def unmute_phone(self, phone: str) -> None:
        norm = normalize_dz_phone(phone)
        if not norm:
            return
        upd = {"muted_until": 0, "human_handoff_requested": False, "updated_at": int(time.time())}
        if norm in self._session_mem_cache:
            self._session_mem_cache[norm].update(upd)
        if self.client is not None and not self._is_firestore_paused():
            try:
                self.client.collection("user_sessions").document(norm).set(upd, merge=True)
            except Exception as e:
                self._trip_quota_breaker(e)

    def list_all_indexed_files(self, force_refresh: bool = False) -> List[Dict[str, Any]]:
        now = time.time()
        if not force_refresh and self._all_files_cache[0] > 0 and (now - self._all_files_cache[0]) < 1800:
            return list(self._all_files_cache[1])
        if self.client is None or self._is_firestore_paused():
            return list(self._all_files_cache[1])
        out: List[Dict[str, Any]] = []
        try:
            for doc in self.client.collection("drive_catalog_buckets").stream(timeout=5.0):
                d = doc.to_dict() or {}
                for f in (d.get("files") or []):
                    out.append(f)
            self._save_local_catalog(out)
        except Exception as e:
            self._trip_quota_breaker(e)
            logger.warning(f"Erreur list_all_indexed_files (utilisation cache RAM/local): {e}")
            return list(self._all_files_cache[1])
        return out

    def get_all_qc_reports(self, force_refresh: bool = False) -> Dict[str, Dict[str, Any]]:
        now = time.time()
        if not force_refresh and self._qc_reports_cache[0] > 0 and (now - self._qc_reports_cache[0]) < 600:
            return dict(self._qc_reports_cache[1])
        if self.client is None or self._is_firestore_paused():
            return dict(self._qc_reports_cache[1])
        reports: Dict[str, Dict[str, Any]] = {}
        try:
            for doc in self.client.collection("drive_qc_reports").stream(timeout=5.0):
                reports[doc.id] = doc.to_dict() or {}
            self._qc_reports_cache = (now, reports)
        except Exception as e:
            self._trip_quota_breaker(e)
            logger.warning(f"Erreur get_all_qc_reports (cache RAM utilisé): {e}")
            return dict(self._qc_reports_cache[1])
        return reports

    def save_qc_report(self, file_id: str, report: Dict[str, Any]) -> None:
        if not file_id:
            return
        safe_id = re.sub(r"[^A-Za-z0-9_.-]", "_", file_id)[:180]
        cur = dict(self._qc_reports_cache[1])
        cur[safe_id] = report
        self._qc_reports_cache = (time.time(), cur)
        if self.client is not None:
            try:
                self.client.collection("drive_qc_reports").document(safe_id).set(report, merge=True)
            except Exception as e:
                logger.warning(f"save_qc_report Firestore ignoré (429/erreur): {e}")

    def upsert_pedagogical_resources(self, records: List[Dict[str, Any]]) -> int:
        if self.client is None:
            return 0
        buckets: Dict[str, List[Dict[str, Any]]] = {}
        for r in records:
            buckets.setdefault(r.get("category", "AUTRE_RESSOURCE"), []).append(r)
        now = int(time.time())
        batch = self.client.batch()
        for cat, items in buckets.items():
            ref = self.client.collection("pedagogical_resources_buckets").document(cat)
            batch.set(ref, {"category": cat, "files": items[:1500], "count": len(items), "indexed_at": now})
        batch.commit()
        self.set_setting("indexed_pedagogical_resources_total", str(len(records)))
        return len(records)

    def list_pedagogical_resources(self) -> List[Dict[str, Any]]:
        if self.client is None:
            return []
        out: List[Dict[str, Any]] = []
        try:
            for doc in self.client.collection("pedagogical_resources_buckets").stream():
                out.extend((doc.to_dict() or {}).get("files") or [])
        except Exception as e:
            logger.warning(f"Erreur list_pedagogical_resources: {e}")
        return out

    def list_recent_sessions(self, limit: int = 40) -> List[Dict[str, Any]]:
        now = time.time()
        if self._sessions_cache[0] > 0 and (now - self._sessions_cache[0]) < 30.0:
            return list(self._sessions_cache[1])[:limit]
        if self.client is None or self._is_firestore_paused():
            return list(self._sessions_cache[1])[:limit]
        try:
            docs = (
                self.client.collection("user_sessions")
                .order_by("updated_at", direction=firestore.Query.DESCENDING)
                .limit(limit)
                .stream(timeout=5.0)
            )
            out = []
            for d in docs:
                item = d.to_dict() or {}
                item["phone"] = item.get("phone") or d.id
                out.append(item)
            self._sessions_cache = (now, out)
            return out
        except Exception as e:
            self._trip_quota_breaker(e)
            logger.warning(f"Erreur list_recent_sessions (cache utilisé): {e}")
            return list(self._sessions_cache[1])[:limit]

    # ---------- Catalogue Drive en Buckets shardés (< 1 Mo garanti par document Firestore) ----------
    def clear_all_indexed_files(self, clear_qc: bool = True, clear_preview_cache: bool = True) -> Dict[str, Any]:
        """Supprime l'ancien index (RAM + disque local immédiatement, puis Firestore best-effort sans bloquer sur 429)."""
        deleted: Dict[str, Any] = {"buckets": 0, "qc_reports": 0, "preview_cache": 0, "locked_previews": 0, "firestore_quota_429": False}
        self._catalog_mem_cache.clear()
        self._all_files_cache = (time.time(), [])
        if clear_qc:
            self._qc_reports_cache = (time.time(), {})
        try:
            if os.path.exists(self.LOCAL_CATALOG_CACHE_PATH):
                os.remove(self.LOCAL_CATALOG_CACHE_PATH)
        except OSError:
            pass

        if self.client is None or self._is_firestore_paused():
            deleted["firestore_quota_429"] = self._is_firestore_paused()
            return deleted
        fs = self.client

        def _wipe_collection(col_name: str) -> int:
            refs = [doc.reference for doc in fs.collection(col_name).stream()]
            for i in range(0, len(refs), 25):
                batch = fs.batch()
                for ref in refs[i:i + 25]:
                    batch.delete(ref)
                batch.commit()
                if i + 25 < len(refs):
                    time.sleep(0.25)
            return len(refs)

        try:
            deleted["buckets"] = _wipe_collection("drive_catalog_buckets")
            if clear_qc:
                deleted["qc_reports"] = _wipe_collection("drive_qc_reports")
            if clear_preview_cache:
                deleted["preview_cache"] = _wipe_collection("drive_zernio_preview_cache")
                deleted["locked_previews"] = _wipe_collection("user_locked_previews")
            self.set_setting("indexed_files_total", "0")
        except Exception as e:
            if self._is_quota_429(e):
                deleted["firestore_quota_429"] = True
                logger.warning(f"clear_all_indexed_files: quota Firestore 429 atteint (cache local vidé, poursuite OK): {e}")
            else:
                logger.warning(f"clear_all_indexed_files erreur Firestore: {e}")
        return deleted

    def upsert_indexed_files(self, records: List[Dict[str, Any]], replace_all: bool = False) -> Tuple[int, str]:
        """Sauvegarde toujours en RAM + cache local JSON (0 quota), puis synchronise Firestore best-effort (sans crash 429)."""
        compact_all: List[Dict[str, Any]] = []
        buckets: Dict[str, List[Dict[str, Any]]] = {}
        for r in records:
            compact = {
                "file_id": r["file_id"],
                "file_name": r["file_name"],
                "mime_type": r.get("mime_type", ""),
                "size_bytes": int(r.get("size_bytes") or 0),
                "cycle_id": r["cycle_id"],
                "matiere_id": r["matiere_id"],
                "level_code": r.get("level_code", ""),
                "macro_unit": r.get("macro_unit", ""),
                "micro_seq": r.get("micro_seq", ""),
                "resource_code": r.get("resource_code", "02"),
                "folder_id": r.get("folder_id", ""),
                "folder_path": r.get("folder_path", ""),
            }
            compact_all.append(compact)
            key = f"{compact['cycle_id']}__{compact['matiere_id']}"
            buckets.setdefault(key, []).append(compact)

        # Fusion ou remplacement propre dans le cache RAM + disque local (instantané, 0 quota Firestore)
        if replace_all or not self._all_files_cache[1]:
            merged_all = compact_all
        else:
            updated_keys = set(buckets.keys())
            kept = [x for x in self._all_files_cache[1] if f"{x.get('cycle_id','')}__{x.get('matiere_id','')}" not in updated_keys]
            merged_all = kept + compact_all
        self._save_local_catalog(merged_all)

        if self.client is None or not compact_all:
            return len(compact_all), "local_only"
        if self._is_firestore_paused():
            return len(compact_all), "quota_429_local_cache_active"

        fs = self.client
        now = int(time.time())
        chunk_size = 400
        pending_writes: List[Tuple[str, Dict[str, Any]]] = []
        for bkey, flist in buckets.items():
            parts = [flist[i:i + chunk_size] for i in range(0, len(flist), chunk_size)] or [[]]
            for idx, part in enumerate(parts):
                doc_id = bkey if idx == 0 else f"{bkey}__p{idx + 1}"
                pending_writes.append((doc_id, {"base_key": bkey, "files": part, "count": len(part), "indexed_at": now}))

        try:
            # Zéro .stream() ici : uniquement des écritures directes par lots espacés (économise 100% des lectures)
            for i in range(0, len(pending_writes), 20):
                batch = fs.batch()
                for did, data in pending_writes[i:i + 20]:
                    batch.set(fs.collection("drive_catalog_buckets").document(did), data)
                batch.commit()
                if i + 20 < len(pending_writes):
                    time.sleep(0.25)
            self.set_setting("indexed_files_total", str(len(merged_all)))
            return len(compact_all), "firestore_synced"
        except Exception as e:
            self._trip_quota_breaker(e)
            if self._is_quota_429(e):
                logger.warning(f"Firestore 429 pendant upsert_indexed_files — catalogue actif en cache local ({len(compact_all)} fiches): {e}")
                return len(compact_all), "quota_429_local_cache_active"
            logger.warning(f"Erreur sync Firestore upsert_indexed_files (catalogue actif en cache local): {e}")
            return len(compact_all), f"local_cache_fallback:{str(e)[:80]}"

    def count_indexed_files(self, force_recount: bool = False) -> int:
        if not force_recount and self._all_files_cache[0] > 0:
            return len(self._all_files_cache[1])
        if not force_recount:
            cached = self.get_setting("indexed_files_total", "")
            if cached.isdigit():
                return int(cached)
        if self.client is None:
            return len(self._all_files_cache[1])
        try:
            total = 0
            for doc in self.client.collection("drive_catalog_buckets").stream():
                total += int((doc.to_dict() or {}).get("count", 0))
            return total
        except Exception:
            return len(self._all_files_cache[1])

    def _get_bucket_files(self, cycle_id: str, matiere_id: str) -> List[Dict[str, Any]]:
        bkey = f"{cycle_id}__{matiere_id}"
        cached = self._catalog_mem_cache.get(bkey)
        if cached and (time.time() - cached[0]) < 1800:  # Cache RAM 30 min
            return cached[1]
        if self.client is None:
            return []
        try:
            fs = self.client
            files: List[Dict[str, Any]] = []
            doc = fs.collection("drive_catalog_buckets").document(bkey).get()
            if doc.exists:
                files.extend((doc.to_dict() or {}).get("files", []))
            part_idx = 2
            while part_idx <= 20:
                pdoc = fs.collection("drive_catalog_buckets").document(f"{bkey}__p{part_idx}").get()
                if not pdoc.exists:
                    break
                files.extend((pdoc.to_dict() or {}).get("files", []))
                part_idx += 1
            self._catalog_mem_cache[bkey] = (time.time(), files)
            return files
        except Exception as e:
            logger.warning(f"_get_bucket_files({bkey}) fallback cache: {e}")
            return cached[1] if cached else []

    def query_indexed_files(
        self, cycle_id: str, matiere_id: str, level_code: str,
        resource_codes: Optional[List[str]] = None, custom_filter: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        if matiere_id == "mat_all_ap":
            target_mats = PRIMAIRE_GENERALISTE_MATIERES_BY_LEVEL.get(level_code.upper(), PRIMAIRE_GENERALISTE_MATIERES_BY_LEVEL["4AP"])
            rows: List[Dict[str, Any]] = []
            for tm in target_mats:
                rows.extend(self._get_bucket_files(cycle_id, tm))
        else:
            rows = list(self._get_bucket_files(cycle_id, matiere_id))

        lvl_up = (level_code or "").upper()
        if lvl_up and not lvl_up.startswith("ALL_"):
            rows = [r for r in rows if str(r.get("level_code", "")).upper() == lvl_up]
        elif cycle_id == "cycle_primaire" and matiere_id in ("mat_francais", "mat_amazigh"):
            rows = [r for r in rows if str(r.get("level_code", "")).upper() in ("4AP", "5AP")]

        if resource_codes:
            res_set = set(resource_codes)
            rows = [r for r in rows if r.get("resource_code", "02") in res_set]
            if res_set == {"02"}:
                _non_fiche_re = re.compile(r"(flashcard|examen|examens|devoir|composition|progression|tadarouj|sequence_map|teacher_log|cahier_prof|^0[01]_|\.pptx$|00\s*-|01\s*-|04\s*-|05\s*-|06\s*-|07\s*-)", re.I)
                rows = [
                    r for r in rows
                    if not _non_fiche_re.search(f"{r.get('folder_path','')} {r.get('macro_unit','')} {r.get('file_name','')}")
                ]

        rows.sort(key=lambda r: (r.get("matiere_id", ""), r.get("level_code", ""), r.get("macro_unit", ""), r.get("micro_seq", ""), r.get("file_name", "")))

        if custom_filter and rows:
            cf_norm = custom_filter.strip().lower()
            num_match = re.search(r"(\d+)", cf_norm)
            filtered = []
            for r in rows:
                hay = f"{r.get('macro_unit','')} {r.get('micro_seq','')} {r.get('file_name','')}".lower()
                if cf_norm in hay:
                    filtered.append(r)
                elif num_match:
                    n = num_match.group(1)
                    if any(p in hay for p in (f"projet {n}", f"p{n}", f"unit {n}", f"u{n}", f"sequence {n}", f"séquence {n}", f"s{n}", f"الوحدة {n}", f"المقطع {n}")):
                        filtered.append(r)
            if filtered:
                return filtered
        return rows

    def get_cached_preview_url(self, drive_file_id: str, max_age_days: int = Config.ZERNIO_MEDIA_TTL_DAYS) -> Optional[Tuple[str, str]]:
        now = time.time()
        mem = self._preview_url_cache.get(drive_file_id)
        if mem and mem[0] > now - (max_age_days * 86400):
            return mem[1], mem[2]
        if self.client is None or self._is_firestore_paused():
            return None
        try:
            doc = self.client.collection("drive_zernio_preview_cache").document(drive_file_id).get(timeout=4.0)
            if not doc.exists:
                return None
            d = doc.to_dict() or {}
            if int(d.get("uploaded_at", 0)) > int(now) - (max_age_days * 86400):
                url, fn = d.get("public_url", ""), d.get("filename", "")
                self._preview_url_cache[drive_file_id] = (float(d.get("uploaded_at", now)), url, fn)
                return url, fn
        except Exception as e:
            self._trip_quota_breaker(e)
        return None

    def set_cached_preview_url(self, drive_file_id: str, public_url: str, filename: str) -> None:
        now = time.time()
        self._preview_url_cache[drive_file_id] = (now, public_url, filename)
        if self.client is None or self._is_firestore_paused():
            return
        try:
            self.client.collection("drive_zernio_preview_cache").document(drive_file_id).set(
                {"public_url": public_url, "filename": filename, "uploaded_at": int(now)}, timeout=4.0
            )
        except Exception as e:
            self._trip_quota_breaker(e)

    def get_user_sample_history(self, phone: str) -> List[str]:
        if phone in self._sample_quota_cache:
            return list(self._sample_quota_cache[phone])
        if self.client is not None and not self._is_firestore_paused():
            try:
                doc = self.client.collection("user_sample_quotas").document(phone).get(timeout=4.0)
                if doc.exists:
                    sent = list((doc.to_dict() or {}).get("sent_file_ids") or [])
                    self._sample_quota_cache[phone] = sent
                    return list(sent)
            except Exception as e:
                self._trip_quota_breaker(e)
        self._sample_quota_cache[phone] = []
        return []

    def allocate_free_sample_file(
        self, phone: str, candidate_files: List[Dict[str, Any]], max_samples: int = Config.MAX_FREE_SAMPLES_PER_USER
    ) -> Tuple[Optional[Dict[str, Any]], int, bool]:
        """Alloue un échantillon .docx depuis Drive en limitant strictement à `max_samples` (3) par personne."""
        sent_ids = self.get_user_sample_history(phone)
        if len(sent_ids) >= max_samples:
            return None, len(sent_ids), True
        if not candidate_files:
            return None, len(sent_ids), False

        real_pool = [c for c in candidate_files if not str(c.get("file_id", "")).startswith(("DEMO_", "CURR_"))] or candidate_files
        # Priorité absolue aux fichiers Word (.docx) ou Google Docs < 3,8 Mo (limite upload-direct Zernio = 4 Mo)
        docx_all = [
            c for c in real_pool
            if str(c.get("file_name", "")).lower().endswith(".docx")
            or c.get("mime_type") in (
                "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                "application/vnd.google-apps.document",
            )
        ] or real_pool
        docx_under_limit = [c for c in docx_all if int(c.get("size_bytes") or 0) <= 3_800_000]
        docx_pool = docx_under_limit or docx_all

        unseen = [c for c in docx_pool if c.get("file_id") not in sent_ids]
        chosen = random.choice(unseen if unseen else docx_pool)
        sent_ids.append(str(chosen.get("file_id") or ""))
        self._sample_quota_cache[phone] = sent_ids

        if self.client is not None and not self._is_firestore_paused():
            try:
                self.client.collection("user_sample_quotas").document(phone).set(
                    {"phone": phone, "sent_file_ids": sent_ids, "count": len(sent_ids), "updated_at": int(time.time())},
                    merge=True, timeout=4.0,
                )
            except Exception as e:
                self._trip_quota_breaker(e)
        return {"file_id": chosen["file_id"], "file_name": chosen["file_name"]}, len(sent_ids), False

    def reset_user_sample_quota(self, phone: str) -> None:
        self._sample_quota_cache.pop(phone, None)
        if self.client is not None and not self._is_firestore_paused():
            try:
                self.client.collection("user_sample_quotas").document(phone).delete()
            except Exception as e:
                self._trip_quota_breaker(e)

    def get_or_lock_preview_file(self, phone: str, lock_scope: str, candidate_files: List[Dict[str, Any]]) -> Tuple[Optional[Dict[str, Any]], int]:
        chosen, count, _ = self.allocate_free_sample_file(phone, candidate_files)
        return chosen, count

    # ---------- Sessions (avec lang + cache RAM résilient 429) ----------
    def get_session(self, phone: str, conversation_id: str = "") -> Dict[str, Any]:
        now = int(time.time())
        cached = self._session_mem_cache.get(phone)
        if cached and (self.client is None or self._is_firestore_paused() or (now - int(cached.get("_cached_at", 0))) < 300):
            if conversation_id:
                cached["conversation_id"] = conversation_id
            return dict(cached)
        if self.client is not None and not self._is_firestore_paused():
            try:
                ref = self.client.collection("user_sessions").document(phone)
                doc = ref.get(timeout=4.0)
                if not doc.exists:
                    sess = {
                        "phone": phone, "conversation_id": conversation_id, "state": "WELCOME",
                        "lang": "ar", "draft_item": {}, "cart": [], "email": "", "pending_order_id": 0,
                        "reminder_stage": 0, "flash_discount_active": 0, "last_user_msg_at": now,
                        "last_welcome_at": 0, "muted_until": 0, "human_requested": False,
                        "human_requested_at": 0, "last_user_text": "", "updated_at": now,
                    }
                    try:
                        ref.set(sess, timeout=4.0)
                    except Exception as e:
                        self._trip_quota_breaker(e)
                    sess["is_new_session"] = True
                    self._session_mem_cache[phone] = dict(sess)
                    return sess
                d = doc.to_dict() or {}
                conv_id = conversation_id or d.get("conversation_id", "")
                if conversation_id and conversation_id != d.get("conversation_id"):
                    try:
                        ref.update({"conversation_id": conversation_id}, timeout=4.0)
                    except Exception as e:
                        self._trip_quota_breaker(e)
                sess = {
                    "phone": phone, "conversation_id": conv_id, "state": d.get("state", "WELCOME"),
                    "lang": d.get("lang", "ar"),
                    "draft_item": d.get("draft_item") or {}, "cart": d.get("cart") or [],
                    "email": d.get("email", ""), "pending_order_id": int(d.get("pending_order_id", 0)),
                    "reminder_stage": int(d.get("reminder_stage", 0)),
                    "flash_discount_active": int(d.get("flash_discount_active", 0)),
                    "last_user_msg_at": int(d.get("last_user_msg_at", now)),
                    "last_welcome_at": int(d.get("last_welcome_at", 0)),
                    "muted_until": int(d.get("muted_until", 0)),
                    "human_requested": bool(d.get("human_requested", False)),
                    "human_requested_at": int(d.get("human_requested_at", 0)),
                    "last_user_text": str(d.get("last_user_text", "")),
                    "is_new_session": False,
                }
                sess["_cached_at"] = now
                self._session_mem_cache[phone] = dict(sess)
                return sess
            except Exception as e:
                self._trip_quota_breaker(e)
                logger.warning(f"get_session({phone}) fallback RAM: {e}")

        if cached:
            if conversation_id:
                cached["conversation_id"] = conversation_id
            return dict(cached)
        sess = {
            "phone": phone, "conversation_id": conversation_id, "state": "WELCOME",
            "lang": "ar", "draft_item": {}, "cart": [], "email": "", "pending_order_id": 0,
            "reminder_stage": 0, "flash_discount_active": 0, "last_user_msg_at": now,
            "last_welcome_at": 0, "muted_until": 0, "human_requested": False,
            "human_requested_at": 0, "last_user_text": "", "updated_at": now, "is_new_session": True,
        }
        self._session_mem_cache[phone] = dict(sess)
        return sess

    def update_session(
        self, phone: str, state: Optional[str] = None, draft_item: Optional[Dict[str, Any]] = None,
        cart: Optional[List[Dict[str, Any]]] = None, email: Optional[str] = None,
        conversation_id: Optional[str] = None, pending_order_id: Optional[int] = None,
        reset_reminder: bool = True, flash_discount_active: Optional[int] = None,
        last_welcome_at: Optional[int] = None, last_user_text: Optional[str] = None,
        lang: Optional[str] = None,
    ) -> None:
        cur = self.get_session(phone)
        now = int(time.time())
        updates: Dict[str, Any] = {
            "phone": phone,
            "conversation_id": conversation_id or cur["conversation_id"],
            "state": state if state is not None else cur["state"],
            "lang": lang if lang in ("ar", "fr", "en") else cur.get("lang", "ar"),
            "draft_item": draft_item if draft_item is not None else cur["draft_item"],
            "cart": cart if cart is not None else cur["cart"],
            "email": email if email is not None else cur["email"],
            "pending_order_id": pending_order_id if pending_order_id is not None else cur["pending_order_id"],
            "reminder_stage": 0 if reset_reminder else cur["reminder_stage"],
            "flash_discount_active": flash_discount_active if flash_discount_active is not None else cur["flash_discount_active"],
            "last_user_msg_at": now if reset_reminder else cur["last_user_msg_at"],
            "last_welcome_at": last_welcome_at if last_welcome_at is not None else cur.get("last_welcome_at", 0),
            "last_user_text": last_user_text[:200] if last_user_text is not None else cur.get("last_user_text", ""),
            "muted_until": cur.get("muted_until", 0),
            "human_requested": cur.get("human_requested", False),
            "human_requested_at": cur.get("human_requested_at", 0),
            "updated_at": now,
        }
        mem_copy = dict(updates)
        mem_copy["_cached_at"] = now
        self._session_mem_cache[phone] = mem_copy
        if self.client is not None and not self._is_firestore_paused():
            try:
                self.client.collection("user_sessions").document(phone).set(updates, merge=True, timeout=4.0)
            except Exception as e:
                self._trip_quota_breaker(e)
                logger.warning(f"update_session({phone}) fallback RAM: {e}")

    # ---------- Relances (appelées par Cloud Scheduler -> POST /cron/relances) ----------
    def get_sessions_due_for_relance(self, force_all: bool = False) -> List[Tuple[Dict[str, Any], int]]:
        now = int(time.time())
        s1_sec, s2_sec = Config.RELANCE_STAGE_1_MINUTES * 60, Config.RELANCE_STAGE_2_MINUTES * 60
        window_24h = 23 * 3600 + 30 * 60
        due: List[Tuple[Dict[str, Any], int]] = []

        # Rule 03 & 05: Wave 1 à 2h, Wave 2 à 16h (post-RIP) ou fenêtre soir 20:30 UTC+1 (Sam-Mar), arrêt après Wave 2
        if self.client is None or self._is_firestore_paused():
            return due
        is_evening = _is_algeria_evening_prep_window(now)
        q = self.client.collection("user_sessions").where("state", "in", ["PREVIEW_SHOWN", "SELECT_SUPPLEMENTS", "CART_MENU", "WAIT_RECEIPT"])
        for doc in q.stream():
            r = doc.to_dict() or {}
            stage = int(r.get("reminder_stage", 0))
            if stage >= 2 or not r.get("conversation_id"):
                continue
            elapsed = now - int(r.get("last_user_msg_at") or r.get("updated_at") or now)
            if elapsed > window_24h and not force_all:
                continue
            if force_all:
                target = min(2, stage + 1)
            elif stage == 0 and elapsed >= s1_sec:
                target = 1
            elif stage == 1 and (
                (r.get("state") == "WAIT_RECEIPT" and elapsed >= s2_sec)
                or (r.get("state") != "WAIT_RECEIPT" and is_evening and elapsed >= 12 * 3600)
                or elapsed >= 22 * 3600
            ):
                target = 2
            else:
                target = 0
            if target > 0:
                due.append((r, target))
        return due

    def mark_relance_stage_sent(self, phone: str, stage: int) -> None:
        now = int(time.time())
        if phone in self._session_mem_cache:
            self._session_mem_cache[phone]["reminder_stage"] = stage
            self._session_mem_cache[phone]["updated_at"] = now
        if self.client is not None and not self._is_firestore_paused():
            try:
                self.client.collection("user_sessions").document(phone).update({"reminder_stage": stage, "updated_at": now})
                self.client.collection("bot_settings").document("stats_counters").set({f"relance_stage_{stage}_sent": firestore.Increment(1)}, merge=True)
            except Exception as e:
                self._trip_quota_breaker(e)

    def get_relance_stats(self) -> Dict[str, int]:
        c: Dict[str, Any] = {}
        if self.client is not None and not self._is_firestore_paused():
            try:
                counters_doc = self.client.collection("bot_settings").document("stats_counters").get(timeout=4.0)
                c = counters_doc.to_dict() if counters_doc.exists else {}
            except Exception as e:
                self._trip_quota_breaker(e)
                c = {}
        return {
            "relance_stage_1_sent": int(c.get("relance_stage_1_sent", 0)),
            "relance_stage_2_sent": int(c.get("relance_stage_2_sent", 0)),
            "orders_delivered": int(c.get("orders_delivered", 0)),
            "support_actions_completed": int(c.get("support_actions_completed", 0)),
            "indexed_files": self.count_indexed_files(),
        }

    # ---------- Anti-fraude reçus ----------
    def is_receipt_already_used(self, receipt_hash: str, transaction_id: str) -> bool:
        if not hasattr(self, "_used_receipts_mem"):
            self._used_receipts_mem: set = set()
        if receipt_hash and receipt_hash in self._used_receipts_mem:
            return True
        if transaction_id and transaction_id != "UNKNOWN" and f"tx:{transaction_id}" in self._used_receipts_mem:
            return True
        if self.client is not None and not self._is_firestore_paused():
            try:
                if receipt_hash and self.client.collection("used_receipts").document(receipt_hash).get().exists:
                    return True
                if transaction_id and transaction_id != "UNKNOWN":
                    safe_tx = re.sub(r"[^A-Za-z0-9_.-]", "_", transaction_id)[:120]
                    if self.client.collection("used_tx_ids").document(safe_tx).get().exists:
                        return True
            except Exception as e:
                self._trip_quota_breaker(e)
        return False

    def register_used_receipt(self, receipt_hash: str, transaction_id: str, order_id: int, phone: str) -> None:
        if not hasattr(self, "_used_receipts_mem"):
            self._used_receipts_mem = set()
        if receipt_hash:
            self._used_receipts_mem.add(receipt_hash)
        if transaction_id and transaction_id != "UNKNOWN":
            self._used_receipts_mem.add(f"tx:{transaction_id}")
        if self.client is not None and not self._is_firestore_paused():
            try:
                now = int(time.time())
                self.client.collection("used_receipts").document(receipt_hash).set({"order_id": order_id, "phone": phone, "tx": transaction_id, "created_at": now})
                if transaction_id and transaction_id != "UNKNOWN":
                    safe_tx = re.sub(r"[^A-Za-z0-9_.-]", "_", transaction_id)[:120]
                    self.client.collection("used_tx_ids").document(safe_tx).set({"order_id": order_id, "phone": phone, "hash": receipt_hash, "created_at": now})
            except Exception as e:
                self._trip_quota_breaker(e)

    # ---------- Commandes & Fichiers Clonés ----------
    def _next_order_id(self) -> int:
        fs = self._require()
        counter_ref = fs.collection("bot_settings").document("order_counter")

        @firestore.transactional
        def _txn(transaction):
            snap = counter_ref.get(transaction=transaction)
            cur = int((snap.to_dict() or {}).get("seq", 1000)) if snap.exists else 1000
            nxt = cur + 1
            transaction.set(counter_ref, {"seq": nxt}, merge=True)
            return nxt

        return _txn(fs.transaction())

    def create_order(
        self, phone: str, conversation_id: str, email: str, cart: List[Dict[str, Any]],
        total_dzd: int, status: str, receipt_url: str, receipt_hash: str, transaction_id: str, ai_report: Dict[str, Any],
    ) -> int:
        if self.client is not None and not self._is_firestore_paused():
            try:
                order_id = self._next_order_id()
                rec = {
                    "order_id": order_id, "phone": phone, "conversation_id": conversation_id, "email": email,
                    "cart": cart, "total_dzd": total_dzd, "status": status, "receipt_url": receipt_url,
                    "receipt_hash": receipt_hash, "transaction_id": transaction_id, "ai_report": ai_report,
                    "cloned_folder_id": "", "cloned_folder_url": "", "cloned_files": [],
                    "created_at": int(time.time()), "delivered_at": 0,
                }
                self.client.collection("orders").document(str(order_id)).set(rec)
                self._orders_mem_cache[order_id] = rec
                return order_id
            except Exception as e:
                self._trip_quota_breaker(e)
        self._orders_mem_seq += 1
        order_id = self._orders_mem_seq
        self._orders_mem_cache[order_id] = {
            "order_id": order_id, "phone": phone, "conversation_id": conversation_id, "email": email,
            "cart": cart, "total_dzd": total_dzd, "status": status, "receipt_url": receipt_url,
            "receipt_hash": receipt_hash, "transaction_id": transaction_id, "ai_report": ai_report,
            "cloned_folder_id": "", "cloned_folder_url": "", "cloned_files": [],
            "created_at": int(time.time()), "delivered_at": 0,
        }
        return order_id

    def get_order(self, order_id: int) -> Optional[Dict[str, Any]]:
        if order_id in self._orders_mem_cache:
            return dict(self._orders_mem_cache[order_id])
        if self.client is not None and not self._is_firestore_paused():
            try:
                doc = self.client.collection("orders").document(str(order_id)).get()
                if doc.exists:
                    d = doc.to_dict()
                    self._orders_mem_cache[order_id] = d
                    return d
            except Exception as e:
                self._trip_quota_breaker(e)
        return None

    def get_latest_delivered_order(self, phone: str) -> Optional[Dict[str, Any]]:
        sess = self.get_session(phone)
        last_oid = int(sess.get("last_delivered_order_id", 0))
        if last_oid:
            return self.get_order(last_oid)
        if self.client is not None and not self._is_firestore_paused():
            try:
                sess_doc = self.client.collection("user_sessions").document(phone).get()
                if sess_doc.exists:
                    last_oid = int((sess_doc.to_dict() or {}).get("last_delivered_order_id", 0))
                    return self.get_order(last_oid) if last_oid else None
            except Exception as e:
                self._trip_quota_breaker(e)
        return None

    def update_order_email(self, order_id: int, email: str) -> None:
        if order_id in self._orders_mem_cache:
            self._orders_mem_cache[order_id]["email"] = email
        if self.client is not None and not self._is_firestore_paused():
            try:
                self.client.collection("orders").document(str(order_id)).update({"email": email})
            except Exception as e:
                self._trip_quota_breaker(e)

    def update_order_status(
        self, order_id: int, status: str, cloned_folder_id: str = "", cloned_folder_url: str = "",
        cloned_files: Optional[List[Dict[str, str]]] = None, phone: str = "",
    ) -> None:
        updates: Dict[str, Any] = {"status": status}
        if status == "DELIVERED":
            updates["delivered_at"] = int(time.time())
        if cloned_folder_id:
            updates["cloned_folder_id"] = cloned_folder_id
            updates["cloned_folder_url"] = cloned_folder_url
        if cloned_files is not None:
            updates["cloned_files"] = cloned_files[:300]
        if order_id in self._orders_mem_cache:
            self._orders_mem_cache[order_id].update(updates)
        if self.client is not None and not self._is_firestore_paused():
            try:
                self.client.collection("orders").document(str(order_id)).update(updates)
                if status == "DELIVERED":
                    self.client.collection("bot_settings").document("stats_counters").set({"orders_delivered": firestore.Increment(1)}, merge=True)
                    if phone:
                        self.client.collection("user_sessions").document(phone).set({"last_delivered_order_id": order_id}, merge=True)
            except Exception as e:
                self._trip_quota_breaker(e)


    def save_learning_item(self, item: Dict[str, Any]) -> Dict[str, Any]:
        iid = str(item.get("id") or f"lrn_{uuid.uuid4().hex[:10]}")
        now = int(time.time())
        rec = {
            "id": iid,
            "kind": str(item.get("kind") or "few_shot"),
            "status": str(item.get("status") or "pending"),
            "source": str(item.get("source") or "live"),
            "question": strip_emojis_pro(str(item.get("question") or ""))[:320],
            "bad_reply": strip_emojis_pro(str(item.get("bad_reply") or ""))[:320],
            "ideal_reply": strip_emojis_pro(str(item.get("ideal_reply") or ""))[:400],
            "error_type": str(item.get("error_type") or "")[:80],
            "keywords": item.get("keywords") or [],
            "lang": str(item.get("lang") or "fr"),
            "created_at": int(item.get("created_at") or now),
            "updated_at": now,
        }
        self._learning_mem_cache[iid] = rec
        if self.client is not None and not self._is_firestore_paused():
            try:
                self.client.collection("learning_items").document(iid).set(rec, merge=True, timeout=4.0)
            except Exception as e:
                self._trip_quota_breaker(e)
        return rec

    def list_learning_items(self, status: Optional[str] = None, limit: int = 100) -> List[Dict[str, Any]]:
        if not self._learning_mem_cache and self.client is not None and not self._is_firestore_paused():
            try:
                for doc in self.client.collection("learning_items").stream(timeout=5.0):
                    d = doc.to_dict() or {}
                    if d.get("id"):
                        self._learning_mem_cache[d["id"]] = d
            except Exception as e:
                self._trip_quota_breaker(e)
        items = list(self._learning_mem_cache.values())
        if status and status != "ALL":
            items = [x for x in items if x.get("status") == status]
        items.sort(key=lambda x: -int(x.get("updated_at") or x.get("created_at") or 0))
        return items[:limit]

    def update_learning_status(self, item_id: str, status: str, ideal_reply: Optional[str] = None) -> Optional[Dict[str, Any]]:
        items = {x["id"]: x for x in self.list_learning_items(limit=500)}
        rec = items.get(item_id)
        if not rec:
            return None
        rec["status"] = status
        if ideal_reply is not None and ideal_reply.strip():
            rec["ideal_reply"] = strip_emojis_pro(ideal_reply)[:400]
        rec["updated_at"] = int(time.time())
        return self.save_learning_item(rec)

    def log_support_ticket(self, phone: str, order_id: int, request_text: str, action_taken: str, files_modified: int) -> None:
        if self.client is not None and not self._is_firestore_paused():
            try:
                self.client.collection("support_tickets").add(
                    {"phone": phone, "order_id": order_id, "request_text": request_text[:500], "action_taken": action_taken, "files_modified": files_modified, "created_at": int(time.time())}
                )
                self.client.collection("bot_settings").document("stats_counters").set({"support_actions_completed": firestore.Increment(1)}, merge=True)
            except Exception as e:
                self._trip_quota_breaker(e)

    def close(self) -> None:
        pass



class NeonPostgresDatabase:
    """
    Backend PostgreSQL Serverless (Neon.tech) 100% compatible avec l'interface FirestoreDatabase.
    - Zéro quota journalier 429 (1 Go gratuit par projet Neon, requêtes illimitées).
    - Auto-création du schéma SQL au démarrage (aucune migration manuelle).
    - Cache RAM léger pour config & catalogue + reconnexion automatique (Neon scale-to-zero).
    """

    backend_name = "neon_postgres"

    def __init__(self, dsn: str):
        self.dsn = dsn
        self.client = True  # Compatibilité avec les checks `if db.client is not None:`
        self._lock = threading.RLock()
        self._dedup_mem_cache: Dict[str, float] = {}
        self._panel_config_cache: Tuple[float, Dict[str, Any]] = (0.0, {})
        self._all_files_cache: Tuple[float, List[Dict[str, Any]]] = (0.0, [])
        self._catalog_mem_cache: Dict[str, Tuple[float, List[Dict[str, Any]]]] = {}
        self._sample_quota_cache: Dict[str, List[str]] = {}
        self._preview_url_cache: Dict[str, Tuple[float, str, str]] = {}
        self._session_mem_cache: Dict[str, Dict[str, Any]] = {}
        self._pool = None
        self._init_pool()
        self._init_schema()

    def _is_firestore_paused(self) -> bool:
        return False

    def _normalized_dsn(self) -> str:
        dsn = self.dsn
        if "sslmode=" not in dsn and "localhost" not in dsn and "127.0.0.1" not in dsn:
            sep = "&" if "?" in dsn else "?"
            dsn = f"{dsn}{sep}sslmode=require"
        return dsn

    def _init_pool(self) -> None:
        if pg_pool is None:
            return
        try:
            self._pool = pg_pool.ThreadedConnectionPool(1, 8, dsn=self._normalized_dsn(), connect_timeout=10)
        except Exception as e:
            logger.error(f"Erreur création ThreadedConnectionPool Neon: {e}")
            self._pool = None

    def close(self) -> None:
        if self._pool is not None:
            try:
                self._pool.closeall()
            except Exception:
                pass
            self._pool = None

    @contextmanager
    def _conn(self):
        """Emprunte une connexion du pool Neon (avec reconnexion transparente si Neon a mis la connexion en veille)."""
        conn = None
        from_pool = False
        try:
            if self._pool is not None:
                conn = self._pool.getconn()
                from_pool = True
                # Vérifier que la connexion n'est pas fermée par Neon scale-to-zero
                if getattr(conn, "closed", 0) != 0:
                    try:
                        self._pool.putconn(conn, close=True)
                    except Exception:
                        pass
                    conn = self._pool.getconn()
            else:
                conn = psycopg2.connect(self._normalized_dsn(), connect_timeout=10)
            yield conn
            conn.commit()
        except Exception:
            if conn is not None:
                try:
                    conn.rollback()
                except Exception:
                    pass
                if from_pool and self._pool is not None:
                    try:
                        self._pool.putconn(conn, close=True)
                    except Exception:
                        pass
                    conn = None
                    from_pool = False
            raise
        finally:
            if conn is not None:
                if from_pool and self._pool is not None:
                    try:
                        self._pool.putconn(conn)
                    except Exception:
                        pass
                else:
                    try:
                        conn.close()
                    except Exception:
                        pass

    def _init_schema(self) -> None:
        ddl = """
        CREATE TABLE IF NOT EXISTS kv_settings (
            key TEXT PRIMARY KEY,
            value_json JSONB NOT NULL,
            updated_at BIGINT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS drive_catalog (
            file_id TEXT PRIMARY KEY,
            cycle_id TEXT NOT NULL,
            matiere_id TEXT NOT NULL,
            level_code TEXT NOT NULL,
            resource_code TEXT NOT NULL DEFAULT '02',
            folder_path TEXT NOT NULL DEFAULT '',
            payload JSONB NOT NULL,
            indexed_at BIGINT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_drive_catalog_lookup ON drive_catalog (cycle_id, matiere_id, level_code);
        CREATE TABLE IF NOT EXISTS drive_qc_reports (
            file_id TEXT PRIMARY KEY,
            payload JSONB NOT NULL,
            updated_at BIGINT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS pedagogical_resources (
            file_id TEXT PRIMARY KEY,
            category TEXT NOT NULL,
            payload JSONB NOT NULL,
            indexed_at BIGINT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS preview_url_cache (
            cache_key TEXT PRIMARY KEY,
            public_url TEXT NOT NULL,
            filename TEXT NOT NULL,
            uploaded_at BIGINT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS user_sample_quotas (
            phone TEXT PRIMARY KEY,
            sent_file_ids JSONB NOT NULL,
            count INT NOT NULL,
            updated_at BIGINT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS user_sessions (
            phone TEXT PRIMARY KEY,
            state TEXT NOT NULL DEFAULT 'WELCOME',
            conversation_id TEXT NOT NULL DEFAULT '',
            updated_at BIGINT NOT NULL,
            payload JSONB NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_user_sessions_state ON user_sessions (state);
        CREATE INDEX IF NOT EXISTS idx_user_sessions_updated ON user_sessions (updated_at DESC);
        CREATE TABLE IF NOT EXISTS used_receipts (
            key TEXT PRIMARY KEY,
            payload JSONB NOT NULL,
            created_at BIGINT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS orders (
            order_id BIGSERIAL PRIMARY KEY,
            phone TEXT NOT NULL,
            status TEXT NOT NULL,
            payload JSONB NOT NULL,
            created_at BIGINT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_orders_phone ON orders (phone, order_id DESC);
        CREATE TABLE IF NOT EXISTS support_tickets (
            id BIGSERIAL PRIMARY KEY,
            phone TEXT NOT NULL,
            order_id BIGINT NOT NULL,
            payload JSONB NOT NULL,
            created_at BIGINT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS learning_items (
            id TEXT PRIMARY KEY,
            status TEXT NOT NULL DEFAULT 'pending',
            kind TEXT NOT NULL DEFAULT 'few_shot',
            payload JSONB NOT NULL,
            updated_at BIGINT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_learning_status ON learning_items (status, updated_at DESC);
        """
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    cur.execute(ddl)
                    # Démarrer les IDs commandes à 1001 si vide
                    cur.execute("SELECT setval(pg_get_serial_sequence('orders','order_id'), GREATEST((SELECT COALESCE(MAX(order_id), 1000) FROM orders), 1000), true);")
            logger.info("Neon PostgreSQL initialisé et schéma vérifié.")
        except Exception as e:
            logger.error(f"Erreur initialisation schéma Neon PostgreSQL: {e}")

    def mark_event_if_new(self, event_id: str) -> bool:
        if not event_id:
            return True
        now = time.time()
        with self._lock:
            if len(self._dedup_mem_cache) > 2000:
                cutoff = now - 900.0
                self._dedup_mem_cache = {k: ts for k, ts in self._dedup_mem_cache.items() if ts > cutoff}
            if event_id in self._dedup_mem_cache and (now - self._dedup_mem_cache[event_id]) < 900.0:
                return False
            self._dedup_mem_cache[event_id] = now
            return True

    def _get_kv(self, key: str) -> Optional[Any]:
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT value_json FROM kv_settings WHERE key = %s", (key,))
                    row = cur.fetchone()
                    return row[0] if row else None
        except Exception as e:
            logger.warning(f"Neon _get_kv({key}) erreur: {e}")
            return None

    def _set_kv(self, key: str, val: Any) -> None:
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "INSERT INTO kv_settings (key, value_json, updated_at) VALUES (%s, %s, %s) "
                        "ON CONFLICT (key) DO UPDATE SET value_json = EXCLUDED.value_json, updated_at = EXCLUDED.updated_at",
                        (key, PgJson(val), int(time.time())),
                    )
        except Exception as e:
            logger.warning(f"Neon _set_kv({key}) erreur: {e}")

    def get_setting(self, key: str, default: str = "") -> str:
        v = self._get_kv(f"setting:{key}")
        if isinstance(v, dict) and "value" in v:
            return str(v["value"])
        return str(v) if v is not None else default

    def set_setting(self, key: str, value: str) -> None:
        self._set_kv(f"setting:{key}", {"value": value})

    def get_payment_mode(self) -> str:
        return self.get_setting("payment_mode", Config.PAYMENT_MODE)

    def set_payment_mode(self, mode: str) -> None:
        self.set_setting("payment_mode", mode.lower())

    def get_admin_conversation_id(self) -> str:
        return self.get_setting("admin_conversation_id", Config.ADMIN_CONVERSATION_ID)

    def set_admin_conversation_id(self, conv_id: str) -> None:
        if conv_id:
            self.set_setting("admin_conversation_id", conv_id)

    def get_panel_config(self, force_refresh: bool = False) -> Dict[str, Any]:
        now = time.time()
        if not force_refresh and self._panel_config_cache[1] and (now - self._panel_config_cache[0]) < 30.0:
            return dict(self._panel_config_cache[1])
        cfg = dict(DEFAULT_PANEL_CONFIG)
        cfg["admin_whatsapp"] = normalize_dz_phone(Config.ADMIN_WHATSAPP)
        stored = self._get_kv("panel_config")
        if isinstance(stored, dict):
            for k, v in stored.items():
                if k in cfg:
                    cfg[k] = v
        raw_bl = cfg.get("blacklist_phones") or []
        cfg["blacklist_phones"] = sorted({normalize_dz_phone(p) for p in raw_bl if normalize_dz_phone(p)})
        if not cfg.get("admin_whatsapp"):
            cfg["admin_whatsapp"] = normalize_dz_phone(Config.ADMIN_WHATSAPP)
        if not cfg.get("github_repo"):
            cfg["github_repo"] = Config.GITHUB_REPO
        if not cfg.get("github_branch"):
            cfg["github_branch"] = Config.GITHUB_BRANCH
        merged_teachers = dict(DEFAULT_SUBJECT_TEACHERS)
        if isinstance(cfg.get("subject_teachers"), dict):
            merged_teachers.update(cfg["subject_teachers"])
        cfg["subject_teachers"] = merged_teachers
        merged_ad_kws = {k: list(v) for k, v in DEFAULT_AD_SUBJECT_KEYWORDS.items()}
        if isinstance(cfg.get("ad_subject_keywords"), dict):
            for k, v in cfg["ad_subject_keywords"].items():
                if isinstance(v, list):
                    merged_ad_kws[k] = [str(x).strip() for x in v if str(x).strip()]
                elif isinstance(v, str):
                    merged_ad_kws[k] = [x.strip() for x in re.split(r"[,;\n]+", v) if x.strip()]
        cfg["ad_subject_keywords"] = merged_ad_kws
        raw_v4 = str(cfg.get("edugen_v4_folder_id") or "").strip()
        if not raw_v4 or raw_v4 == "145tsrw_0s3z8QoYcWTcnXH6EH0Eyv-Uo":
            cfg["edugen_v4_folder_id"] = extract_drive_folder_id(Config.EDUGEN_V4_FOLDER_ID)
        else:
            cfg["edugen_v4_folder_id"] = extract_drive_folder_id(raw_v4)
        self._panel_config_cache = (now, dict(cfg))
        return cfg

    def save_panel_config(self, updates: Dict[str, Any]) -> Dict[str, Any]:
        cfg = self.get_panel_config(force_refresh=False)
        for k, v in updates.items():
            if k in DEFAULT_PANEL_CONFIG:
                cfg[k] = v
        cfg["blacklist_phones"] = sorted({normalize_dz_phone(p) for p in (cfg.get("blacklist_phones") or []) if normalize_dz_phone(p)})
        cfg["admin_whatsapp"] = normalize_dz_phone(cfg.get("admin_whatsapp") or Config.ADMIN_WHATSAPP)
        cfg["edugen_v4_folder_id"] = extract_drive_folder_id(cfg.get("edugen_v4_folder_id") or Config.EDUGEN_V4_FOLDER_ID)
        cfg["updated_at"] = int(time.time())
        self._set_kv("panel_config", cfg)
        self._panel_config_cache = (time.time(), dict(cfg))
        return cfg

    def mute_phone(self, phone: str, hours: float, human_requested: bool = False, note: str = "") -> None:
        norm = normalize_dz_phone(phone)
        sess = self.get_session(norm)
        now = int(time.time())
        sess["muted_until"] = now + int(max(0.0, hours) * 3600)
        if human_requested:
            sess["human_requested"] = True
            sess["human_requested_at"] = now
        if note:
            sess["last_user_text"] = note[:200]
        sess["updated_at"] = now
        self._save_session_row(norm, sess)

    def unmute_phone(self, phone: str) -> None:
        norm = normalize_dz_phone(phone)
        sess = self.get_session(norm)
        sess["muted_until"] = 0
        sess["human_requested"] = False
        sess["updated_at"] = int(time.time())
        self._save_session_row(norm, sess)

    def _save_local_catalog(self, files: List[Dict[str, Any]]) -> None:
        now = time.time()
        self._all_files_cache = (now, list(files))
        self._catalog_mem_cache.clear()
        by_b: Dict[str, List[Dict[str, Any]]] = {}
        for r in files:
            by_b.setdefault(f"{r.get('cycle_id','')}__{r.get('matiere_id','')}", []).append(r)
        for bk, fl in by_b.items():
            self._catalog_mem_cache[bk] = (now, fl)

    def clear_all_indexed_files(self, clear_qc: bool = True, clear_preview_cache: bool = True) -> Dict[str, Any]:
        deleted: Dict[str, Any] = {"buckets": 0, "qc_reports": 0, "preview_cache": 0, "locked_previews": 0, "firestore_quota_429": False}
        self._catalog_mem_cache.clear()
        self._all_files_cache = (time.time(), [])
        self._preview_url_cache.clear()
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    cur.execute("DELETE FROM drive_catalog")
                    deleted["buckets"] = cur.rowcount
                    if clear_qc:
                        cur.execute("DELETE FROM drive_qc_reports")
                        deleted["qc_reports"] = cur.rowcount
                    if clear_preview_cache:
                        cur.execute("DELETE FROM preview_url_cache")
                        deleted["preview_cache"] = cur.rowcount
            self.set_setting("indexed_files_total", "0")
        except Exception as e:
            logger.error(f"Neon clear_all_indexed_files erreur: {e}")
        return deleted

    def upsert_indexed_files(self, records: List[Dict[str, Any]], replace_all: bool = False) -> Tuple[int, str]:
        now = int(time.time())
        rows = []
        compact_all = []
        for r in records:
            compact = {
                "file_id": r["file_id"], "file_name": r["file_name"], "mime_type": r.get("mime_type", ""),
                "size_bytes": int(r.get("size_bytes") or 0), "cycle_id": r["cycle_id"],
                "matiere_id": r["matiere_id"], "level_code": r.get("level_code", ""),
                "macro_unit": r.get("macro_unit", ""), "micro_seq": r.get("micro_seq", ""),
                "resource_code": r.get("resource_code", "02"), "folder_id": r.get("folder_id", ""),
                "folder_path": r.get("folder_path", ""),
            }
            compact_all.append(compact)
            rows.append((
                compact["file_id"], compact["cycle_id"], compact["matiere_id"],
                compact["level_code"], compact["resource_code"], compact["folder_path"],
                PgJson(compact), now,
            ))
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    if replace_all:
                        cur.execute("DELETE FROM drive_catalog")
                    if rows:
                        pg_execute_values(
                            cur,
                            "INSERT INTO drive_catalog (file_id, cycle_id, matiere_id, level_code, resource_code, folder_path, payload, indexed_at) "
                            "VALUES %s ON CONFLICT (file_id) DO UPDATE SET "
                            "cycle_id=EXCLUDED.cycle_id, matiere_id=EXCLUDED.matiere_id, level_code=EXCLUDED.level_code, "
                            "resource_code=EXCLUDED.resource_code, folder_path=EXCLUDED.folder_path, payload=EXCLUDED.payload, indexed_at=EXCLUDED.indexed_at",
                            rows,
                            page_size=250,
                        )
            self._all_files_cache = (0.0, [])
            self._catalog_mem_cache.clear()
            total = self.count_indexed_files(force_recount=True)
            self.set_setting("indexed_files_total", str(total))
            return len(compact_all), "neon_postgres_synced"
        except Exception as e:
            logger.error(f"Neon upsert_indexed_files erreur: {e}")
            self._save_local_catalog(compact_all)
            return len(compact_all), f"neon_error:{str(e)[:80]}"

    def list_all_indexed_files(self, force_refresh: bool = False) -> List[Dict[str, Any]]:
        now = time.time()
        if not force_refresh and self._all_files_cache[0] > 0 and (now - self._all_files_cache[0]) < 600:
            return list(self._all_files_cache[1])
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT payload FROM drive_catalog ORDER BY matiere_id, level_code, file_id")
                    files = [r[0] for r in cur.fetchall() if isinstance(r[0], dict)]
            self._save_local_catalog(files)
            return files
        except Exception as e:
            logger.warning(f"Neon list_all_indexed_files erreur: {e}")
            return list(self._all_files_cache[1])

    def count_indexed_files(self, force_recount: bool = False) -> int:
        if not force_recount and self._all_files_cache[0] > 0:
            return len(self._all_files_cache[1])
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT COUNT(*) FROM drive_catalog")
                    return int(cur.fetchone()[0])
        except Exception:
            return len(self._all_files_cache[1])

    def query_indexed_files(
        self, cycle_id: str, matiere_id: str, level_code: str,
        resource_codes: Optional[List[str]] = None, custom_filter: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        if matiere_id == "mat_all_ap":
            target_mats = PRIMAIRE_GENERALISTE_MATIERES_BY_LEVEL.get(level_code.upper(), PRIMAIRE_GENERALISTE_MATIERES_BY_LEVEL["4AP"])
        else:
            target_mats = [matiere_id]
        lvl_up = (level_code or "").upper()
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    sql = "SELECT payload FROM drive_catalog WHERE cycle_id = %s AND matiere_id = ANY(%s)"
                    params: List[Any] = [cycle_id, target_mats]
                    if lvl_up and not lvl_up.startswith("ALL_"):
                        sql += " AND UPPER(level_code) = %s"
                        params.append(lvl_up)
                    if resource_codes:
                        sql += " AND resource_code = ANY(%s)"
                        params.append(list(resource_codes))
                    cur.execute(sql, tuple(params))
                    rows = [r[0] for r in cur.fetchall() if isinstance(r[0], dict)]
        except Exception as e:
            logger.warning(f"Neon query_indexed_files fallback RAM: {e}")
            rows = [
                r for r in self._all_files_cache[1]
                if r.get("cycle_id") == cycle_id and r.get("matiere_id") in target_mats
                and (not lvl_up or lvl_up.startswith("ALL_") or str(r.get("level_code", "")).upper() == lvl_up)
                and (not resource_codes or r.get("resource_code", "02") in resource_codes)
            ]

        if resource_codes and set(resource_codes) == {"02"}:
            _non_fiche_re = re.compile(r"(flashcard|examen|examens|devoir|composition|progression|tadarouj|sequence_map|teacher_log|cahier_prof|^0[01]_|\.pptx$|00\s*-|01\s*-|04\s*-|05\s*-|06\s*-|07\s*-)", re.I)
            rows = [
                r for r in rows
                if not _non_fiche_re.search(f"{r.get('folder_path','')} {r.get('macro_unit','')} {r.get('file_name','')}")
            ]
        rows.sort(key=lambda r: (r.get("matiere_id", ""), r.get("level_code", ""), r.get("macro_unit", ""), r.get("micro_seq", ""), r.get("file_name", "")))
        if custom_filter and rows:
            cf_norm = custom_filter.strip().lower()
            num_match = re.search(r"(\d+)", cf_norm)
            filtered = []
            for r in rows:
                hay = f"{r.get('macro_unit','')} {r.get('micro_seq','')} {r.get('file_name','')}".lower()
                if cf_norm in hay:
                    filtered.append(r)
                elif num_match:
                    n = num_match.group(1)
                    if any(p in hay for p in (f"projet {n}", f"p{n}", f"unit {n}", f"u{n}", f"sequence {n}", f"séquence {n}", f"s{n}", f"الوحدة {n}", f"المقطع {n}")):
                        filtered.append(r)
            if filtered:
                return filtered
        return rows

    def get_all_qc_reports(self, force_refresh: bool = False) -> Dict[str, Dict[str, Any]]:
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT file_id, payload FROM drive_qc_reports")
                    return {r[0]: r[1] for r in cur.fetchall() if isinstance(r[1], dict)}
        except Exception:
            return {}

    def save_qc_report(self, file_id: str, report: Dict[str, Any]) -> None:
        if not file_id:
            return
        safe_id = re.sub(r"[^A-Za-z0-9_.-]", "_", file_id)[:180]
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "INSERT INTO drive_qc_reports (file_id, payload, updated_at) VALUES (%s, %s, %s) "
                        "ON CONFLICT (file_id) DO UPDATE SET payload = EXCLUDED.payload, updated_at = EXCLUDED.updated_at",
                        (safe_id, PgJson(report), int(time.time())),
                    )
        except Exception as e:
            logger.warning(f"Neon save_qc_report erreur: {e}")

    def upsert_pedagogical_resources(self, records: List[Dict[str, Any]]) -> int:
        now = int(time.time())
        rows = [(r["file_id"], r.get("category", "AUTRE_RESSOURCE"), PgJson(r), now) for r in records]
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    cur.execute("DELETE FROM pedagogical_resources")
                    if rows:
                        pg_execute_values(
                            cur,
                            "INSERT INTO pedagogical_resources (file_id, category, payload, indexed_at) VALUES %s",
                            rows,
                            page_size=250,
                        )
            self.set_setting("indexed_pedagogical_resources_total", str(len(records)))
        except Exception as e:
            logger.warning(f"Neon upsert_pedagogical_resources erreur: {e}")
        return len(records)

    def list_pedagogical_resources(self) -> List[Dict[str, Any]]:
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT payload FROM pedagogical_resources LIMIT 2000")
                    return [r[0] for r in cur.fetchall() if isinstance(r[0], dict)]
        except Exception:
            return []

    def get_cached_preview_url(self, drive_file_id: str, max_age_days: int = Config.ZERNIO_MEDIA_TTL_DAYS) -> Optional[Tuple[str, str]]:
        now = time.time()
        mem = self._preview_url_cache.get(drive_file_id)
        if mem and mem[0] > now - (max_age_days * 86400):
            return mem[1], mem[2]
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT public_url, filename, uploaded_at FROM preview_url_cache WHERE cache_key = %s", (drive_file_id,))
                    row = cur.fetchone()
                    if row and int(row[2]) > int(now) - (max_age_days * 86400):
                        self._preview_url_cache[drive_file_id] = (float(row[2]), row[0], row[1])
                        return row[0], row[1]
        except Exception:
            pass
        return None

    def set_cached_preview_url(self, drive_file_id: str, public_url: str, filename: str) -> None:
        now = int(time.time())
        self._preview_url_cache[drive_file_id] = (float(now), public_url, filename)
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "INSERT INTO preview_url_cache (cache_key, public_url, filename, uploaded_at) VALUES (%s, %s, %s, %s) "
                        "ON CONFLICT (cache_key) DO UPDATE SET public_url=EXCLUDED.public_url, filename=EXCLUDED.filename, uploaded_at=EXCLUDED.uploaded_at",
                        (drive_file_id, public_url, filename, now),
                    )
        except Exception:
            pass

    def get_user_sample_history(self, phone: str) -> List[str]:
        if phone in self._sample_quota_cache:
            return list(self._sample_quota_cache[phone])
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT sent_file_ids FROM user_sample_quotas WHERE phone = %s", (phone,))
                    row = cur.fetchone()
                    sent = list(row[0] or []) if row else []
                    self._sample_quota_cache[phone] = sent
                    return list(sent)
        except Exception:
            return []

    def allocate_free_sample_file(
        self, phone: str, candidate_files: List[Dict[str, Any]], max_samples: int = Config.MAX_FREE_SAMPLES_PER_USER
    ) -> Tuple[Optional[Dict[str, Any]], int, bool]:
        sent_ids = self.get_user_sample_history(phone)
        if len(sent_ids) >= max_samples:
            return None, len(sent_ids), True
        if not candidate_files:
            return None, len(sent_ids), False
        real_pool = [c for c in candidate_files if not str(c.get("file_id", "")).startswith(("DEMO_", "CURR_"))] or candidate_files
        docx_all = [
            c for c in real_pool
            if str(c.get("file_name", "")).lower().endswith(".docx")
            or c.get("mime_type") in (
                "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                "application/vnd.google-apps.document",
            )
        ] or real_pool
        docx_under_limit = [c for c in docx_all if int(c.get("size_bytes") or 0) <= 3_800_000]
        docx_pool = docx_under_limit or docx_all
        unseen = [c for c in docx_pool if c.get("file_id") not in sent_ids]
        chosen = random.choice(unseen if unseen else docx_pool)
        sent_ids.append(str(chosen.get("file_id") or ""))
        self._sample_quota_cache[phone] = sent_ids
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "INSERT INTO user_sample_quotas (phone, sent_file_ids, count, updated_at) VALUES (%s, %s, %s, %s) "
                        "ON CONFLICT (phone) DO UPDATE SET sent_file_ids=EXCLUDED.sent_file_ids, count=EXCLUDED.count, updated_at=EXCLUDED.updated_at",
                        (phone, PgJson(sent_ids), len(sent_ids), int(time.time())),
                    )
        except Exception as e:
            logger.warning(f"Neon allocate_free_sample_file erreur: {e}")
        return {"file_id": chosen["file_id"], "file_name": chosen["file_name"]}, len(sent_ids), False

    def reset_user_sample_quota(self, phone: str) -> None:
        self._sample_quota_cache.pop(phone, None)
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    cur.execute("DELETE FROM user_sample_quotas WHERE phone = %s", (phone,))
        except Exception as e:
            logger.warning(f"Neon reset_user_sample_quota erreur: {e}")

    def get_or_lock_preview_file(self, phone: str, lock_scope: str, candidate_files: List[Dict[str, Any]]) -> Tuple[Optional[Dict[str, Any]], int]:
        chosen, count, _ = self.allocate_free_sample_file(phone, candidate_files)
        return chosen, count

    def _save_session_row(self, phone: str, sess: Dict[str, Any]) -> None:
        now = int(sess.get("updated_at") or time.time())
        clean = {k: v for k, v in sess.items() if not k.startswith("_") and k != "is_new_session"}
        mem = dict(clean)
        mem["_cached_at"] = now
        self._session_mem_cache[phone] = mem
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "INSERT INTO user_sessions (phone, state, conversation_id, updated_at, payload) VALUES (%s, %s, %s, %s, %s) "
                        "ON CONFLICT (phone) DO UPDATE SET state=EXCLUDED.state, conversation_id=EXCLUDED.conversation_id, updated_at=EXCLUDED.updated_at, payload=EXCLUDED.payload",
                        (phone, str(clean.get("state", "WELCOME")), str(clean.get("conversation_id", "")), now, PgJson(clean)),
                    )
        except Exception as e:
            logger.warning(f"Neon _save_session_row({phone}) erreur: {e}")

    def get_session(self, phone: str, conversation_id: str = "") -> Dict[str, Any]:
        now = int(time.time())
        cached = self._session_mem_cache.get(phone)
        if cached and (now - int(cached.get("_cached_at", 0))) < 120:
            if conversation_id:
                cached["conversation_id"] = conversation_id
            return dict(cached)
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT payload FROM user_sessions WHERE phone = %s", (phone,))
                    row = cur.fetchone()
                    if row and isinstance(row[0], dict):
                        d = dict(row[0])
                        if conversation_id:
                            d["conversation_id"] = conversation_id
                        d.setdefault("lang", "ar")
                        d.setdefault("draft_item", {})
                        d.setdefault("cart", [])
                        d["is_new_session"] = False
                        mem = dict(d)
                        mem["_cached_at"] = now
                        self._session_mem_cache[phone] = mem
                        return d
        except Exception as e:
            logger.warning(f"Neon get_session({phone}) erreur: {e}")
        sess = {
            "phone": phone, "conversation_id": conversation_id, "state": "WELCOME",
            "lang": "ar", "draft_item": {}, "cart": [], "email": "", "pending_order_id": 0,
            "reminder_stage": 0, "flash_discount_active": 0, "last_user_msg_at": now,
            "last_welcome_at": 0, "muted_until": 0, "human_requested": False,
            "human_requested_at": 0, "last_user_text": "", "updated_at": now, "is_new_session": True,
        }
        self._save_session_row(phone, sess)
        return sess

    def update_session(
        self, phone: str, state: Optional[str] = None, draft_item: Optional[Dict[str, Any]] = None,
        cart: Optional[List[Dict[str, Any]]] = None, email: Optional[str] = None,
        conversation_id: Optional[str] = None, pending_order_id: Optional[int] = None,
        reset_reminder: bool = True, flash_discount_active: Optional[int] = None,
        last_welcome_at: Optional[int] = None, last_user_text: Optional[str] = None,
        lang: Optional[str] = None,
    ) -> None:
        cur = self.get_session(phone)
        now = int(time.time())
        updates: Dict[str, Any] = {
            "phone": phone,
            "conversation_id": conversation_id or cur.get("conversation_id", ""),
            "state": state if state is not None else cur.get("state", "WELCOME"),
            "lang": lang if lang in ("ar", "fr", "en") else cur.get("lang", "ar"),
            "draft_item": draft_item if draft_item is not None else cur.get("draft_item", {}),
            "cart": cart if cart is not None else cur.get("cart", []),
            "email": email if email is not None else cur.get("email", ""),
            "pending_order_id": pending_order_id if pending_order_id is not None else cur.get("pending_order_id", 0),
            "reminder_stage": 0 if reset_reminder else cur.get("reminder_stage", 0),
            "flash_discount_active": flash_discount_active if flash_discount_active is not None else cur.get("flash_discount_active", 0),
            "last_user_msg_at": now if reset_reminder else cur.get("last_user_msg_at", now),
            "last_welcome_at": last_welcome_at if last_welcome_at is not None else cur.get("last_welcome_at", 0),
            "last_user_text": last_user_text[:200] if last_user_text is not None else cur.get("last_user_text", ""),
            "muted_until": cur.get("muted_until", 0),
            "human_requested": cur.get("human_requested", False),
            "human_requested_at": cur.get("human_requested_at", 0),
            "last_delivered_order_id": cur.get("last_delivered_order_id", 0),
            "updated_at": now,
        }
        self._save_session_row(phone, updates)

    def list_recent_sessions(self, limit: int = 40) -> List[Dict[str, Any]]:
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT payload FROM user_sessions ORDER BY updated_at DESC LIMIT %s", (limit,))
                    return [r[0] for r in cur.fetchall() if isinstance(r[0], dict)]
        except Exception:
            return []

    def get_sessions_due_for_relance(self, force_all: bool = False) -> List[Tuple[Dict[str, Any], int]]:
        now = int(time.time())
        s1_sec, s2_sec = Config.RELANCE_STAGE_1_MINUTES * 60, Config.RELANCE_STAGE_2_MINUTES * 60
        window_24h = 23 * 3600 + 30 * 60
        due: List[Tuple[Dict[str, Any], int]] = []
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT payload FROM user_sessions WHERE state IN ('PREVIEW_SHOWN','SELECT_SUPPLEMENTS','CART_MENU','WAIT_RECEIPT')")
                    for (r,) in cur.fetchall():
                        if not isinstance(r, dict):
                            continue
                        stage = int(r.get("reminder_stage", 0))
                        if stage >= 2 or not r.get("conversation_id"):
                            continue
                        elapsed = now - int(r.get("last_user_msg_at") or r.get("updated_at") or now)
                        if elapsed > window_24h and not force_all:
                            continue
                        is_evening = _is_algeria_evening_prep_window(now)
                        if force_all:
                            target = min(2, stage + 1)
                        elif stage == 0 and elapsed >= s1_sec:
                            target = 1
                        elif stage == 1 and (
                            (r.get("state") == "WAIT_RECEIPT" and elapsed >= s2_sec)
                            or (r.get("state") != "WAIT_RECEIPT" and is_evening and elapsed >= 12 * 3600)
                            or elapsed >= 22 * 3600
                        ):
                            target = 2
                        else:
                            target = 0
                        if target > 0:
                            due.append((r, target))
        except Exception as e:
            logger.warning(f"Neon get_sessions_due_for_relance erreur: {e}")
        return due

    def _inc_stat(self, key: str) -> None:
        c = self._get_kv("stats_counters")
        c = dict(c) if isinstance(c, dict) else {}
        c[key] = int(c.get(key, 0)) + 1
        self._set_kv("stats_counters", c)

    def mark_relance_stage_sent(self, phone: str, stage: int) -> None:
        sess = self.get_session(phone)
        sess["reminder_stage"] = stage
        sess["updated_at"] = int(time.time())
        self._save_session_row(phone, sess)
        self._inc_stat(f"relance_stage_{stage}_sent")

    def get_relance_stats(self) -> Dict[str, int]:
        c = self._get_kv("stats_counters")
        c = c if isinstance(c, dict) else {}
        return {
            "relance_stage_1_sent": int(c.get("relance_stage_1_sent", 0)),
            "relance_stage_2_sent": int(c.get("relance_stage_2_sent", 0)),
            "orders_delivered": int(c.get("orders_delivered", 0)),
            "support_actions_completed": int(c.get("support_actions_completed", 0)),
            "indexed_files": self.count_indexed_files(),
        }

    def is_receipt_already_used(self, receipt_hash: str, transaction_id: str) -> bool:
        keys = [f"hash:{receipt_hash}"]
        if transaction_id and transaction_id != "UNKNOWN":
            keys.append(f"tx:{transaction_id}")
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1 FROM used_receipts WHERE key = ANY(%s) LIMIT 1", (keys,))
                    return cur.fetchone() is not None
        except Exception:
            return False

    def register_used_receipt(self, receipt_hash: str, transaction_id: str, order_id: int, phone: str) -> None:
        now = int(time.time())
        meta = {"order_id": order_id, "phone": phone, "tx": transaction_id, "hash": receipt_hash}
        keys = [f"hash:{receipt_hash}"]
        if transaction_id and transaction_id != "UNKNOWN":
            keys.append(f"tx:{transaction_id}")
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    for k in keys:
                        cur.execute(
                            "INSERT INTO used_receipts (key, payload, created_at) VALUES (%s, %s, %s) ON CONFLICT (key) DO NOTHING",
                            (k, PgJson(meta), now),
                        )
        except Exception:
            pass

    def create_order(
        self, phone: str, conversation_id: str, email: str, cart: List[Dict[str, Any]],
        total_dzd: int, status: str, receipt_url: str, receipt_hash: str, transaction_id: str, ai_report: Dict[str, Any],
    ) -> int:
        now = int(time.time())
        payload = {
            "phone": phone, "conversation_id": conversation_id, "email": email,
            "cart": cart, "total_dzd": total_dzd, "status": status, "receipt_url": receipt_url,
            "receipt_hash": receipt_hash, "transaction_id": transaction_id, "ai_report": ai_report,
            "cloned_folder_id": "", "cloned_folder_url": "", "cloned_files": [],
            "created_at": now, "delivered_at": 0,
        }
        with self._conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO orders (phone, status, payload, created_at) VALUES (%s, %s, %s, %s) RETURNING order_id",
                    (phone, status, PgJson(payload), now),
                )
                order_id = int(cur.fetchone()[0])
                payload["order_id"] = order_id
                cur.execute("UPDATE orders SET payload = %s WHERE order_id = %s", (PgJson(payload), order_id))
        return order_id

    def get_order(self, order_id: int) -> Optional[Dict[str, Any]]:
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT payload FROM orders WHERE order_id = %s", (order_id,))
                    row = cur.fetchone()
                    return dict(row[0]) if row and isinstance(row[0], dict) else None
        except Exception:
            return None

    def get_latest_delivered_order(self, phone: str) -> Optional[Dict[str, Any]]:
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT payload FROM orders WHERE phone = %s AND status = 'DELIVERED' ORDER BY order_id DESC LIMIT 1", (phone,))
                    row = cur.fetchone()
                    return dict(row[0]) if row and isinstance(row[0], dict) else None
        except Exception:
            return None

    def update_order_email(self, order_id: int, email: str) -> None:
        order = self.get_order(order_id)
        if not order:
            return
        order["email"] = email
        with self._conn() as conn:
            with conn.cursor() as cur:
                cur.execute("UPDATE orders SET payload = %s WHERE order_id = %s", (PgJson(order), order_id))

    def update_order_status(
        self, order_id: int, status: str, cloned_folder_id: str = "", cloned_folder_url: str = "",
        cloned_files: Optional[List[Dict[str, str]]] = None, phone: str = "",
    ) -> None:
        order = self.get_order(order_id)
        if not order:
            return
        order["status"] = status
        if status == "DELIVERED":
            order["delivered_at"] = int(time.time())
        if cloned_folder_id:
            order["cloned_folder_id"] = cloned_folder_id
            order["cloned_folder_url"] = cloned_folder_url
        if cloned_files is not None:
            order["cloned_files"] = cloned_files[:300]
        with self._conn() as conn:
            with conn.cursor() as cur:
                cur.execute("UPDATE orders SET status = %s, payload = %s WHERE order_id = %s", (status, PgJson(order), order_id))
        if status == "DELIVERED":
            self._inc_stat("orders_delivered")
            if phone:
                sess = self.get_session(phone)
                sess["last_delivered_order_id"] = order_id
                self._save_session_row(phone, sess)


    def save_learning_item(self, item: Dict[str, Any]) -> Dict[str, Any]:
        iid = str(item.get("id") or f"lrn_{uuid.uuid4().hex[:10]}")
        now = int(time.time())
        rec = {
            "id": iid,
            "kind": str(item.get("kind") or "few_shot"),
            "status": str(item.get("status") or "pending"),
            "source": str(item.get("source") or "live"),
            "question": strip_emojis_pro(str(item.get("question") or ""))[:320],
            "bad_reply": strip_emojis_pro(str(item.get("bad_reply") or ""))[:320],
            "ideal_reply": strip_emojis_pro(str(item.get("ideal_reply") or ""))[:400],
            "error_type": str(item.get("error_type") or "")[:80],
            "keywords": item.get("keywords") or [],
            "lang": str(item.get("lang") or "fr"),
            "created_at": int(item.get("created_at") or now),
            "updated_at": now,
        }
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "INSERT INTO learning_items (id, status, kind, payload, updated_at) VALUES (%s, %s, %s, %s, %s) "
                        "ON CONFLICT (id) DO UPDATE SET status=EXCLUDED.status, kind=EXCLUDED.kind, payload=EXCLUDED.payload, updated_at=EXCLUDED.updated_at",
                        (iid, rec["status"], rec["kind"], PgJson(rec), now),
                    )
        except Exception as e:
            logger.warning(f"Neon save_learning_item erreur: {e}")
        return rec

    def list_learning_items(self, status: Optional[str] = None, limit: int = 100) -> List[Dict[str, Any]]:
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    if status and status != "ALL":
                        cur.execute("SELECT payload FROM learning_items WHERE status = %s ORDER BY updated_at DESC LIMIT %s", (status, limit))
                    else:
                        cur.execute("SELECT payload FROM learning_items ORDER BY updated_at DESC LIMIT %s", (limit,))
                    return [r[0] for r in cur.fetchall() if isinstance(r[0], dict)]
        except Exception as e:
            logger.warning(f"Neon list_learning_items erreur: {e}")
            return []

    def update_learning_status(self, item_id: str, status: str, ideal_reply: Optional[str] = None) -> Optional[Dict[str, Any]]:
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT payload FROM learning_items WHERE id = %s", (item_id,))
                    row = cur.fetchone()
                    if not row or not isinstance(row[0], dict):
                        return None
                    rec = dict(row[0])
                    rec["status"] = status
                    if ideal_reply is not None and ideal_reply.strip():
                        rec["ideal_reply"] = strip_emojis_pro(ideal_reply)[:400]
                    rec["updated_at"] = int(time.time())
                    cur.execute(
                        "UPDATE learning_items SET status = %s, payload = %s, updated_at = %s WHERE id = %s",
                        (status, PgJson(rec), rec["updated_at"], item_id),
                    )
                    return rec
        except Exception as e:
            logger.warning(f"Neon update_learning_status erreur: {e}")
            return None

    def log_support_ticket(self, phone: str, order_id: int, request_text: str, action_taken: str, files_modified: int) -> None:
        now = int(time.time())
        payload = {"phone": phone, "order_id": order_id, "request_text": request_text[:500], "action_taken": action_taken, "files_modified": files_modified, "created_at": now}
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    cur.execute("INSERT INTO support_tickets (phone, order_id, payload, created_at) VALUES (%s, %s, %s, %s)", (phone, order_id, PgJson(payload), now))
            self._inc_stat("support_actions_completed")
        except Exception:
            pass


def _create_database():
    if Config.DATABASE_URL and PSYCOPG2_AVAILABLE:
        logger.info("Sélection du backend base de données : Neon PostgreSQL (DATABASE_URL).")
        return NeonPostgresDatabase(Config.DATABASE_URL)
    if Config.DATABASE_URL and not PSYCOPG2_AVAILABLE:
        logger.warning("DATABASE_URL défini mais psycopg2-binary non installé -> fallback Firestore.")
    return FirestoreDatabase()


db = _create_database()



# ==============================================================================
# 4. SERVICE GOOGLE DRIVE + GOOGLE DOCS API (CLONAGE + PARTAGE ÉDITEUR + SAV)
# ==============================================================================
def _truncate_pdf_to_first_page(pdf_bytes: bytes) -> bytes:
    if not PYPDF_AVAILABLE or not Config.TRUNCATE_PREVIEW_TO_PAGE_1 or not pdf_bytes:
        return pdf_bytes
    try:
        reader = PdfReader(io.BytesIO(pdf_bytes))
        if len(reader.pages) <= 1:
            return pdf_bytes
        writer = PdfWriter()
        writer.add_page(reader.pages[0])
        out = io.BytesIO()
        writer.write(out)
        return out.getvalue()
    except Exception:
        return pdf_bytes


class GoogleWorkspaceDeliveryAndSupportService:
    SCOPES = [
        "https://www.googleapis.com/auth/drive",
        "https://www.googleapis.com/auth/documents",
    ]

    def __init__(self):
        self.creds = None
        self.drive_service = None
        self._thread_local = threading.local()
        self._init_credentials()

    def _init_credentials(self) -> None:
        if not GOOGLE_DRIVE_AVAILABLE:
            return
        try:
            self.creds = _load_service_account_creds(scopes=self.SCOPES)
            if self.creds is None:
                import google.auth
                self.creds, _ = google.auth.default(scopes=self.SCOPES)
            if self.creds:
                self.drive_service = build("drive", "v3", credentials=self.creds, cache_discovery=False)
                logger.info("Google Drive & Docs API initialisées.")
        except Exception as e:
            logger.error(f"Erreur initialisation Google APIs: {e}")

    def _get_drive_client(self):
        if not self.creds:
            return None
        client = getattr(self._thread_local, "drive_client", None)
        if client is None:
            client = build("drive", "v3", credentials=self.creds, cache_discovery=False)
            self._thread_local.drive_client = client
        return client

    def _get_drive_service(self):
        return self._get_drive_client() or self.drive_service

    def _get_docs_client(self):
        if not self.creds:
            return None
        client = getattr(self._thread_local, "docs_client", None)
        if client is None:
            client = build("docs", "v1", credentials=self.creds, cache_discovery=False)
            self._thread_local.docs_client = client
        return client

    def _list_children(self, folder_id: str, client=None) -> List[Dict[str, Any]]:
        svc = client or self.drive_service
        if not svc:
            return []
        items: List[Dict[str, Any]] = []
        page_token = None
        while True:
            resp = svc.files().list(
                q=f"'{folder_id}' in parents and trashed = false",
                fields="nextPageToken, files(id, name, mimeType, size, webViewLink)",
                pageSize=200, pageToken=page_token,
                supportsAllDrives=True, includeItemsFromAllDrives=True,
            ).execute()
            items.extend(resp.get("files", []))
            page_token = resp.get("nextPageToken")
            if not page_token:
                break
        return items

    @staticmethod
    def _resolve_matiere_id(folder_name: str) -> Optional[str]:
        fn_lower = folder_name.strip().lower()
        for mat_id, meta in SUBJECT_METADATA.items():
            for alias in meta["drive_names"]:
                if fn_lower == alias.lower() or alias.lower() in fn_lower:
                    return mat_id
        # Fallback sur les mots-clés Ads/Matières (ex: "Anglais", "English", "Français", "LANGUE ANGLAIS FINAL")
        for mat_id, kws in DEFAULT_AD_SUBJECT_KEYWORDS.items():
            for kw in kws:
                if _keyword_matches_text(kw, fn_lower):
                    return mat_id
        return None

    @staticmethod
    def _resolve_cycle_id(folder_name: str) -> Optional[str]:
        for prefix, cid in DRIVE_CYCLE_FOLDER_MAP.items():
            if prefix.lower() in folder_name.lower():
                return cid
        fl = folder_name.lower()
        if "primaire" in fl or "(ap)" in fl:
            return "cycle_primaire"
        if "moyen" in fl or "(am)" in fl:
            return "cycle_moyen"
        if "secondaire" in fl or "(as)" in fl:
            return "cycle_lycee"
        return None

    @staticmethod
    def _detect_resource_code(name: str, mime_type: str, default_code: str = "02") -> str:
        m = re.match(r"^(0[0-7])\s*-", name.strip())
        if m:
            return m.group(1)
        n = name.lower()
        if n.endswith(".zip") or "pv_homologation" in n or "audit" in n:
            return "07"
        if any(w in n for w in ("audio", "video", "vidéo", "multimedia", "podcast", "listening")):
            return "06"
        if n.endswith(".pptx") or "presentation" in mime_type or "diaporama" in n or "flashcard" in n:
            return "05"
        if any(w in n for w in ("evaluation", "évaluation", "devoir", "composition", "exam", "intégration", "إدماج", "اختبار", "فرض")):
            return "04"
        if any(w in n for w in ("_td", "_tp", "travaux_dirig", "atelier", "remediation", "remédiation", "معالجة")):
            return "03"
        if any(w in n for w in ("progression", "tadarouj", "تدرج", "توزيع", "plan_de_sequence")):
            return "01"
        return default_code

    def _index_single_subject_folder(self, subj_folder: Dict[str, Any]) -> List[Dict[str, Any]]:
        client = self._get_drive_client()
        matiere_id = self._resolve_matiere_id(subj_folder["name"])
        if not matiere_id or not client:
            return []
        subj_records: List[Dict[str, Any]] = []
        for cyc in self._list_children(subj_folder["id"], client=client):
            if cyc.get("mimeType") != "application/vnd.google-apps.folder":
                continue
            cycle_id = self._resolve_cycle_id(cyc["name"])
            if not cycle_id:
                continue
            for yf in self._list_children(cyc["id"], client=client):
                if yf.get("mimeType") != "application/vnd.google-apps.folder" or "doublon" in yf["name"].lower():
                    continue
                m_lvl = re.match(r"^([1-5]A[PMS])", yf["name"].strip(), re.IGNORECASE)
                level_code = m_lvl.group(1).upper() if m_lvl else yf["name"].strip()[:6].upper()
                self._walk_year_subtree(yf["id"], cycle_id, matiere_id, level_code, "", "", "02", subj_records, client)
        return subj_records

    def index_pedagogical_resources_folder(self, folder_id: str = "") -> Dict[str, Any]:
        """Scanne récursivement le dossier ocr_run (manuels OCR, guides didactiques, tadarouj, programmes) sans IA."""
        target_folder = (folder_id or Config.OCR_RUN_FOLDER_ID or "").strip()
        if not target_folder:
            return {"status": "error", "error": "OCR_RUN_FOLDER_ID non configuré", "indexed_resources": 0}
        svc = self._get_drive_service()
        if svc is None:
            return {"status": "error", "error": "Google Drive API non initialisée", "indexed_resources": 0}

        records: List[Dict[str, Any]] = []
        stack: List[Tuple[str, str, int]] = [(target_folder, "ocr_run", 0)]
        visited = set()
        while stack and len(records) < 3500:
            cur_id, cur_path, depth = stack.pop()
            if cur_id in visited or depth > 6:
                continue
            visited.add(cur_id)
            page_token = None
            while True:
                resp = svc.files().list(
                    q=f"'{cur_id}' in parents and trashed = false",
                    fields="nextPageToken, files(id, name, mimeType, size, webViewLink)",
                    pageSize=200,
                    pageToken=page_token,
                ).execute()
                for f in resp.get("files", []):
                    mt = f.get("mimeType", "")
                    fname = f.get("name", "")
                    if mt == "application/vnd.google-apps.folder":
                        stack.append((f["id"], f"{cur_path}/{fname}", depth + 1))
                    else:
                        meta = classify_pedagogical_resource(fname, cur_path)
                        records.append({
                            "file_id": f["id"],
                            "file_name": fname,
                            "folder_path": cur_path,
                            "mime_type": mt,
                            "size_bytes": int(f.get("size") or 0),
                            "web_view_link": f.get("webViewLink") or f"https://drive.google.com/file/d/{f['id']}/view",
                            **meta,
                        })
                page_token = resp.get("nextPageToken")
                if not page_token:
                    break

        count = db.upsert_pedagogical_resources(records)
        by_cat: Dict[str, int] = {}
        for r in records:
            by_cat[r["category"]] = by_cat.get(r["category"], 0) + 1
        return {"status": "ok", "indexed_resources": count, "by_category": by_cat, "folder_id": target_folder}

    @staticmethod
    def _extract_level_code_from_name(name: str) -> str:
        m = re.search(r"\b([1-5]A[PMS])\b", name or "", re.IGNORECASE)
        return m.group(1).upper() if m else ""

    @staticmethod
    def _infer_cycle_from_level(level_code: str) -> str:
        lc = (level_code or "").upper()
        if lc.endswith("AP"):
            return "cycle_primaire"
        if lc.endswith("AM"):
            return "cycle_moyen"
        if lc.endswith("AS"):
            return "cycle_lycee"
        return ""

    def _walk_edugen_v4_subtree(
        self,
        folder_id: str,
        folder_name: str,
        folder_path: str,
        cycle_id: str,
        matiere_id: str,
        level_code: str,
        macro_unit: str,
        micro_seq: str,
        current_res_code: str,
        only_subjects: Optional[set],
        out_records: List[Dict[str, Any]],
        client=None,
        depth: int = 0,
    ) -> None:
        if depth > 8:
            return
        for child in self._list_children(folder_id, client=client):
            cname = str(child.get("name") or "").strip()
            cmime = str(child.get("mimeType") or "")
            clow = cname.lower()
            if "corbeille" in clow or "doublon" in clow or cname.startswith("."):
                continue

            if cmime == "application/vnd.google-apps.folder":
                new_path = f"{folder_path}/{cname}" if folder_path else cname
                c_cycle = cycle_id or (self._resolve_cycle_id(cname) or "")
                c_mat = matiere_id or (self._resolve_matiere_id(cname) or "")
                c_lvl = level_code or self._extract_level_code_from_name(cname)
                if c_lvl and not c_cycle:
                    c_cycle = self._infer_cycle_from_level(c_lvl)

                # Si on filtre sur les matières actives Ads et que ce sous-dossier appartient à une autre matière -> skip rapide
                if only_subjects and c_mat and c_mat not in only_subjects:
                    continue

                m_res = re.match(r"^(0[0-7])\s*[-_]", cname)
                inferred_folder_res = ""
                if not m_res:
                    if any(w in clow for w in ("flashcard", "pptx", "diaporama", "vidéo", "video", "audio")):
                        inferred_folder_res = "05"
                    elif any(w in clow for w in ("examen", "exam", "devoir", "composition", "eval", "éval", "اختبار", "فرض")):
                        inferred_folder_res = "04"
                    elif any(w in clow for w in ("td", "tp", "remediation", "remédiation", "atelier")):
                        inferred_folder_res = "03"
                    elif any(w in clow for w in ("progression", "tadarouj", "cahier", "تدرج")):
                        inferred_folder_res = "01"
                c_res = m_res.group(1) if m_res else (inferred_folder_res or current_res_code)
                c_macro, c_micro = macro_unit, micro_seq
                is_struct_node = bool(
                    m_res
                    or inferred_folder_res
                    or (not cycle_id and c_cycle)
                    or (not matiere_id and c_mat)
                    or (not level_code and c_lvl)
                )
                if not is_struct_node:
                    if not c_macro:
                        c_macro = cname
                    elif not c_micro:
                        c_micro = cname

                self._walk_edugen_v4_subtree(
                    child["id"], cname, new_path, c_cycle, c_mat, c_lvl,
                    c_macro, c_micro, c_res, only_subjects, out_records, client=client, depth=depth + 1
                )
            else:
                f_lvl = level_code or self._extract_level_code_from_name(cname) or "GENERAL"
                f_cycle = cycle_id or self._infer_cycle_from_level(f_lvl) or "cycle_lycee"
                f_mat = matiere_id or (self._resolve_matiere_id(cname) or "mat_autre")
                if only_subjects and f_mat not in only_subjects:
                    continue
                res_code = self._detect_resource_code(cname, cmime, current_res_code)
                out_records.append(
                    {
                        "file_id": child["id"],
                        "file_name": cname,
                        "mime_type": cmime,
                        "size_bytes": int(child.get("size") or 0),
                        "web_view_link": child.get("webViewLink") or f"https://drive.google.com/file/d/{child['id']}/view",
                        "cycle_id": f_cycle,
                        "matiere_id": f_mat,
                        "level_code": f_lvl,
                        "macro_unit": macro_unit,
                        "micro_seq": micro_seq,
                        "resource_code": res_code,
                        "resource_type_label": RESOURCE_TYPE_LABELS.get(res_code, f"{res_code} - Autre"),
                        "folder_id": folder_id,
                        "folder_name": folder_name,
                        "folder_path": folder_path or "EduGen_Catalogue_v4",
                    }
                )

    def index_edugen_v4_folder(
        self, folder_id: str = "", only_subjects: Optional[List[str]] = None, reset_index: bool = False
    ) -> Dict[str, Any]:
        """Indexe récursivement EduGen_Catalogue_v4 par dossier et par type de ressource (00-07)."""
        cfg = db.get_panel_config(force_refresh=True) if db.client is not None else dict(DEFAULT_PANEL_CONFIG)
        target_folder = extract_drive_folder_id(folder_id or cfg.get("edugen_v4_folder_id") or Config.EDUGEN_V4_FOLDER_ID)
        sa_email = getattr(self.creds, "service_account_email", "") or "compte de service Google"
        if not self.drive_service:
            return {
                "status": "error",
                "error": "Google Drive API non initialisée (vérifiez GOOGLE_SERVICE_ACCOUNT_JSON).",
                "folder_id": target_folder,
                "indexed_files": db.count_indexed_files() if db.client is not None else 0,
                "by_folder": [],
                "by_resource_type": {},
                "by_subject": {},
            }

        # Vérification d'accès au dossier racine EduGen_Catalogue_v4
        folder_title = "EduGen_Catalogue_v4"
        try:
            meta = self.drive_service.files().get(
                fileId=target_folder, fields="id, name, mimeType", supportsAllDrives=True
            ).execute()
            folder_title = meta.get("name") or folder_title
            if meta.get("mimeType") != "application/vnd.google-apps.folder":
                return {
                    "status": "error",
                    "error": f"L'ID {target_folder} n'est pas un dossier Google Drive ({meta.get('mimeType')}).",
                    "folder_id": target_folder,
                    "indexed_files": 0,
                }
        except Exception as e:
            err_s = str(e)
            if "404" in err_s or "notFound" in err_s:
                hint = f"Dossier {target_folder} introuvable ou non partagé avec {sa_email}. Partagez le dossier en Lecteur/Éditeur avec {sa_email}."
            elif "403" in err_s or "accessNotConfigured" in err_s:
                hint = f"Accès Drive refusé (403). Activez Google Drive API dans Google Cloud et partagez {target_folder} avec {sa_email}."
            else:
                hint = f"Erreur Google Drive sur {target_folder}: {err_s[:220]}"
            logger.error(f"[Index EduGen v4] {hint}")
            return {"status": "error", "error": hint, "folder_id": target_folder, "indexed_files": 0}

        subj_filter = set(only_subjects) if only_subjects else None
        try:
            top_children = self._list_children(target_folder)
        except Exception as e:
            logger.error(f"[Index EduGen v4] Erreur list_children: {e}")
            return {"status": "error", "error": f"Impossible de lister {folder_title}: {str(e)[:220]}", "folder_id": target_folder, "indexed_files": 0}
        top_folders = [
            c for c in top_children
            if c.get("mimeType") == "application/vnd.google-apps.folder"
            and "corbeille" not in c["name"].lower() and "doublon" not in c["name"].lower()
        ]
        top_files = [c for c in top_children if c.get("mimeType") != "application/vnd.google-apps.folder"]

        all_records: List[Dict[str, Any]] = []
        # Fichiers directement à la racine si présents
        for tf in top_files:
            cname, cmime = tf["name"].strip(), tf.get("mimeType", "")
            f_lvl = self._extract_level_code_from_name(cname) or "GENERAL"
            f_cycle = self._infer_cycle_from_level(f_lvl) or "cycle_lycee"
            f_mat = self._resolve_matiere_id(cname) or "mat_autre"
            if subj_filter and f_mat not in subj_filter:
                continue
            res_code = self._detect_resource_code(cname, cmime, "02")
            all_records.append({
                "file_id": tf["id"], "file_name": cname, "mime_type": cmime,
                "size_bytes": int(tf.get("size") or 0),
                "web_view_link": tf.get("webViewLink") or f"https://drive.google.com/file/d/{tf['id']}/view",
                "cycle_id": f_cycle, "matiere_id": f_mat, "level_code": f_lvl,
                "macro_unit": "", "micro_seq": "", "resource_code": res_code,
                "resource_type_label": RESOURCE_TYPE_LABELS.get(res_code, f"{res_code} - Autre"),
                "folder_id": target_folder, "folder_name": "EduGen_Catalogue_v4",
                "folder_path": "EduGen_Catalogue_v4",
            })

        def _scan_branch(branch: Dict[str, Any]) -> List[Dict[str, Any]]:
            client = self._get_drive_client()
            bname = branch["name"].strip()
            b_cycle = self._resolve_cycle_id(bname) or ""
            b_mat = self._resolve_matiere_id(bname) or ""
            b_lvl = self._extract_level_code_from_name(bname)
            if b_lvl and not b_cycle:
                b_cycle = self._infer_cycle_from_level(b_lvl)
            if subj_filter and b_mat and b_mat not in subj_filter:
                return []
            m_res = re.match(r"^(0[0-7])\s*-", bname)
            b_res = m_res.group(1) if m_res else "02"
            branch_records: List[Dict[str, Any]] = []
            self._walk_edugen_v4_subtree(
                branch["id"], bname, bname, b_cycle, b_mat, b_lvl,
                "", "", b_res, subj_filter, branch_records, client=client, depth=1
            )
            return branch_records

        with ThreadPoolExecutor(max_workers=Config.INDEX_WORKERS) as pool:
            futures = {pool.submit(_scan_branch, bf): bf["name"] for bf in top_folders}
            for fut in as_completed(futures):
                try:
                    all_records.extend(fut.result())
                except Exception as e:
                    logger.error(f"[Erreur Index EduGen v4] {futures[fut]}: {e}")

        cleared_stats: Dict[str, Any] = {}
        if reset_index:
            cleared_stats = db.clear_all_indexed_files(clear_qc=True, clear_preview_cache=True)
        count, sync_status = db.upsert_indexed_files(all_records, replace_all=reset_index)
        by_folder_map: Dict[str, Dict[str, Any]] = {}
        by_res: Dict[str, int] = {}
        by_subj: Dict[str, int] = {}
        for r in all_records:
            fp = r.get("folder_path", "EduGen_Catalogue_v4")
            rc = r.get("resource_code", "02")
            ms = r.get("matiere_id", "mat_autre")
            by_res[rc] = by_res.get(rc, 0) + 1
            by_subj[ms] = by_subj.get(ms, 0) + 1
            if fp not in by_folder_map:
                by_folder_map[fp] = {
                    "folder_path": fp,
                    "folder_id": r.get("folder_id", ""),
                    "matiere_id": ms,
                    "cycle_id": r.get("cycle_id", ""),
                    "level_code": r.get("level_code", ""),
                    "count": 0,
                    "by_resource": {},
                }
            by_folder_map[fp]["count"] += 1
            by_folder_map[fp]["by_resource"][rc] = by_folder_map[fp]["by_resource"].get(rc, 0) + 1

        by_folder_list = sorted(by_folder_map.values(), key=lambda x: (-x["count"], x["folder_path"]))
        del all_records
        gc.collect()
        return {
            "status": "ok",
            "folder_id": target_folder,
            "indexed_files": count,
            "folders_count": len(by_folder_list),
            "firestore_sync": sync_status,
            "cleared": cleared_stats,
            "by_folder": by_folder_list[:100],
            "by_resource_type": by_res,
            "by_subject": by_subj,
        }

    def index_fiches_finales_folder(self) -> Dict[str, Any]:
        return self.index_edugen_v4_folder()

    def download_file_as_docx_for_preview(self, file_id: str, file_name: str = "") -> Tuple[Optional[bytes], str]:
        """Télécharge un échantillon directement au format .docx depuis Google Drive (natif ou export Google Docs)."""
        client = self._get_drive_client()
        if not client or str(file_id).startswith(("DEMO_", "CURR_")):
            return None, f"{file_name or 'Echantillon'}.docx"
        try:
            meta = client.files().get(fileId=file_id, fields="name, mimeType", supportsAllDrives=True).execute()
            name = meta.get("name") or file_name or "Echantillon"
            mime_type = meta.get("mimeType") or ""
            docx_mime = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
            buffer = io.BytesIO()
            if mime_type == "application/vnd.google-apps.document":
                request = client.files().export_media(fileId=file_id, mimeType=docx_mime)
                clean_name = name if name.lower().endswith(".docx") else f"{name}.docx"
            else:
                request = client.files().get_media(fileId=file_id, supportsAllDrives=True)
                clean_name = name
            downloader = MediaIoBaseDownload(buffer, request, chunksize=2 * 1024 * 1024)
            done = False
            while not done:
                _, done = downloader.next_chunk()
            raw_bytes = buffer.getvalue()
            buffer.close()
            return raw_bytes, clean_name
        except Exception as e:
            logger.error(f"Erreur téléchargement échantillon DOCX ({file_id}): {e}")
            return None, f"{file_name or 'Echantillon'}.docx"

    def download_file_as_pdf_for_preview(self, file_id: str, file_name: str = "") -> Tuple[Optional[bytes], str]:
        client = self._get_drive_client()
        if not client or file_id.startswith(("DEMO_", "CURR_")):
            return None, f"{file_name or 'Apercu'}.pdf"
        try:
            meta = client.files().get(fileId=file_id, fields="name, mimeType", supportsAllDrives=True).execute()
            name, mime_type = meta.get("name", file_name or "Apercu"), meta.get("mimeType", "")
            clean_pdf_name = re.sub(r"\.(docx|pptx|doc)$", "", name, flags=re.IGNORECASE)
            if not clean_pdf_name.lower().endswith(".pdf"):
                clean_pdf_name += "_Apercu_Page1.pdf"
            buffer = io.BytesIO()
            if mime_type in ("application/vnd.google-apps.document", "application/vnd.google-apps.presentation"):
                request = client.files().export_media(fileId=file_id, mimeType="application/pdf")
            else:
                request = client.files().get_media(fileId=file_id, supportsAllDrives=True)
            downloader = MediaIoBaseDownload(buffer, request, chunksize=2 * 1024 * 1024)
            done = False
            while not done:
                _, done = downloader.next_chunk()
            raw_pdf = buffer.getvalue()
            buffer.close()
            if clean_pdf_name.lower().endswith(".pdf"):
                raw_pdf = _truncate_pdf_to_first_page(raw_pdf)
            return raw_pdf, clean_pdf_name
        except Exception as e:
            logger.error(f"Erreur export PDF preview ({file_id}): {e}")
            return None, f"{file_name or 'Apercu'}.pdf"

    def _create_folder(self, name: str, parent_id: Optional[str] = None, client=None) -> str:
        svc = client or self._get_drive_client()
        body: Dict[str, Any] = {"name": name, "mimeType": "application/vnd.google-apps.folder"}
        if parent_id:
            body["parents"] = [parent_id]
        return svc.files().create(body=body, fields="id", supportsAllDrives=True).execute()["id"]

    def grant_editor_access(self, folder_id: str, email: str) -> bool:
        svc = self._get_drive_client()
        if not svc or not folder_id or not email:
            return False
        try:
            svc.permissions().create(
                fileId=folder_id,
                body={"type": "user", "role": "writer", "emailAddress": email.strip()},
                sendNotificationEmail=True,
                supportsAllDrives=True,
            ).execute()
            return True
        except Exception as e:
            logger.error(f"[Drive Share] Échec partage éditeur {email}: {e}")
            return False

    def grant_readonly_access(self, folder_id: str, email: str, cloned_files: Optional[List[Dict[str, str]]] = None) -> str:
        """
        Pay After Delivery (Lecture seule révocable) :
        Partage le dossier en mode Lecteur ('reader') et active copyRequiresWriterPermission=True
        sur les fichiers pour bloquer téléchargement/copie tant que le paiement n'est pas confirmé.
        """
        svc = self._get_drive_client()
        if not svc or not folder_id or not email:
            return ""
        perm_id = ""
        try:
            try:
                svc.files().update(fileId=folder_id, body={"copyRequiresWriterPermission": True}, supportsAllDrives=True).execute()
            except Exception:
                pass
            for cf in (cloned_files or [])[:150]:
                fid = cf.get("file_id")
                if fid:
                    try:
                        svc.files().update(fileId=fid, body={"copyRequiresWriterPermission": True}, supportsAllDrives=True).execute()
                    except Exception:
                        pass
            res = svc.permissions().create(
                fileId=folder_id,
                body={"type": "user", "role": "reader", "emailAddress": email.strip()},
                sendNotificationEmail=True,
                fields="id",
                supportsAllDrives=True,
            ).execute()
            perm_id = str(res.get("id") or "")
        except Exception as e:
            logger.error(f"[Drive Share] Échec partage lecture seule {email}: {e}")
        return perm_id

    def unlock_and_upgrade_to_editor(self, folder_id: str, email: str, cloned_files: Optional[List[Dict[str, str]]] = None) -> bool:
        """Après paiement d'une commande Pay-After-Delivery : débloque copie/téléchargement et passe en Éditeur."""
        svc = self._get_drive_client()
        if not svc or not folder_id:
            return False
        try:
            try:
                svc.files().update(fileId=folder_id, body={"copyRequiresWriterPermission": False}, supportsAllDrives=True).execute()
            except Exception:
                pass
            for cf in (cloned_files or [])[:150]:
                fid = cf.get("file_id")
                if fid:
                    try:
                        svc.files().update(fileId=fid, body={"copyRequiresWriterPermission": False}, supportsAllDrives=True).execute()
                    except Exception:
                        pass
            return self.grant_editor_access(folder_id, email)
        except Exception as e:
            logger.error(f"[Drive Upgrade] Échec passage Éditeur {folder_id}: {e}")
            return False

    def revoke_drive_access(self, folder_id: str, permission_id: str = "", email: str = "") -> bool:
        """Révoque immédiatement l'accès Lecture Seule d'un dossier Drive en cas de non-paiement."""
        svc = self._get_drive_client()
        if not svc or not folder_id:
            return False
        try:
            if permission_id:
                svc.permissions().delete(fileId=folder_id, permissionId=permission_id, supportsAllDrives=True).execute()
                return True
            if email:
                perms = svc.permissions().list(fileId=folder_id, fields="permissions(id,emailAddress,role)", supportsAllDrives=True).execute().get("permissions", [])
                revoked = False
                for p in perms:
                    if str(p.get("emailAddress") or "").strip().lower() == email.strip().lower() and p.get("role") != "owner":
                        svc.permissions().delete(fileId=folder_id, permissionId=p["id"], supportsAllDrives=True).execute()
                        revoked = True
                return revoked
        except Exception as e:
            logger.error(f"[Drive Revoke] Échec révocation {folder_id} ({permission_id or email}): {e}")
        return False

    def list_social_proof_images(self, folder_id_override: str = "") -> List[Dict[str, str]]:
        """Liste les captures d'avis enseignants (images) dans le dossier Drive de preuve sociale."""
        cfg = db.get_panel_config(force_refresh=False)
        raw_fid = (folder_id_override or cfg.get("social_proof_folder_id") or Config.SOCIAL_PROOF_FOLDER_ID or "").strip()
        fid = extract_drive_folder_id(raw_fid)
        if not fid:
            return []
        svc = self._get_drive_client()
        if not svc:
            return []
        try:
            q = f"'{fid}' in parents and trashed = false and mimeType contains 'image/'"
            res = svc.files().list(q=q, fields="files(id,name,mimeType)", pageSize=30, supportsAllDrives=True, includeItemsFromAllDrives=True).execute()
            return list(res.get("files") or [])
        except Exception as e:
            logger.warning(f"[Social Proof] Échec lecture dossier {fid}: {e}")
            return []

    def clone_pack_folder_for_client(
        self, order_id: int, phone: str, client_email: str, cart_items: List[Dict[str, Any]], read_only: bool = False
    ) -> Tuple[str, str, List[Dict[str, str]]]:
        svc = self._get_drive_client()
        if not svc:
            return "", "", []

        first_slug = re.sub(r"[^A-Za-z0-9_-]", "_", f"{cart_items[0].get('level_code', 'Pack')}_{cart_items[0].get('matiere_id', 'mat')}") if cart_items else "Pack"
        root_folder_id = self._create_folder(
            f"EduGen_Commande_{order_id}_{phone[-6:]}_{first_slug}",
            parent_id=Config.CLIENT_CLONES_PARENT_FOLDER_ID or None,
            client=svc,
        )

        subfolder_cache: Dict[Tuple[str, ...], str] = {(): root_folder_id}
        folder_lock = threading.Lock()

        def ensure_subfolder(path_parts: Tuple[str, ...]) -> str:
            clean_parts = tuple(p.strip() for p in path_parts if p and p.strip())
            with folder_lock:
                if clean_parts in subfolder_cache:
                    return subfolder_cache[clean_parts]
            parent = ensure_subfolder(clean_parts[:-1]) if len(clean_parts) > 1 else root_folder_id
            with folder_lock:
                if clean_parts in subfolder_cache:
                    return subfolder_cache[clean_parts]
                new_id = self._create_folder(clean_parts[-1], parent_id=parent, client=self._get_drive_client())
                subfolder_cache[clean_parts] = new_id
                return new_id

        tasks: List[Tuple[Dict[str, Any], Tuple[str, ...]]] = []
        seen_ids = set()
        for item in cart_items:
            matched = db.query_indexed_files(
                item["cycle_id"], item["matiere_id"], item.get("level_code", ""),
                item.get("allowed_resource_codes") or ["02"], item.get("custom_note", ""),
            )
            for mf in matched:
                if mf["file_id"] in seen_ids or str(mf["file_id"]).startswith(("DEMO_", "CURR_")):
                    continue
                seen_ids.add(mf["file_id"])
                mat_label = SUBJECT_METADATA.get(mf.get("matiere_id", ""), {}).get("title", mf.get("matiere_id", ""))
                tasks.append((mf, (mf.get("level_code", ""), mat_label, mf.get("macro_unit", ""), mf.get("micro_seq", ""))))

        cloned_files: List[Dict[str, str]] = []

        if not tasks:
            try:
                svc.files().delete(fileId=root_folder_id, supportsAllDrives=True).execute()
            except Exception:
                pass
            return "", "", []

        def _copy_one(fmeta: Dict[str, Any], path_parts: Tuple[str, ...]) -> Optional[Dict[str, str]]:
            dest_folder_id = ensure_subfolder(path_parts)
            for attempt in range(3):
                try:
                    copied = self._get_drive_client().files().copy(
                        fileId=fmeta["file_id"],
                        body={"name": fmeta["file_name"], "parents": [dest_folder_id]},
                        fields="id, name, mimeType",
                        supportsAllDrives=True,
                    ).execute()
                    return {
                        "file_id": copied["id"], "file_name": copied.get("name", fmeta["file_name"]),
                        "mime_type": copied.get("mimeType", fmeta.get("mime_type", "")),
                        "rel_path": "/".join(p for p in path_parts if p),
                    }
                except Exception as e:
                    err_low = str(e).lower()
                    if "storagequotaexceeded" in err_low or ("quota" in err_low and "exceeded" in err_low):
                        logger.warning(f"[Drive Clone] Quota Drive compte de service saturé ({fmeta['file_id']}): {e}")
                        return None
                    if attempt < 2 and any(tok in err_low for tok in ("429", "403", "ratelimit", "userratelimit", "500", "503")):
                        time.sleep(0.8 * (2 ** attempt))
                        continue
                    logger.warning(f"[Drive Clone] Échec copie {fmeta['file_id']}: {e}")
                    return None
            return None

        with ThreadPoolExecutor(max_workers=Config.CLONE_WORKERS) as pool:
            for fut in as_completed([pool.submit(_copy_one, fm, pp) for fm, pp in tasks]):
                res = fut.result()
                if res:
                    cloned_files.append(res)

        if not cloned_files:
            try:
                svc.files().delete(fileId=root_folder_id, supportsAllDrives=True).execute()
            except Exception:
                pass
            gc.collect()
            return "", "", []

        if client_email:
            if read_only:
                self.grant_readonly_access(root_folder_id, client_email, cloned_files=cloned_files)
            else:
                self.grant_editor_access(root_folder_id, client_email)

        gc.collect()
        return root_folder_id, f"https://drive.google.com/drive/folders/{root_folder_id}", cloned_files

    def _apply_replacements_to_google_doc(self, file_id: str, replacements: List[Dict[str, str]], append_text: str = "") -> bool:
        docs_svc = self._get_docs_client()
        if not docs_svc:
            return False
        reqs: List[Dict[str, Any]] = [
            {"replaceAllText": {"containsText": {"text": r["find"], "matchCase": False}, "replaceText": r.get("replace", "")}}
            for r in replacements if r.get("find")
        ]
        if append_text:
            doc = docs_svc.documents().get(documentId=file_id).execute()
            end_idx = max(1, doc.get("body", {}).get("content", [{}])[-1].get("endIndex", 2) - 1)
            reqs.append({"insertText": {"location": {"index": end_idx}, "text": f"\n{append_text}\n"}})
        if not reqs:
            return False
        docs_svc.documents().batchUpdate(documentId=file_id, body={"requests": reqs}).execute()
        return True

    def _apply_replacements_to_docx_on_drive(self, file_id: str, replacements: List[Dict[str, str]], append_text: str = "") -> bool:
        if not PYTHON_DOCX_AVAILABLE:
            return False
        svc = self._get_drive_client()
        if not svc:
            return False
        tmp_fd, tmp_path = tempfile.mkstemp(suffix=".docx", prefix="sav_edit_")
        os.close(tmp_fd)
        try:
            with open(tmp_path, "wb") as fh:
                downloader = MediaIoBaseDownload(fh, svc.files().get_media(fileId=file_id, supportsAllDrives=True), chunksize=2 * 1024 * 1024)
                done = False
                while not done:
                    _, done = downloader.next_chunk()

            document = python_docx.Document(tmp_path)
            changed = False

            def _rep_para(para):
                nonlocal changed
                txt = para.text
                if not txt:
                    return
                new_txt = txt
                for r in replacements:
                    if r.get("find") and r["find"] in new_txt:
                        new_txt = new_txt.replace(r["find"], r.get("replace", ""))
                if new_txt != txt:
                    para.text = new_txt
                    changed = True

            for p in document.paragraphs:
                _rep_para(p)
            for t in document.tables:
                for row in t.rows:
                    for cell in row.cells:
                        for p in cell.paragraphs:
                            _rep_para(p)
            for s in document.sections:
                for p in s.header.paragraphs:
                    _rep_para(p)
                for p in s.footer.paragraphs:
                    _rep_para(p)
            if append_text:
                document.add_paragraph(append_text)
                changed = True
            if not changed:
                return False

            document.save(tmp_path)
            media = MediaFileUpload(tmp_path, mimetype="application/vnd.openxmlformats-officedocument.wordprocessingml.document", resumable=True)
            svc.files().update(fileId=file_id, media_body=media, supportsAllDrives=True).execute()
            return True
        except Exception as e:
            logger.warning(f"[SAV DOCX] Échec {file_id}: {e}")
            return False
        finally:
            if os.path.exists(tmp_path):
                try:
                    os.remove(tmp_path)
                except OSError:
                    pass

    def execute_client_modification(self, order: Dict[str, Any], plan: Dict[str, Any]) -> Tuple[int, List[str]]:
        action = plan.get("action", "answer_only")
        cloned_files = order.get("cloned_files") or []
        cloned_folder_id = order.get("cloned_folder_id", "")
        modified: List[str] = []

        if action == "grant_editor_email":
            new_email = extract_and_fix_email(str(plan.get("new_email", "")))
            if new_email and self.grant_editor_access(cloned_folder_id, new_email):
                return 1, [f"Éditeur ajouté : {new_email}"]
            return 0, []

        if action == "rename_file":
            query = str(plan.get("target_file_query", "")).lower().strip()
            new_name = str(plan.get("new_name", "")).strip()
            svc = self._get_drive_client()
            if svc and query and new_name:
                for cf in cloned_files:
                    if query in cf["file_name"].lower():
                        svc.files().update(fileId=cf["file_id"], body={"name": new_name}, supportsAllDrives=True).execute()
                        modified.append(f"{cf['file_name']} -> {new_name}")
                        break
            return len(modified), modified

        if action in ("replace_text_all", "replace_text_file", "append_text_file"):
            replacements = plan.get("replacements") or []
            append_text = str(plan.get("append_text") or "")
            query = str(plan.get("target_file_query") or "").lower().strip()
            targets = [cf for cf in cloned_files if query in cf["file_name"].lower() or query in cf.get("rel_path", "").lower()][:5] if (action != "replace_text_all" and query) else cloned_files[:40]
            for cf in targets:
                mime = cf.get("mime_type", "")
                ok = False
                if mime == "application/vnd.google-apps.document":
                    ok = self._apply_replacements_to_google_doc(cf["file_id"], replacements, append_text)
                elif mime == "application/vnd.openxmlformats-officedocument.wordprocessingml.document" or cf["file_name"].lower().endswith(".docx"):
                    ok = self._apply_replacements_to_docx_on_drive(cf["file_id"], replacements, append_text)
                if ok:
                    modified.append(cf["file_name"])
            gc.collect()
            return len(modified), modified
        return 0, []

    def _download_drive_file_bytes(self, file_id: str, mime_type: str = "") -> Tuple[Optional[bytes], str]:
        """Télécharge un fichier Drive (ou exporte un Google Doc/Sheet/Slide en Office) avec retry 429/5xx."""
        svc = self._get_drive_client()
        if not svc or not file_id or str(file_id).startswith(("DEMO_", "CURR_")):
            return None, ""
        export_map = {
            "application/vnd.google-apps.document": ("application/vnd.openxmlformats-officedocument.wordprocessingml.document", ".docx"),
            "application/vnd.google-apps.spreadsheet": ("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", ".xlsx"),
            "application/vnd.google-apps.presentation": ("application/vnd.openxmlformats-officedocument.presentationml.presentation", ".pptx"),
        }
        for attempt in range(3):
            try:
                if mime_type in export_map:
                    exp_mime, exp_ext = export_map[mime_type]
                    req = svc.files().export_media(fileId=file_id, mimeType=exp_mime)
                else:
                    exp_ext = ""
                    req = svc.files().get_media(fileId=file_id, supportsAllDrives=True)
                buf = io.BytesIO()
                downloader = MediaIoBaseDownload(buf, req)
                done = False
                while not done:
                    _, done = downloader.next_chunk()
                return buf.getvalue(), exp_ext
            except Exception as e:
                if attempt < 2 and any(tok in str(e).lower() for tok in ("429", "403", "ratelimit", "500", "503")):
                    time.sleep(0.8 * (2 ** attempt))
                    continue
                logger.warning(f"[Drive ZIP] Échec téléchargement {file_id}: {e}")
                return None, ""
        return None, ""

    def build_order_zip_archive(
        self,
        order_id: int,
        cloned_files: List[Dict[str, str]],
        cart_items: List[Dict[str, Any]],
        dest_folder_id: str = "",
    ) -> Tuple[Optional[bytes], str, str, int, float]:
        """
        Compile les fichiers commandés dans une archive .zip.
        - Si taille <= EMAIL_MAX_ZIP_MB (défaut 20 Mo) : retourne zip_bytes pour pièce jointe email directe.
        - Si taille > EMAIL_MAX_ZIP_MB : téléverse le .zip sur Drive et retourne un lien de téléchargement direct.
        Retourne : (zip_bytes_or_none, zip_filename, zip_download_url, zipped_count, size_mb)
        """
        first_slug = re.sub(
            r"[^A-Za-z0-9_-]",
            "_",
            f"{cart_items[0].get('level_code', 'Pack')}_{cart_items[0].get('matiere_id', 'mat')}",
        ) if cart_items else "Pack"
        zip_filename = f"Pack_{first_slug}_Cmd{order_id}.zip"

        # Source des fichiers : priorité aux fichiers clonés, sinon index Drive direct
        source_files: List[Dict[str, str]] = list(cloned_files or [])
        if not source_files and cart_items:
            seen_ids = set()
            for item in cart_items:
                matched = db.query_indexed_files(
                    item.get("cycle_id", ""),
                    item.get("matiere_id", ""),
                    item.get("level_code", ""),
                    item.get("allowed_resource_codes") or ["02"],
                    item.get("custom_note", ""),
                )
                for mf in matched:
                    fid = str(mf.get("file_id") or "")
                    if not fid or fid in seen_ids or fid.startswith(("DEMO_", "CURR_")):
                        continue
                    seen_ids.add(fid)
                    rel = "/".join(p for p in (mf.get("level_code", ""), mf.get("macro_unit", ""), mf.get("micro_seq", "")) if p)
                    source_files.append({
                        "file_id": fid,
                        "file_name": str(mf.get("file_name") or f"{fid}.docx"),
                        "mime_type": str(mf.get("mime_type") or ""),
                        "rel_path": rel,
                    })

        if not source_files and cart_items:
            logger.warning(f"[ZIP] Cmd #{order_id}: 0 fichier trouvé pour codes stricts, élargissement sans 07...")
            for item in cart_items:
                matched_any = db.query_indexed_files(item.get("cycle_id", ""), item.get("matiere_id", ""), item.get("level_code", ""), None, item.get("custom_note", ""))
                for mf in matched_any:
                    if str(mf.get("resource_code", "02")) == "07" or str(mf.get("file_id", "")).startswith(("DEMO_", "CURR_")):
                        continue
                    source_files.append({"file_id": mf["file_id"], "file_name": mf.get("file_name", "doc.docx"), "mime_type": mf.get("mime_type", ""), "rel_path": mf.get("level_code", "")})
        if not source_files or not self._get_drive_client():
            logger.error(f"[ZIP] Cmd #{order_id}: abandon (source_files={len(source_files)}, drive_ok={bool(self._get_drive_client())})")
            return None, zip_filename, "", 0, 0.0

        def _fetch_one(finfo: Dict[str, str]) -> Optional[Tuple[str, bytes]]:
            raw, exp_ext = self._download_drive_file_bytes(finfo["file_id"], finfo.get("mime_type", ""))
            if not raw:
                return None
            fname = str(finfo.get("file_name") or "document.docx").strip()
            if exp_ext and not fname.lower().endswith(exp_ext):
                fname += exp_ext
            rel = str(finfo.get("rel_path") or "").strip("/")
            arcname = f"{rel}/{fname}" if rel else fname
            return arcname, raw

        downloaded_entries: List[Tuple[str, bytes]] = []
        used_names = set()
        with ThreadPoolExecutor(max_workers=4) as pool:
            for fut in as_completed([pool.submit(_fetch_one, fi) for fi in source_files[:250]]):
                res = fut.result()
                if not res:
                    continue
                arcname, raw = res
                if arcname in used_names:
                    arcname = f"{len(downloaded_entries)}_{arcname}"
                used_names.add(arcname)
                downloaded_entries.append((arcname, raw))

        zipped_count = len(downloaded_entries)
        logger.info(f"[ZIP] Cmd #{order_id}: {zipped_count}/{len(source_files)} fichiers téléchargés depuis Drive")
        if zipped_count == 0:
            return None, zip_filename, "", 0, 0.0

        zip_buf = io.BytesIO()
        with zipfile.ZipFile(zip_buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            for arcname, raw in downloaded_entries:
                zf.writestr(arcname, raw)

        zip_bytes = zip_buf.getvalue()
        size_mb = round(len(zip_bytes) / (1024 * 1024), 2)
        max_bytes = int(max(1.0, float(Config.EMAIL_MAX_ZIP_MB)) * 1024 * 1024)
        if len(zip_bytes) <= max_bytes:
            return zip_bytes, zip_filename, "", zipped_count, size_mb

        # Archive trop lourde pour une pièce jointe SMTP (> EMAIL_MAX_ZIP_MB) -> hébergement Drive avec lien direct
        zip_download_url = ""
        try:
            svc = self._get_drive_client()
            if svc:
                meta: Dict[str, Any] = {"name": zip_filename, "mimeType": "application/zip"}
                if dest_folder_id:
                    meta["parents"] = [dest_folder_id]
                elif Config.CLIENT_CLONES_PARENT_FOLDER_ID:
                    meta["parents"] = [Config.CLIENT_CLONES_PARENT_FOLDER_ID]
                media = MediaIoBaseUpload(io.BytesIO(zip_bytes), mimetype="application/zip", resumable=True)
                uploaded = svc.files().create(body=meta, media_body=media, fields="id", supportsAllDrives=True).execute()
                zid = uploaded.get("id", "")
                if zid:
                    svc.permissions().create(
                        fileId=zid,
                        body={"type": "anyone", "role": "reader"},
                        supportsAllDrives=True,
                    ).execute()
                    zip_download_url = f"https://drive.google.com/uc?export=download&id={zid}"
        except Exception as e:
            logger.error(f"[Drive ZIP] Échec upload archive > {Config.EMAIL_MAX_ZIP_MB} Mo: {e}")
        if not zip_download_url:
            part_limit = int(max(2.0, float(Config.EMAIL_PART_MAX_MB)) * 1024 * 1024)
            parts_out: List[Tuple[bytes, str, int, float]] = []
            cur_entries: List[Tuple[str, bytes]] = []
            cur_est = 0
            for arcname, raw in downloaded_entries:
                est_add = int(len(raw) * 0.9) + 256
                if cur_entries and (cur_est + est_add) > part_limit:
                    pbuf = io.BytesIO()
                    with zipfile.ZipFile(pbuf, "w", compression=zipfile.ZIP_DEFLATED) as zfp:
                        for a_n, a_r in cur_entries:
                            zfp.writestr(a_n, a_r)
                    pb = pbuf.getvalue()
                    parts_out.append((pb, f"_Part{len(parts_out)+1}", len(cur_entries), round(len(pb) / 1048576, 2)))
                    cur_entries, cur_est = [], 0
                cur_entries.append((arcname, raw))
                cur_est += est_add
            if cur_entries:
                pbuf = io.BytesIO()
                with zipfile.ZipFile(pbuf, "w", compression=zipfile.ZIP_DEFLATED) as zfp:
                    for a_n, a_r in cur_entries:
                        zfp.writestr(a_n, a_r)
                pb = pbuf.getvalue()
                parts_out.append((pb, f"_Part{len(parts_out)+1}", len(cur_entries), round(len(pb) / 1048576, 2)))
            if parts_out:
                total_p = len(parts_out)
                final_parts = [(pb, zip_filename.replace(".zip", f"_Part{i+1}_sur_{total_p}.zip"), cnt, mb) for i, (pb, _, cnt, mb) in enumerate(parts_out)]
                self._last_zip_parts_by_order = getattr(self, "_last_zip_parts_by_order", {})
                self._last_zip_parts_by_order[order_id] = final_parts
                logger.info(f"[ZIP] Cmd #{order_id}: découpé en {total_p} parties ({zipped_count} fichiers au total, {size_mb} Mo)")
                gc.collect()
                return final_parts[0][0], final_parts[0][1], "", zipped_count, size_mb
        gc.collect()
        return None, zip_filename, zip_download_url, zipped_count, size_mb

    def send_delivery_email_with_clone_link(
        self,
        recipient_email: str,
        order_id: int,
        folder_url: str,
        cart_items: List[Dict[str, Any]],
        file_count: int,
        zip_bytes: Optional[bytes] = None,
        zip_filename: str = "",
        zip_download_url: str = "",
        lang: str = "fr",
    ) -> Tuple[bool, str]:
        if not recipient_email:
            return False, "Adresse email absente"
        if not (Config.BREVO_API_KEY or Config.RESEND_API_KEY) and (not Config.SMTP_USER or not Config.SMTP_PASSWORD):
            return False, "Email non configuré (ajoutez BREVO_API_KEY ou RESEND_API_KEY sur Render)"
        try:
            l = lang if lang in ("fr", "en", "ar") else "fr"
            msg = EmailMessage()
            sender_addr = re.sub(r"[\r\n]+", "", (Config.SMTP_FROM or Config.SMTP_USER or "")).strip()
            clean_sender_name = re.sub(r"[\r\n]+", " ", str(Config.SENDER_NAME or "EduGen")).strip()
            recipient_email = re.sub(r"[\r\n]+", "", str(recipient_email or "")).strip()
            msg["From"] = f"{clean_sender_name} <{sender_addr}>"
            msg["To"] = recipient_email
            items_html = "".join(
                f"<li><strong>{i.get('matiere_label', '')} ({i.get('annee_label', '')})</strong></li>"
                for i in (cart_items or [])
            )

            if l == "en":
                msg["Subject"] = f"Your teaching pack is ready (Order #{order_id})"
                zip_note = (
                    f"<p>Your complete archive <strong>{zip_filename}</strong> is attached directly to this email.</p>"
                    if zip_bytes else (
                        f"<p><a href='{zip_download_url}' style='background:#1d4ed8;color:#fff;padding:10px 18px;border-radius:6px;text-decoration:none;'>Download complete ZIP archive ({zip_filename})</a></p>"
                        if zip_download_url else ""
                    )
                )
                drive_btn = f"<p><a href='{folder_url}' style='background:#0b8043;color:#fff;padding:10px 18px;border-radius:6px;text-decoration:none;'>Open your Google Drive folder</a></p>" if folder_url else ""
                plain = f"Your order #{order_id} is ready." + (f" ZIP link: {zip_download_url}" if zip_download_url else "") + (f" Drive folder: {folder_url}" if folder_url else "")
                html = f"<html lang='en'><body style='font-family:Arial,sans-serif;'><h3>Your teaching pack is ready</h3><ul>{items_html}</ul>{zip_note}{drive_btn}</body></html>"
            elif l == "ar":
                msg["Subject"] = f"حقيبتك البيداغوجية جاهزة (الطلب #{order_id})"
                zip_note = (
                    f"<p>تجد الملف المضغوط <strong>{zip_filename}</strong> مرفقاً مباشرة مع هذا البريد.</p>"
                    if zip_bytes else (
                        f"<p><a href='{zip_download_url}' style='background:#1d4ed8;color:#fff;padding:10px 18px;border-radius:6px;text-decoration:none;'>تحميل الملف المضغوط (.zip)</a></p>"
                        if zip_download_url else ""
                    )
                )
                drive_btn = f"<p><a href='{folder_url}' style='background:#0b8043;color:#fff;padding:10px 18px;border-radius:6px;text-decoration:none;'>فتح مجلدك على Google Drive</a></p>" if folder_url else ""
                plain = f"تم تأكيد طلبك #{order_id}." + (f" رابط التحميل المباشر (.zip): {zip_download_url}" if zip_download_url else "") + (f" رابط مجلدك: {folder_url}" if folder_url else "")
                html = f"<html lang='ar' dir='rtl'><body style='font-family:Tahoma,Arial;direction:rtl;'><h3>حقيبتك جاهزة للتعديل</h3><ul>{items_html}</ul>{zip_note}{drive_btn}</body></html>"
            else:
                msg["Subject"] = f"Votre pack pédagogique est prêt (Commande #{order_id})"
                zip_note = (
                    f"<p>Votre archive complète <strong>{zip_filename}</strong> est jointe directement à cet email.</p>"
                    if zip_bytes else (
                        f"<p><a href='{zip_download_url}' style='background:#1d4ed8;color:#fff;padding:10px 18px;border-radius:6px;text-decoration:none;'>Télécharger le pack complet (.zip)</a></p>"
                        if zip_download_url else ""
                    )
                )
                drive_btn = f"<p><a href='{folder_url}' style='background:#0b8043;color:#fff;padding:10px 18px;border-radius:6px;text-decoration:none;'>Ouvrir votre dossier Google Drive</a></p>" if folder_url else ""
                plain = f"Votre commande #{order_id} est prête." + (f" Téléchargement ZIP : {zip_download_url}" if zip_download_url else "") + (f" Dossier Drive : {folder_url}" if folder_url else "")
                html = f"<html lang='fr'><body style='font-family:Arial,sans-serif;'><h3>Votre pack pédagogique est prêt</h3><ul>{items_html}</ul>{zip_note}{drive_btn}</body></html>"

            msg.set_content(plain)
            msg.add_alternative(html, subtype="html")
            if zip_bytes and zip_filename:
                msg.add_attachment(zip_bytes, maintype="application", subtype="zip", filename=zip_filename)

            if Config.BREVO_API_KEY:
                import base64 as _b64
                brevo_payload: Dict[str, Any] = {
                    "sender": {"name": Config.SENDER_NAME, "email": sender_addr},
                    "to": [{"email": recipient_email}],
                    "subject": msg["Subject"],
                    "htmlContent": html,
                }
                if zip_bytes and zip_filename:
                    brevo_payload["attachment"] = [{"name": zip_filename, "content": _b64.b64encode(zip_bytes).decode("ascii")}]
                r_br = httpx.post(
                    "https://api.brevo.com/v3/smtp/email",
                    headers={"api-key": Config.BREVO_API_KEY, "Content-Type": "application/json"},
                    json=brevo_payload,
                    timeout=20.0,
                )
                if 200 <= r_br.status_code < 300:
                    logger.info(f"[Email Brevo] OK -> {recipient_email} (Cmd #{order_id})")
                    return True, "Email envoyé (Brevo)"
                logger.error(f"[Email Brevo] HTTP {r_br.status_code}: {r_br.text[:220]}")
                return False, f"Brevo HTTP {r_br.status_code}: {r_br.text[:120]}"

            if Config.RESEND_API_KEY:
                import base64 as _b64
                resend_payload: Dict[str, Any] = {
                    "from": msg["From"],
                    "to": [recipient_email],
                    "subject": msg["Subject"],
                    "html": html,
                }
                if zip_bytes and zip_filename:
                    resend_payload["attachments"] = [{"filename": zip_filename, "content": _b64.b64encode(zip_bytes).decode("ascii")}]
                r_res = httpx.post(
                    "https://api.resend.com/emails",
                    headers={"Authorization": f"Bearer {Config.RESEND_API_KEY}", "Content-Type": "application/json"},
                    json=resend_payload,
                    timeout=30.0,
                )
                if 200 <= r_res.status_code < 300:
                    return True, "Email envoyé (Resend)"
                logger.warning(f"Resend HTTP {r_res.status_code}: {r_res.text[:160]}")

            ipv4_host = Config.SMTP_HOST
            try:
                infos = socket.getaddrinfo(Config.SMTP_HOST, int(Config.SMTP_PORT), socket.AF_INET, socket.SOCK_STREAM)
                if infos:
                    ipv4_host = infos[0][4][0]
            except Exception:
                pass

            last_smtp_err = ""
            ports_to_try = [587, 465] if int(Config.SMTP_PORT) == 587 else [int(Config.SMTP_PORT), 587]
            for port_try in ports_to_try:
                try:
                    if port_try == 587:
                        with smtplib.SMTP(ipv4_host, 587, timeout=7) as server:
                            server.ehlo()
                            server.starttls()
                            server.ehlo()
                            server.login(Config.SMTP_USER, Config.SMTP_PASSWORD)
                            server.send_message(msg)
                    else:
                        with smtplib.SMTP_SSL(ipv4_host, port_try, timeout=7) as server:
                            server.login(Config.SMTP_USER, Config.SMTP_PASSWORD)
                            server.send_message(msg)
                    return True, f"Email envoyé (SMTP:{port_try})"
                except Exception as se:
                    last_smtp_err = str(se)
            logger.error(f"Erreur email SMTP: {last_smtp_err}")
            return False, f"Erreur SMTP: {last_smtp_err[:120]}"
        except Exception as e:
            logger.error(f"Erreur email SMTP: {e}")
            return False, f"Erreur SMTP: {str(e)[:120]}"


drive_service = GoogleWorkspaceDeliveryAndSupportService()


# ==============================================================================
# 5. CATALOGUE HELPERS
# ==============================================================================
FORMULES_LABELS = {
    "type_gen_all_matieres_year": "حقيبة القسم الشاملة — كل المواد (Drive خاص)",
    "type_gen_all_matieres_unit": "حقيبة القسم — فصل/وحدة كل المواد",
    "type_annee": "السنة كاملة (Word + Google Docs — كل الشعب)",
    "type_unite": "وحدة / مشروع كامل",
    "type_sequence": "مقطع تعلمي محدد",
    "type_megapack": "Mega-Pack كل مستويات الطور",
    "type_megapack_vip": "Mega-Pack VIP شامل كل الإضافات",
    "type_standalone_supp": "باقة الإضافات المستقلة",
}


def build_catalog_item(
    cycle_id: str, matiere_id: str, annee_id: str, type_id: str,
    selected_supplements: Optional[List[str]] = None, custom_note: str = "",
    style_pref: str = "",
) -> Dict[str, Any]:
    if type_id in ("type_gen_all_matieres_year", "type_gen_all_matieres_unit"):
        matiere_id = "mat_all_ap"
    annee_obj = next((a for a in ANNEES_PAR_CYCLE.get(cycle_id, []) if a["id"] == annee_id), {"id": annee_id, "level_code": "4AP", "title": annee_id})
    supps = list(SUPPLEMENTS_CATALOG.keys()) if type_id == "type_megapack_vip" else list(selected_supplements or [])
    base_price = get_base_price_for_selection(cycle_id, matiere_id, annee_id, type_id)
    addon_unit = get_addon_unit_price(cycle_id, matiere_id, type_id)
    sp_clean = str(style_pref or "").strip().lower()
    adaptee_extra = Config.ADAPTEE_SURCHARGE_DZD if (sp_clean == "adaptee" and type_id == "type_annee" and cycle_id in ("cycle_moyen", "cycle_lycee")) else 0
    if type_id == "type_standalone_supp":
        total_item_price, base_price = max(1, len(supps)) * addon_unit, 0
    elif type_id == "type_megapack_vip":
        total_item_price = base_price
    else:
        total_item_price = base_price + adaptee_extra + (len(supps) * addon_unit)

    allowed_res_codes: List[str] = [] if type_id == "type_standalone_supp" else ["02"]
    for sid in supps:
        for rcode in SUPPLEMENTS_CATALOG.get(sid, {}).get("resource_codes", []):
            if rcode not in allowed_res_codes:
                allowed_res_codes.append(rcode)

    return {
        "sku": f"{cycle_id}__{matiere_id}__{annee_id}__{type_id}",
        "cycle_id": cycle_id, "cycle_label": CYCLES.get(cycle_id, cycle_id),
        "matiere_id": matiere_id, "matiere_label": SUBJECT_METADATA.get(matiere_id, {}).get("title", matiere_id),
        "annee_id": annee_id, "level_code": annee_obj["level_code"], "annee_label": annee_obj["title"],
        "type_id": type_id, "type_label": FORMULES_LABELS.get(type_id, type_id),
        "base_price_dzd": base_price, "addon_unit_price_dzd": addon_unit,
        "selected_supplements": supps, "allowed_resource_codes": allowed_res_codes,
        "price_dzd": total_item_price, "custom_note": custom_note, "style_pref": sp_clean,
        "requires_custom_text": type_id in ("type_unite", "type_sequence", "type_gen_all_matieres_unit") and not custom_note,
        "custom_prompt_type": "UNITE" if type_id in ("type_unite", "type_gen_all_matieres_unit") else ("SEQUENCE" if type_id == "type_sequence" else None),
    }


def get_exact_titles_and_sample_docx(phone: str, item: Dict[str, Any]) -> Tuple[List[str], Optional[Dict[str, Any]], int, bool]:
    req_codes = list(item.get("allowed_resource_codes") or ["02"])
    indexed_files = db.query_indexed_files(
        item["cycle_id"], item["matiere_id"], item["level_code"],
        req_codes, item.get("custom_note", ""),
    )
    # Règle stricte : ne JAMAIS substituer un cours/log quand un type précis (examens 04, TD 03, flashcards 05, progressions 00/01) est demandé.
    # On autorise l'élargissement uniquement si c'est une demande générique de cours ("02") et que le dossier n'est pas sous-classé.
    if not indexed_files and req_codes == ["02"]:
        all_lvl = db.query_indexed_files(item["cycle_id"], item["matiere_id"], item["level_code"], None, item.get("custom_note", ""))
        indexed_files = [f for f in all_lvl if str(f.get("resource_code") or "02") not in ("00", "01", "07")]
    style_pref = str(item.get("style_pref") or "").strip().lower()
    if style_pref == "adaptee" and indexed_files:
        styled = [f for f in indexed_files if any(k in str(f.get("file_name", "")).lower() for k in ("adapt", "integr", "intég"))]
        if styled:
            indexed_files = styled
    elif style_pref == "manuel" and indexed_files:
        styled = [f for f in indexed_files if ("manuel" in str(f.get("file_name", "")).lower() or "textbook" in str(f.get("file_name", "")).lower()) and not any(k in str(f.get("file_name", "")).lower() for k in ("adapt", "integr", "intég"))]
        if styled:
            indexed_files = styled
    titles = [f["file_name"] for f in indexed_files] if indexed_files else []
    sample_file, used_count, limit_reached = db.allocate_free_sample_file(phone, indexed_files, Config.MAX_FREE_SAMPLES_PER_USER)
    return titles, sample_file, used_count, limit_reached


# ==============================================================================
# 6. ASSISTANT IA (VENTE + VISION IMAGE/PDF + SAV API)
# ==============================================================================
_RUNTIME_EMOJI_RE = re.compile("[\U0001F100-\U0001FAFF\u2600-\u27BF\u2300-\u23FF]+")



def strip_emojis_pro(text: str) -> str:
    cleaned = _RUNTIME_EMOJI_RE.sub("", str(text or "")).replace("\ufe0f", "")
    # Rule 09: Corriger le bug de script mixte "mذكرات" -> "مذكرات"
    cleaned = re.sub(r"\bm(?=[\u0600-\u06FF])", "م", cleaned, flags=re.I)
    # Rule 09: Empêcher la corruption WhatsApp ":*" -> emoji bisou
    cleaned = re.sub(r"\*([^*\n]+?)\s*:\*(?=\s|$)", r"*\1* :", cleaned)
    cleaned = cleaned.replace(":*", ":")
    return re.sub(r"  +", " ", cleaned).strip()


def split_into_scannable_bubbles(text: str, max_chars: int = 320) -> List[str]:
    """Rule 09 + v2.0: Supporte le séparateur explicite |||SPLIT||| et découpe les murs de texte (>320 chars) en 2 bulles lisibles."""
    raw_str = str(text or "")
    raw_str = re.sub(r"\[(?:STATE|TAG):[^\]]+\]", "", raw_str).strip()
    if "|||SPLIT|||" in raw_str:
        return [strip_emojis_pro(p) for p in raw_str.split("|||SPLIT|||") if strip_emojis_pro(p)][:3]
    clean = strip_emojis_pro(raw_str)
    if len(clean) <= max_chars:
        return [clean] if clean else []
    parts = [p.strip() for p in re.split(r"\n\n+", clean) if p.strip()]
    if len(parts) >= 2:
        b1, b2_parts = parts[0], parts[1:]
        while len(b2_parts) > 1 and len(b1) + len(b2_parts[0]) + 2 <= max_chars:
            b1 = f"{b1}\n\n{b2_parts.pop(0)}"
        b2 = "\n\n".join(b2_parts)
        return [b1[:max_chars * 2], b2[:max_chars * 2]]
    cut = clean.rfind(". ", 120, max_chars)
    if cut == -1:
        cut = clean.rfind("\n", 120, max_chars)
    if cut > 80:
        return [clean[:cut + 1].strip(), clean[cut + 1:].strip()]
    return [clean]


def _extract_json_object(raw_text: str) -> Optional[Dict[str, Any]]:
    if not raw_text:
        return None
    s = raw_text.strip()
    if s.startswith("```"):
        s = re.sub(r"^```(?:json)?\s*", "", s, flags=re.I)
        s = re.sub(r"\s*```$", "", s)
    try:
        obj = json.loads(s)
        return obj if isinstance(obj, dict) else None
    except Exception:
        m = re.search(r"\{[\s\S]*\}", s)
        if m:
            try:
                obj = json.loads(m.group(0))
                return obj if isinstance(obj, dict) else None
            except Exception:
                pass
        m_rep = re.search(r'"reply_ar"\s*:\s*"((?:[^"\\]|\\.)*)"', s)
        if m_rep:
            try:
                rep_val = json.loads('"' + m_rep.group(1) + '"')
                return {"reply_ar": rep_val}
            except Exception:
                return {"reply_ar": m_rep.group(1)}
    return None


class SmartTeacherAIAssistant:
    """Routeur LLM gratuit résilient : GroqCloud (primaire) -> OpenRouter openrouter/free (fallback 1) -> Gemini (fallback 2 + Vision)."""

    def __init__(self):
        self.gemini_client = genai.Client(api_key=Config.GEMINI_API_KEY) if (GEMINI_AVAILABLE and Config.GEMINI_API_KEY) else None
        self.http = httpx.AsyncClient(timeout=22.0)

    def _get_llm_creds(self) -> Dict[str, str]:
        cfg = db.get_panel_config(force_refresh=False) if db.client is not None else DEFAULT_PANEL_CONFIG
        gk = str(cfg.get("groq_api_key") or Config.GROQ_API_KEY or os.getenv("GROQ_API_KEY") or os.getenv("GROQ_KEY") or "").strip().strip('"').strip("'")
        ok = str(cfg.get("openrouter_api_key") or Config.OPENROUTER_API_KEY or os.getenv("OPENROUTER_API_KEY") or os.getenv("OPENROUTER_KEY") or "").strip().strip('"').strip("'")
        return {
            "groq_key": gk,
            "groq_model": str(cfg.get("groq_model") or Config.GROQ_MODEL or "llama-3.3-70b-versatile").strip(),
            "openrouter_key": ok,
            "openrouter_model": str(cfg.get("openrouter_model") or Config.OPENROUTER_MODEL or "openrouter/free").strip(),
        }

    def get_providers_status(self) -> Dict[str, bool]:
        creds = self._get_llm_creds()
        return {
            "groq": bool(creds["groq_key"]),
            "openrouter": bool(creds["openrouter_key"]),
            "gemini": bool(self.gemini_client),
        }

    async def _call_openai_compat_json(
        self, url: str, api_key: str, model: str, system_prompt: str, user_text: str,
        extra_headers: Optional[Dict[str, str]] = None, diag_out: Optional[Dict[str, Any]] = None, diag_key: str = ""
    ) -> Optional[Dict[str, Any]]:
        if not api_key:
            if diag_out is not None and diag_key:
                diag_out[diag_key] = {"configured": False, "error": "Clé API absente"}
            return None
        headers = {"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"}
        if extra_headers:
            headers.update(extra_headers)
        base_payload: Dict[str, Any] = {
            "model": model,
            "temperature": 0.15,
            "max_tokens": 1000,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_text},
            ],
        }
        attempts = [({**base_payload, "response_format": {"type": "json_object"}} if "groq.com" in url else base_payload)]
        if "groq.com" in url:
            attempts.append(base_payload)  # Retry automatique sans json_object si Groq renvoie 400 json_validate_failed

        last_err = ""
        for idx, payload in enumerate(attempts):
            try:
                r = await self.http.post(url, headers=headers, json=payload)
                if r.status_code >= 400:
                    last_err = f"HTTP {r.status_code}: {r.text[:180]}"
                    logger.warning(f"LLM {url} ({model}) {last_err}")
                    if r.status_code == 400 and idx == 0 and len(attempts) > 1:
                        continue
                    break
                data = r.json()
                msg_obj = ((data.get("choices") or [{}])[0].get("message") or {})
                content = str(msg_obj.get("content") or "").strip()
                content = re.sub(r"<think>[\s\S]*?(?:</think>|$)", "", content, flags=re.I).strip()
                parsed = _extract_json_object(content)
                if parsed is not None:
                    if diag_out is not None and diag_key:
                        diag_out[diag_key] = {"configured": True, "ok": True, "model": model}
                    return parsed
                _cot_leak_re = re.compile(r"(here'?s a thinking process|thinking process|analyze user input|we need to respond|we need to interpret|the teacher says|the user says|the rules:|step 1:|let'?s analyze|constraints\s*:|role\s*:|json object as specified)", re.I)
                if content and not content.lstrip().startswith("{") and not _cot_leak_re.search(content):
                    if diag_out is not None and diag_key:
                        diag_out[diag_key] = {"configured": True, "ok": True, "model": model}
                    return {"reply_ar": strip_emojis_pro(content[:260])}
                last_err = "Réponse CoT/non-JSON ignorée"
                last_err = "Réponse vide du modèle"
            except Exception as e:
                last_err = str(e)[:180]
                logger.warning(f"Exception LLM {url} ({model}): {last_err}")
                break
        if diag_out is not None and diag_key:
            diag_out[diag_key] = {"configured": True, "ok": False, "model": model, "error": last_err or "Échec inconnu"}
        return None

    async def _generate_with_gemini_fallback(self, contents: List[Any]) -> Optional[str]:
        if not self.gemini_client:
            return None
        for model_name in dict.fromkeys(Config.GEMINI_FALLBACK_MODELS):
            if not model_name:
                continue
            try:
                response = await asyncio.to_thread(
                    self.gemini_client.models.generate_content,
                    model=model_name,
                    contents=contents,
                    config=genai_types.GenerateContentConfig(response_mime_type="application/json", temperature=0.1),
                )
                return response.text
            except Exception as e:
                logger.warning(f"Modèle Gemini '{model_name}' indisponible: {e}")
        return None

    async def _generate_text_json_chain(
        self, system_prompt: str, user_text: str, diag_out: Optional[Dict[str, Any]] = None
    ) -> Tuple[Optional[Dict[str, Any]], str]:
        """Chaîne ordonnée : 1) GroqCloud -> 2) OpenRouter -> 3) Gemini."""
        creds = self._get_llm_creds()
        # 1. GroqCloud (primaire + fallback rapide llama-3.1-8b-instant si modèle principal saturé)
        if creds["groq_key"]:
            groq_models = list(dict.fromkeys([creds["groq_model"], "llama-3.1-8b-instant"]))
            for gm in groq_models:
                res = await self._call_openai_compat_json(
                    "https://api.groq.com/openai/v1/chat/completions",
                    creds["groq_key"], gm, system_prompt, user_text,
                    diag_out=diag_out, diag_key="groq",
                )
                if res is not None:
                    return res, f"groq:{gm}"
        elif diag_out is not None:
            diag_out["groq"] = {"configured": False, "error": "GROQ_API_KEY non définie"}

        # 1b. Cerebras (optionnel — ultra-rapide, non-reasoning, gratuit)
        if Config.CEREBRAS_API_KEY:
            res = await self._call_openai_compat_json(
                "https://api.cerebras.ai/v1/chat/completions",
                Config.CEREBRAS_API_KEY, "llama-3.3-70b",
                system_prompt, user_text, diag_out=diag_out, diag_key="cerebras",
            )
            if res is not None:
                return res, "cerebras"

        # 1c. Mistral (optionnel — excellent français, non-reasoning)
        if Config.MISTRAL_API_KEY:
            res = await self._call_openai_compat_json(
                "https://api.mistral.ai/v1/chat/completions",
                Config.MISTRAL_API_KEY, "mistral-small-latest",
                system_prompt, user_text, diag_out=diag_out, diag_key="mistral",
            )
            if res is not None:
                return res, "mistral"

        # 2. OpenRouter (fallback 1 gratuit)
        if creds["openrouter_key"]:
            res = await self._call_openai_compat_json(
                "https://openrouter.ai/api/v1/chat/completions",
                creds["openrouter_key"], creds["openrouter_model"], system_prompt, user_text,
                extra_headers={"HTTP-Referer": "https://edugen-dz.onrender.com", "X-Title": "EduGen WhatsApp Bot"},
                diag_out=diag_out, diag_key="openrouter",
            )
            if res is not None:
                return res, f"openrouter:{creds['openrouter_model']}"
        elif diag_out is not None:
            diag_out["openrouter"] = {"configured": False, "error": "OPENROUTER_API_KEY non définie"}

        # 3. Gemini (fallback 2)
        if self.gemini_client:
            raw = await self._generate_with_gemini_fallback([system_prompt, user_text])
            parsed = _extract_json_object(raw or "")
            if parsed is not None:
                if diag_out is not None:
                    diag_out["gemini"] = {"configured": True, "ok": True, "model": Config.GEMINI_MODEL}
                return parsed, f"gemini:{Config.GEMINI_MODEL}"
            if diag_out is not None:
                diag_out["gemini"] = {"configured": True, "ok": False, "error": "Échec appel Gemini"}
        elif diag_out is not None:
            diag_out["gemini"] = {"configured": False, "error": "GEMINI_API_KEY non définie"}
        return None, "none"

    async def _transcribe_audio_with_groq(self, audio_bytes: bytes, mime_type: str) -> Optional[str]:
        creds = self._get_llm_creds()
        if not creds["groq_key"]:
            return None
        ext = "ogg" if "ogg" in mime_type else ("mp3" if "mpeg" in mime_type else "wav")
        try:
            r = await self.http.post(
                "https://api.groq.com/openai/v1/audio/transcriptions",
                headers={"Authorization": f"Bearer {creds['groq_key']}"},
                files={"file": (f"voice.{ext}", audio_bytes, mime_type or "audio/ogg")},
                data={"model": Config.GROQ_WHISPER_MODEL},
            )
            if r.status_code == 200:
                return str(r.json().get("text") or "").strip() or None
        except Exception as e:
            logger.warning(f"Groq Whisper échoué: {e}")
        return None

    def _format_approved_learning_examples(self, lang: str = "fr") -> str:
        try:
            approved = db.list_learning_items(status="approved", limit=12)
        except Exception:
            approved = []
        if not approved:
            return ""
        lines = ["Exemples validés par Mme Ilhem (à suivre en priorité) :"]
        for it in approved[:8]:
            q = str(it.get("question") or "").strip()
            a = str(it.get("ideal_reply") or "").strip()
            if q and a:
                lines.append(f"- Si un prof demande « {q[:120]} » -> répondre dans cet esprit : « {a[:180]} »")
        return "\n".join(lines) if len(lines) > 1 else ""

    async def mine_meta_agent_errors_from_transcripts(self, transcripts: List[str], source_label: str = "zernio_history") -> List[Dict[str, Any]]:
        """Analyse un lot de conversations historiques (ex: 1800 convos WhatsApp / Meta Business Agent) via Groq -> OpenRouter pour extraire erreurs et bonnes réponses."""
        if not transcripts:
            return []
        joined = "\n---\n".join(t[:900] for t in transcripts[:12])[:9500]
        sys_prompt = (
            "Tu es un auditeur expert de conversations commerciales WhatsApp pour enseignants en Algérie (Mme Ilhem Boucherit). "
            "Analyse ces anciennes conversations (qui contiennent parfois des réponses ratées de Meta Business Agent et des vraies réponses humaines de Mme Ilhem). "
            "Extrais 3 à 6 leçons concrètes de haute valeur : erreurs fréquentes de Meta Business Agent (boucles, incompréhension du darija/fautes, réponses robotiques, objections prix/format mal gérées) "
            "ET les meilleures réponses naturelles humaines. "
            "RÈGLES STRICTES : AUCUN emoji, ne jamais mentionner plusieurs matières, réponses courtes (1-2 phrases max) dans la langue du prof. "
            "Retourne STRICTEMENT un objet JSON : "
            '{"lessons": [{"kind": "meta_error_lesson"|"faq_suggestion"|"few_shot", "error_type": "...", "lang": "fr"|"ar"|"en", "question": "...", "bad_reply": "...", "ideal_reply": "...", "keywords": ["..."]}]}'
        )
        parsed, provider = await self._generate_text_json_chain(sys_prompt, f"Conversations historiques à analyser :\n{joined}")
        if not parsed:
            return []
        raw_lessons = parsed.get("lessons") if isinstance(parsed.get("lessons"), list) else []
        saved: List[Dict[str, Any]] = []
        for l in raw_lessons[:8]:
            if not isinstance(l, dict) or not l.get("question") or not l.get("ideal_reply"):
                continue
            item = db.save_learning_item({
                "kind": l.get("kind") or "meta_error_lesson",
                "status": "pending",
                "source": f"{source_label}:{provider}",
                "question": l.get("question", ""),
                "bad_reply": l.get("bad_reply", ""),
                "ideal_reply": l.get("ideal_reply", ""),
                "error_type": l.get("error_type", "meta_agent_error"),
                "keywords": l.get("keywords") or [],
                "lang": l.get("lang") or detect_user_language(str(l.get("question") or ""), "fr"),
            })
            saved.append(item)
        return saved

    def _build_sales_prompt(self, session: Dict[str, Any]) -> str:
        lang = session.get("lang", "ar")
        lang_instruction = {
            "fr": "Réponds OBLIGATOIREMENT en FRANÇAIS naturel, humain et concis (2 lignes max, < 220 caractères), SANS AUCUN EMOJI.",
            "en": "Reply STRICTLY in natural, concise ENGLISH (max 2 lines, < 220 characters), with ZERO EMOJIS.",
            "ar": "أجب باللغة العربية بأسلوب طبيعي ومهني ومختصر (سطرين فقط، أقل من 220 حرفاً) وبدون أي إيموجي.",
        }.get(lang, "Réponds dans la même langue que le message, sans aucun emoji, en 2 lignes max.")
        draft = session.get("draft_item") or {}
        idx_summary = get_indexed_resource_summary_for_llm(
            draft.get("cycle_id", ""), draft.get("matiere_id", ""),
            draft.get("level_code") or (draft.get("annee_id", "").replace("an_", "").upper()),
            lang=lang,
        )
        return f"""Tu es l'assistant pédagogique de Mme Ilhem Boucherit pour les enseignants en Algérie.
        {lang_instruction}
        RÈGLES ABSOLUES (EN DUR) :
        1) N'utilise JAMAIS d'emoji.
        2) Ne mentionne JAMAIS que nous avons plusieurs matières ou d'autres matières. Parle uniquement de la matière demandée par l'enseignant.
        3) Ne mentionne JAMAIS le nombre total de fichiers (ex: "168 fichiers") ni de noms de fichiers techniques.
        4) Comprends nos ressources : fiches de cours en deux versions distinctes — *Basées sur le Manuel* (Moyen 1500 DA, Lycée 2000 DA) ET *Adaptées et Intégrées avec supports inédits* (+500 DA, soit Moyen 2000 DA et Lycée 2500 DA), plus devoirs & examens (+500 DA en bonus, NON inclus dans le pack de base). Les TD existent UNIQUEMENT au Moyen (CEM 1AM-4AM) : ne mentionne JAMAIS de TD pour le Primaire ni pour le Lycée, et ne mentionne JAMAIS de flashcards pour le Français/Anglais au Lycée.
        5) Si la matière ou le niveau est déjà dans la sélection mémorisée ou l'historique, ne les redemande JAMAIS.
        6) Si l'enseignant n'aime pas le format, la mise en page ou le modèle, propose-lui immédiatement du SUR-MESURE (adaptation au canevas de son inspecteur ou de son établissement).
        7) Si l'enseignant hésite sur la confiance ou le prix, ou demande le Lycée (2000+ DZD) / cycle complet, propose-lui le PAIEMENT APRÈS LIVRAISON en accès Google Drive LECTURE SEULE (vérification avant paiement, puis déblocage Éditeur + ZIP après reçu).
        7b) N'escalade JAMAIS automatiquement vers un humain (needs_human_admin=false) sauf si l'enseignant demande explicitement à parler à Mme Ilhem / un humain.
        8) Garde chaque réponse très courte (maximum 320 caractères), sans aucun emoji, sans jamais écrire ':*' ni 'mذكرات'.
        {idx_summary}
        {self._format_approved_learning_examples(lang)}
        Livraison : échantillon gratuit en Word (.docx) (max {Config.MAX_FREE_SAMPLES_PER_USER} par personne), puis dossier Google Drive personnel modifiable.
        Tarifs : Lycée {Config.LYCEE_YEAR_DZD} DZD | Moyen {Config.COLLEGE_YEAR_DZD} DZD | Primaire {Config.PRIMAIRE_YEAR_DZD} DZD | Option Examens +{Config.ADDON_YEAR_DZD} DZD (ou {Config.ADDON_STANDALONE_DZD} DZD seuls).
        Paiement : BaridiMob RIP {Config.CCP_RIP} | CCP {Config.CCP_COMPTE} | {Config.CCP_TITULAIRE}.
        État : {session.get('state')} | Sélection mémorisée : {json.dumps({k: v for k, v in draft.items() if k in ('cycle_id','matiere_id','annee_id','level_code','price_dzd')}, ensure_ascii=False)}.
        Historique récent (5 derniers messages) : {json.dumps((session.get('chat_history') or [])[-5:], ensure_ascii=False)}.
        Retourne STRICTEMENT un objet JSON valide (aucun texte autour) :
        {{"reply_ar": "...", "detected_cycle_id": null, "detected_matiere_id": null, "detected_annee_id": null, "detected_type_id": null, "wants_support": false, "needs_human_admin": false}}
        """

    async def answer_teacher_question_or_intent(self, user_text: str, session: Dict[str, Any]) -> Dict[str, Any]:
        lang = session.get("lang", "ar")
        parsed, provider = await self._generate_text_json_chain(self._build_sales_prompt(session), f"Message enseignant: {user_text}")
        if parsed:
            parsed["reply_ar"] = strip_emojis_pro(str(parsed.get("reply_ar") or ""))
            parsed["provider"] = provider
            return parsed
        fallback_msg = {
            "fr": "Indiquez votre matière et votre niveau (ex: Anglais 3AS, Français 4AM) ou utilisez les boutons ci-dessous.",
            "en": "Please tell me your subject and grade (e.g., 4AM, 3AS) or use the buttons below.",
            "ar": "اكتب المادة والمستوى المطلوب (مثال: إنجليزية 3 ثانوي) أو اختر من الأزرار أسفله.",
        }.get(lang, "اكتب المادة والمستوى المطلوب أو اختر من الأزرار أسفله.")
        return {"reply_ar": fallback_msg, "needs_human_admin": False, "provider": "fallback"}

    async def understand_voice_note(self, audio_bytes: bytes, mime_type: str, session: Dict[str, Any]) -> Dict[str, Any]:
        # 1. Groq Whisper -> texte -> chaîne Groq/OpenRouter
        transcript = await self._transcribe_audio_with_groq(audio_bytes, mime_type)
        if transcript:
            return await self.answer_teacher_question_or_intent(transcript, session)
        # 2. Fallback Gemini audio natif
        raw = await self._generate_with_gemini_fallback([genai_types.Part.from_bytes(data=audio_bytes, mime_type=mime_type), self._build_sales_prompt(session) + "\nTranscris et réponds en JSON sans emoji."])
        parsed = _extract_json_object(raw or "")
        if parsed:
            parsed["reply_ar"] = strip_emojis_pro(str(parsed.get("reply_ar") or ""))
            return parsed
        return {"reply_ar": "Message vocal bien reçu. Indiquez votre matière et votre niveau ou utilisez les boutons ci-dessous.", "needs_human_admin": False}

    async def verify_receipt_media(self, file_bytes: bytes, mime_type: str, expected_amount_dzd: int) -> Dict[str, Any]:
        is_pdf = mime_type == "application/pdf" or file_bytes[:4] == b"%PDF"
        effective_mime = "application/pdf" if is_pdf else (mime_type or "image/jpeg")
        extracted_pdf_text = ""
        if is_pdf and PYPDF_AVAILABLE:
            try:
                reader = PdfReader(io.BytesIO(file_bytes))
                extracted_pdf_text = "\n".join((p.extract_text() or "") for p in reader.pages[:2])[:2500]
            except Exception:
                pass

        prompt = f"""
        Auditeur bancaire des reçus algériens (BaridiMob, CCP Algérie Poste, PDF ou image).
        Vérifie strictement ce document ({effective_mime}) :
        - BaridiMob RIP attendu : "{Config.CCP_RIP}" (ou contenant 002692739218)
        - Compte CCP attendu : "{Config.CCP_COMPTE}" | Titulaire : "{Config.CCP_TITULAIRE}"
        - Montant minimum attendu : {expected_amount_dzd} DZD (ex "2 000,00 DA" = 2000).
        {f'Texte extrait du PDF : {extracted_pdf_text}' if extracted_pdf_text else ''}
        Retourne STRICTEMENT JSON :
        {{"is_valid_receipt": bool, "document_format": "PDF"|"IMAGE", "payment_method": "BARIDIMOB"|"CCP_POSTE"|"AUTRE",
          "detected_amount_dzd": int, "detected_receiver_rip": str, "receiver_rip_match": bool,
          "transaction_id": str, "transaction_date": str, "confidence": float, "reason": str}}
        """
        raw = await self._generate_with_gemini_fallback([genai_types.Part.from_bytes(data=file_bytes, mime_type=effective_mime), prompt])
        if raw:
            try:
                return json.loads(raw)
            except Exception:
                pass
        return {"is_valid_receipt": False, "document_format": "PDF" if is_pdf else "IMAGE", "detected_amount_dzd": 0, "receiver_rip_match": False, "transaction_id": "UNKNOWN", "confidence": 0.0, "reason": "Vérification manuelle requise."}

    async def parse_support_action(self, client_request: str, order: Dict[str, Any]) -> Dict[str, Any]:
        files_str = "\n".join(f"- {cf['file_name']} ({cf.get('rel_path', '')})" for cf in (order.get("cloned_files") or [])[:30])
        prompt = f"""
        Agent Service Client IA EduGen. Commande #{order['order_id']} | Dossier : {order.get('cloned_folder_url')}
        Fichiers clonés :
        {files_str}
        Demande client : "{client_request}"
        Actions : "replace_text_all", "replace_text_file", "append_text_file", "rename_file", "grant_editor_email", "resend_folder_link", "answer_only", "escalate_admin".
        Retourne STRICTEMENT JSON :
        {{"action": "...", "replacements": [{{"find": "...", "replace": "..."}}], "target_file_query": "", "append_text": "", "new_name": "", "new_email": "", "reply_ar": "رد قصير بالعربية (<250 حرفاً)"}}
        """
        parsed, _ = await self._generate_text_json_chain("Tu es un agent SAV JSON strict sans emoji.", prompt)
        if parsed:
            parsed["reply_ar"] = strip_emojis_pro(str(parsed.get("reply_ar") or ""))
            return parsed
        return {"action": "escalate_admin", "replacements": [], "reply_ar": "تم تحويل طلبك للمشرف البيداغوجي."}


ai_assistant = SmartTeacherAIAssistant()


# ==============================================================================
# 7. CLIENT ZERNIO WHATSAPP API v1
# ==============================================================================
_SIM_CAPTURE_VAR: contextvars.ContextVar[Optional[List[Dict[str, Any]]]] = contextvars.ContextVar("_SIM_CAPTURE_VAR", default=None)
_SIM_BYPASS_PAYMENT_VAR: contextvars.ContextVar[bool] = contextvars.ContextVar("_SIM_BYPASS_PAYMENT_VAR", default=False)


class ZernioWhatsAppClient:
    def __init__(self):
        self.base_url = Config.ZERNIO_API_BASE_URL
        self.account_id = Config.ZERNIO_ACCOUNT_ID
        self.headers = {"Authorization": f"Bearer {Config.ZERNIO_API_KEY}", "Content-Type": "application/json"}
        self.http = httpx.AsyncClient(timeout=120.0)

    async def close(self):
        await self.http.aclose()

    _recent_bot_outbound: Dict[str, float] = {}

    def _mark_bot_outbound(self, conversation_id: str) -> None:
        if conversation_id:
            self._recent_bot_outbound[conversation_id] = time.time()

    def is_recent_bot_outbound(self, conversation_id: str, window_sec: float = 20.0) -> bool:
        ts = self._recent_bot_outbound.get(conversation_id, 0.0)
        return (time.time() - ts) <= window_sec

    async def _post_message(self, conversation_id: str, payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        sim_buf = _SIM_CAPTURE_VAR.get()
        if sim_buf is not None:
            sim_buf.append(dict(payload))
            return {"simulated": True}
        self._mark_bot_outbound(conversation_id)
        if not conversation_id:
            return None
        payload["accountId"] = self.account_id
        headers = {**self.headers, "Idempotency-Key": str(uuid.uuid4())}
        for attempt in range(3):
            try:
                resp = await self.http.post(f"{self.base_url}/inbox/conversations/{conversation_id}/messages", headers=headers, json=payload)
                if resp.status_code in (429, 500, 502, 503, 504) and attempt < 2:
                    await asyncio.sleep(0.7 * (2 ** attempt))
                    continue
                if resp.status_code >= 400:
                    logger.error(f"Erreur Zernio ({resp.status_code}): {resp.text[:400]}")
                    return None
                return resp.json()
            except Exception as e:
                if attempt < 2:
                    await asyncio.sleep(0.7 * (2 ** attempt))
                    continue
                logger.error(f"Exception Zernio: {e}")
                return None
        return None

    async def send_text(self, conversation_id: str, body: str) -> None:
        bubbles = split_into_scannable_bubbles(body, max_chars=320)
        for b in bubbles[:2]:
            await self._post_message(conversation_id, {"message": b[:4096], "linkPreview": False})

    async def send_reply_buttons(
        self, conversation_id: str, body_text: str, buttons: List[Tuple[str, str]],
        attachment_url: Optional[str] = None, attachment_type: Optional[str] = None, attachment_name: Optional[str] = None,
    ) -> None:
        clean_body = strip_emojis_pro(body_text)
        clean_buttons = [{"type": "postback", "title": strip_emojis_pro(t)[:20], "payload": bid} for bid, t in buttons[:3]]
        payload: Dict[str, Any] = {
            "message": clean_body[:1024], "linkPreview": False,
            "buttons": clean_buttons,
        }
        if attachment_url and attachment_type in ("image", "video", "file"):
            payload["attachmentUrl"] = attachment_url
            payload["attachmentType"] = attachment_type
            if attachment_type == "file" and attachment_name:
                payload["attachmentName"] = attachment_name
        await self._post_message(conversation_id, payload)

    async def send_list_menu(
        self, conversation_id: str, body_text: str, button_label: str, section_title: str,
        rows: List[Dict[str, str]], header_text: Optional[str] = None, footer_text: Optional[str] = None,
    ) -> None:
        formatted_rows = [{k: v for k, v in {"id": r["id"], "title": strip_emojis_pro(r["title"])[:24], "description": strip_emojis_pro(r.get("description", ""))[:72]}.items() if v} for r in rows[:10]]
        interactive: Dict[str, Any] = {
            "type": "list", "body": {"text": strip_emojis_pro(body_text)[:1024]},
            "action": {"button": strip_emojis_pro(button_label)[:20], "sections": [{"title": strip_emojis_pro(section_title)[:24], "rows": formatted_rows}]},
        }
        if header_text:
            interactive["header"] = {"type": "text", "text": strip_emojis_pro(header_text)[:60]}
        if footer_text:
            interactive["footer"] = {"text": strip_emojis_pro(footer_text)[:60]}
        await self._post_message(conversation_id, {"interactive": interactive})

    async def send_media_with_buttons(
        self, conversation_id: str, media_url: str, media_type: str, caption: str,
        buttons: List[Tuple[str, str]], filename: str = "",
    ) -> None:
        await self.send_reply_buttons(conversation_id, caption, buttons, attachment_url=media_url, attachment_type=media_type, attachment_name=filename or None)

    async def upload_bytes_to_zernio(self, file_bytes: bytes, filename: str, mime_type: str = "application/pdf") -> Optional[str]:
        if len(file_bytes) <= Config.ZERNIO_DIRECT_UPLOAD_MAX_BYTES:
            try:
                resp = await self.http.post(
                    f"{self.base_url}/media/upload-direct",
                    headers={"Authorization": f"Bearer {Config.ZERNIO_API_KEY}"},
                    files={"file": (filename, file_bytes, mime_type)}, data={"contentType": mime_type},
                )
                resp.raise_for_status()
                body = resp.json()
                return body.get("url") or body.get("publicUrl") or body.get("data", {}).get("url")
            except Exception as e:
                logger.warning(f"Upload direct Zernio échoué: {e}")
        return None

    async def get_or_upload_preview_docx_url(self, drive_file_id: str, file_name: str) -> Tuple[Optional[str], str]:
        if _SIM_CAPTURE_VAR.get() is not None:
            clean = file_name if str(file_name).lower().endswith(".docx") else f"{file_name}.docx"
            return f"sim://drive/{drive_file_id}", clean
        cache_key = f"docx__{drive_file_id}"
        cached = db.get_cached_preview_url(cache_key)
        if cached:
            return cached
        raw_bytes, clean_name = await asyncio.to_thread(drive_service.download_file_as_docx_for_preview, drive_file_id, file_name)
        if not raw_bytes:
            return None, clean_name
        mime_type = (
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
            if clean_name.lower().endswith(".docx")
            else ("application/pdf" if clean_name.lower().endswith(".pdf") else "application/octet-stream")
        )
        public_url = await self.upload_bytes_to_zernio(raw_bytes, clean_name, mime_type)
        del raw_bytes
        gc.collect()
        if public_url:
            db.set_cached_preview_url(cache_key, public_url, clean_name)
        return public_url, clean_name

    async def get_or_upload_preview_pdf_url(self, drive_file_id: str, file_name: str) -> Tuple[Optional[str], str]:
        cached = db.get_cached_preview_url(drive_file_id)
        if cached:
            return cached
        pdf_bytes, clean_pdf_name = await asyncio.to_thread(drive_service.download_file_as_pdf_for_preview, drive_file_id, file_name)
        if not pdf_bytes:
            return None, clean_pdf_name
        public_url = await self.upload_bytes_to_zernio(pdf_bytes, clean_pdf_name, "application/pdf")
        del pdf_bytes
        gc.collect()
        if public_url:
            db.set_cached_preview_url(drive_file_id, public_url, clean_pdf_name)
        return public_url, clean_pdf_name

    async def list_inbox_conversations(self, limit: int = 30, cursor: str = "") -> Tuple[List[Dict[str, Any]], str]:
        """Récupère les anciennes conversations WhatsApp depuis Zernio Inbox API v1 avec pagination par curseur."""
        if not Config.ZERNIO_API_KEY:
            return [], ""
        params: Dict[str, Any] = {"platform": "whatsapp", "limit": min(max(1, limit), 50)}
        if self.account_id:
            params["accountId"] = self.account_id
        if cursor:
            params["cursor"] = cursor
        try:
            r = await self.http.get(f"{self.base_url}/inbox/conversations", headers={"Authorization": f"Bearer {Config.ZERNIO_API_KEY}"}, params=params)
            if r.status_code >= 400:
                logger.warning(f"Zernio list_inbox_conversations HTTP {r.status_code}: {r.text[:200]}")
                return [], ""
            data = r.json()
            convs = data.get("conversations") or data.get("data") or (data if isinstance(data, list) else [])
            next_cur = str(
                data.get("nextCursor")
                or data.get("cursor")
                or (data.get("pagination") or {}).get("nextCursor")
                or ""
            )
            return (convs if isinstance(convs, list) else []), next_cur
        except Exception as e:
            logger.warning(f"Exception list_inbox_conversations: {e}")
            return [], ""

    async def list_conversation_messages(self, conversation_id: str, limit: int = 30) -> List[Dict[str, Any]]:
        if not Config.ZERNIO_API_KEY or not conversation_id:
            return []
        params: Dict[str, Any] = {"limit": min(max(1, limit), 50)}
        if self.account_id:
            params["accountId"] = self.account_id
        try:
            r = await self.http.get(
                f"{self.base_url}/inbox/conversations/{conversation_id}/messages",
                headers={"Authorization": f"Bearer {Config.ZERNIO_API_KEY}"},
                params=params,
            )
            if r.status_code >= 400:
                return []
            data = r.json()
            msgs = data.get("messages") or data.get("data") or (data if isinstance(data, list) else [])
            return msgs if isinstance(msgs, list) else []
        except Exception:
            return []

    async def download_attachment_bytes(
        self, attachment_url: str, conversation_id: str = "", platform_msg_id: str = "", idx: int = 0
    ) -> Tuple[Optional[bytes], str]:
        try:
            resp = await self.http.get(attachment_url, follow_redirects=True)
            if resp.status_code == 200:
                return resp.content, resp.headers.get("content-type", "application/octet-stream").split(";")[0]
        except Exception:
            pass
        if conversation_id and platform_msg_id:
            try:
                r = await self.http.get(
                    f"{self.base_url}/inbox/conversations/{conversation_id}/messages/{platform_msg_id}/attachments/{idx}?accountId={self.account_id}&format=json",
                    headers={"Authorization": f"Bearer {Config.ZERNIO_API_KEY}"},
                )
                r.raise_for_status()
                live_url = r.json().get("url")
                if live_url:
                    resp2 = await self.http.get(live_url, follow_redirects=True)
                    resp2.raise_for_status()
                    return resp2.content, resp2.headers.get("content-type", "application/octet-stream").split(";")[0]
            except Exception as e:
                logger.error(f"Échec résolution attachment Zernio: {e}")
        return None, "application/octet-stream"


wa = ZernioWhatsAppClient()


# ==============================================================================
# 8. UTILITAIRES PANIER & ÉCRANS INTERACTIFS
# ==============================================================================
EMAIL_EXTRACT_REGEX = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
COMMON_DOMAIN_TYPOS = {"@gamil.com": "@gmail.com", "@gmial.com": "@gmail.com", "@gmai.com": "@gmail.com", "@gmail.con": "@gmail.com", "@gmail.cm": "@gmail.com", "@gmail.co": "@gmail.com", "@yaho.com": "@yahoo.com", "@hotmal.com": "@hotmail.com"}


def _is_valid_email_domain(email: str) -> bool:
    """Vérifie la syntaxe stricte + la résolution DNS du domaine (évite les échecs silencieux sur adresse erronée)."""
    if not email or "@" not in email or ".." in email:
        return False
    local, domain = email.rsplit("@", 1)
    if not local or not domain or "." not in domain or domain.startswith(".") or domain.endswith("."):
        return False
    tld = domain.rsplit(".", 1)[-1]
    if len(tld) < 2 or not tld.isalpha():
        return False
    if domain in ("gmail.com", "yahoo.com", "yahoo.fr", "hotmail.com", "hotmail.fr", "outlook.com", "live.fr", "icloud.com"):
        return True
    try:
        socket.getaddrinfo(domain, None)
        return True
    except Exception:
        return False


def extract_and_fix_email(raw_text: str) -> Optional[str]:
    cleaned = re.sub(r"\s*@\s*", "@", str(raw_text or "").strip().lower())
    cleaned = re.sub(r"\s*\.\s*", ".", cleaned)
    match = EMAIL_EXTRACT_REGEX.search(cleaned)
    if not match:
        return None
    email = match.group(0)
    for wrong, right in COMMON_DOMAIN_TYPOS.items():
        if email.endswith(wrong):
            email = email[: -len(wrong)] + right
            break
    if not _is_valid_email_domain(email):
        return None
    return email


def compute_cart_pricing(cart: List[Dict[str, Any]], flash_discount_active: int = 0) -> Tuple[int, int, int]:
    subtotal = sum(int(item.get("price_dzd", 0)) for item in cart)
    discount = 0
    if len(cart) >= 2 and Config.MULTI_PACK_DISCOUNT_PCT > 0:
        discount += int(round(subtotal * (Config.MULTI_PACK_DISCOUNT_PCT / 100.0), -1))
    if flash_discount_active and Config.RELANCE_FLASH_DISCOUNT_PCT > 0:
        discount += int(round((subtotal - discount) * (Config.RELANCE_FLASH_DISCOUNT_PCT / 100.0), -1))
    return subtotal, discount, max(0, subtotal - discount)


def format_payment_box_ar(total_net: int, discount: int = 0, lang: str = "ar") -> str:
    if lang == "fr":
        disc = f"*(après remise -{discount} DZD )*"if discount >0 else ""
        return f"*Montant à régler : {total_net} DZD*{disc}\n• *BaridiMob RIP* :\n`{Config.CCP_RIP}`\n• *CCP* : `{Config.CCP_COMPTE}`— *{Config.CCP_TITULAIRE}*"
    if lang == "en":
        disc = f"*(after -{discount} DZD discount )*"if discount >0 else ""
        return f"*Total amount: {total_net} DZD*{disc}\n• *BaridiMob RIP* :\n`{Config.CCP_RIP}`\n• *CCP* : `{Config.CCP_COMPTE}`— *{Config.CCP_TITULAIRE}*"
    disc = f"*(بعد خصم -{discount} دج )*"if discount >0 else ""
    return f"*المبلغ المطلوب : {total_net} دج*{disc}\n• *BaridiMob RIP* :\n`{Config.CCP_RIP}`\n• *CCP* : `{Config.CCP_COMPTE}`— *{Config.CCP_TITULAIRE}*"


def format_cart_summary_ar(cart: List[Dict[str, Any]], flash_discount_active: int = 0, lang: str = "ar") -> str:
    if not cart:
        return {"fr": "Votre panier est vide.", "en": "Your cart is empty."}.get(lang, "سلة المشتريات فارغة.")
    header = {
        "fr": "*Votre panier (dossier Google Drive personnel — mode Éditeur)* :",
        "en": "*Your cart (personal Google Drive folder — Editor access)* :",
    }.get(lang, "*سلة طلباتك (نسخة Google Drive خاصة — وضع محرر)* :")
    unit_cur = "DZD" if lang != "ar" else "دج"
    lines = [header]
    for idx, item in enumerate(cart, 1):
        supps = item.get("selected_supplements", [])
        m_lbl = get_subject_label(item.get("matiere_id", ""), lang)
        supp_txt = (f" (+{len(supps)})" if supps else "")
        lines.append(f"*{idx}.* {m_lbl} ({item.get('level_code') or item.get('annee_label', '')}){supp_txt} — *{item['price_dzd']} {unit_cur}*")
    _, discount, total_net = compute_cart_pricing(cart, flash_discount_active)
    lines.append("\n" + format_payment_box_ar(total_net, discount, lang=lang))
    return "\n".join(lines)


def _prepend_ai(prefix: str, body: str) -> str:
    return f"{prefix.strip()}\n\n{body}"if prefix else body


async def send_ask_subject_year_prompt(phone: str, conv_id: str, lang: str = "ar", ai_prefix: str = "") -> None:
    """Flow de vente conversationnel : demander directement la matière et l'année souhaitées sans noyer le prospect sous un menu."""
    now = int(time.time())
    db.update_session(phone, state="ASK_SUBJECT_YEAR", draft_item={}, conversation_id=conv_id, last_welcome_at=now, lang=lang)
    if lang == "fr":
        body = (
            "Bonjour ! Je suis l'assistant de *Mme Ilhem Boucherit*.\n"
            "Vous cherchez des fiches pour quelle matière et quel niveau ? (ex : 4AM, 3AS)"
        )
    elif lang == "en":
        body = (
            "Hi! I'm *Mme Ilhem Boucherit*'s assistant.\n"
            "Which subject and grade are you looking for? (e.g., 4AM, 3AS)"
        )
    else:
        body = (
            "مرحباً! أنا مساعد *الأستاذة إلهام بوشريط*.\n"
            "لأي مادة وأي مستوى دراسي تبحث عن المذكرات؟ (مثال : 4 متوسط، 3 ثانوي)"
        )
    await wa.send_text(conv_id, _prepend_ai(ai_prefix, body))


async def send_welcome_menu(phone: str, conv_id: str, ai_prefix: str = "", lang: Optional[str] = None) -> None:
    now = int(time.time())
    sess = db.get_session(phone, conv_id)
    l = lang if lang in ("ar", "fr", "en") else sess.get("lang", "ar")
    db.update_session(phone, state="SELECT_CYCLE", draft_item={}, conversation_id=conv_id, last_welcome_at=now, lang=l)
    cfg = db.get_panel_config()
    if l == "fr":
        welcome_txt = (
            "*Catalogue EduGen — Madame Ilhem BOUCHERIT*\n"
            "Chaque pack est préparé par un(e) enseignant(e) spécialiste, livré sur *Google Drive en Word (.docx)* modifiable avec un *aperçu PDF gratuit* avant paiement.\n\n"
            "*Choisissez votre cycle d'enseignement* :"
        )
    elif l == "en":
        welcome_txt = (
            "*EduGen Catalogue — Madame Ilhem BOUCHERIT*\n"
            "Each pack is prepared by a specialist teacher and delivered via *Google Drive in editable Word (.docx)* with a *free PDF preview* before payment.\n\n"
            "*Choose your school cycle* :"
        )
    else:
        welcome_txt = str(cfg.get("welcome_message") or DEFAULT_WELCOME_MESSAGE).strip()
    has_order = db.get_latest_delivered_order(phone) is not None
    extra = ""
    if has_order:
        extra = {
            "fr": "\n_Pour modifier vos fichiers déjà livrés, écrivez « SAV »._",
            "en": "\n_To edit your previously delivered files, type 'support'._",
        }.get(l, "\n_للتعديل على ملفاتك المسلمة سابقاً، اكتب « خدمة العملاء »._")
    await wa.send_reply_buttons(
        conv_id,
        _prepend_ai(ai_prefix, f"{welcome_txt}{extra}"),
        [
            ("cycle_primaire", get_cycle_label("cycle_primaire", l)[:20]),
            ("cycle_moyen", get_cycle_label("cycle_moyen", l)[:20]),
            ("cycle_lycee", get_cycle_label("cycle_lycee", l)[:20]),
        ],
    )


async def send_support_menu(phone: str, conv_id: str, ai_prefix: str = "") -> None:
    order = db.get_latest_delivered_order(phone)
    db.update_session(phone, state="SUPPORT_MODE", conversation_id=conv_id)
    if not order:
        await wa.send_reply_buttons(
            conv_id, _prepend_ai(ai_prefix, "*خدمة العملاء*\nلم نجد مجلداً مسلّماً بعد على هذا الرقم. اكتب سؤالك أو تصفح المذكرات :"),
            [("act_new_search", "تصفح المذكرات"), ("act_help_human", "المشرف البشري")],
        )
        return
    await wa.send_reply_buttons(
        conv_id,
        _prepend_ai(
            ai_prefix,
            f"*خدمة العملاء الذكية — الطلب #{order['order_id']}*\nمجلدك الخاص : {order['cloned_folder_url']}\n\n"
            f"*اكتب التعديل الذي تريده وسأطبّقه تلقائياً على ملفاتك* (تغيير اسم الأستاذ/المؤسسة، إضافة نص، أو إضافة بريد محرر آخر) :",
        ),
        [("sav_resend_link", "رابط مجلدي"), ("act_help_human", "المشرف البشري"), ("act_new_search", "القائمة الرئيسية")],
    )


async def send_primaire_profile_menu(conv_id: str, ai_prefix: str = "") -> None:
    cfg = db.get_panel_config() if db.client is not None else dict(DEFAULT_PANEL_CONFIG)
    active_ap = get_active_subjects_for_cycle("cycle_primaire", cfg)
    has_gen = any(m in PRIMAIRE_GENERALISTE_MATIERES_BY_LEVEL["4AP"] for m in active_ap)
    has_spe = any(m in PRIMAIRE_SPECIALISTE_MATIERES for m in active_ap)
    if cfg.get("restrict_menus_to_active_subjects", True) and has_spe and not has_gen:
        await send_primaire_specialiste_matiere_menu(conv_id, ai_prefix=ai_prefix)
        return
    await wa.send_reply_buttons(
        conv_id,
        _prepend_ai(ai_prefix, f"*الطور الابتدائي — اختر تخصصك* :\n• *أستاذ قسم* : كل المواد بـ *{Config.PRIMAIRE_GEN_ALL_MATIERES_YEAR_DZD} دج* (أو مادة {Config.PRIMAIRE_YEAR_DZD} دج).\n• *متخصص* : فرنسية/أمازيغية {Config.PRIMAIRE_SPEC_FR_4AP_5AP_DZD} دج | إنجليزية {Config.PRIMAIRE_SPEC_EN_3AP_5AP_DZD} دج."),
        [("ap_prof_generaliste", "أستاذ قسم (عربية)"), ("ap_prof_specialiste", "أستاذ متخصص"), ("act_new_search", "رجوع")],
    )


async def send_primaire_generaliste_annee_menu(conv_id: str, ai_prefix: str = "") -> None:
    await wa.send_list_menu(conv_id, _prepend_ai(ai_prefix, "*اختر القسم (1AP إلى 5AP)* :"), "اختر القسم", "أقسام الابتدائي", ANNEES_PAR_CYCLE["cycle_primaire"][:5])


async def send_primaire_generaliste_scope_menu(conv_id: str, annee_id: str, ai_prefix: str = "") -> None:
    lvl = annee_id.replace("an_", "").upper()
    t_credit = get_teacher_credit_line("mat_all_ap", db.get_panel_config(), annee_id=annee_id)
    t_line = f"\n{t_credit}" if t_credit else ""
    await wa.send_reply_buttons(
        conv_id, _prepend_ai(ai_prefix, f"*قسم {lvl} — اختر الباقة* :{t_line}\n• كل المواد: *{Config.PRIMAIRE_GEN_ALL_MATIERES_YEAR_DZD} دج* | فصل: *{Config.PRIMAIRE_GEN_ALL_MATIERES_UNIT_DZD} دج* | مادة: *{Config.PRIMAIRE_YEAR_DZD} دج*"),
        [("ap_gen_all_year", f"كل المواد {Config.PRIMAIRE_GEN_ALL_MATIERES_YEAR_DZD}دج"[:20]), ("ap_gen_all_unit", f"فصل {Config.PRIMAIRE_GEN_ALL_MATIERES_UNIT_DZD}دج"[:20]), ("ap_gen_single_mat", f"مادة {Config.PRIMAIRE_YEAR_DZD}دج"[:20])],
    )


async def send_primaire_generaliste_single_matiere_menu(conv_id: str, level_code: str) -> None:
    mat_ids = PRIMAIRE_GENERALISTE_MATIERES_BY_LEVEL.get(level_code.upper(), PRIMAIRE_GENERALISTE_MATIERES_BY_LEVEL["4AP"])
    rows = [{"id": mid, "title": SUBJECT_METADATA[mid]["title"][:24], "description": f"السنة {Config.PRIMAIRE_YEAR_DZD} دج"} for mid in mat_ids if mid in SUBJECT_METADATA]
    await wa.send_list_menu(conv_id, f"اختر المادة لقسم *{level_code}* :", "اختر المادة", f"مواد {level_code}", rows)


async def send_primaire_specialiste_matiere_menu(conv_id: str, ai_prefix: str = "", lang: str = "ar") -> None:
    cfg = db.get_panel_config() if db.client is not None else dict(DEFAULT_PANEL_CONFIG)
    cur = "DZD" if lang != "ar" else "دج"
    all_rows = [
        {"id": "mat_francais", "title": f"{get_subject_label('mat_francais', lang)} (4AP+5AP)"[:24], "description": f"{Config.PRIMAIRE_SPEC_FR_4AP_5AP_DZD} {cur}"},
        {"id": "mat_anglais", "title": f"{get_subject_label('mat_anglais', lang)} (3AP-5AP)"[:24], "description": f"{Config.PRIMAIRE_SPEC_EN_3AP_5AP_DZD} {cur}"},
        {"id": "mat_eps", "title": f"{get_subject_label('mat_eps', lang)}"[:24], "description": f"{Config.PRIMAIRE_SPEC_EPS_1AP_5AP_DZD} {cur}"},
        {"id": "mat_amazigh", "title": f"{get_subject_label('mat_amazigh', lang)} (4AP+5AP)"[:24], "description": f"{Config.PRIMAIRE_SPEC_BER_4AP_5AP_DZD} {cur}"},
    ]
    rows = [r for r in all_rows if is_subject_enabled(r["id"], cfg)] or all_rows
    back_lbl = {"fr": "Retour", "en": "Back"}.get(lang, "رجوع")
    if len(rows) <= 2:
        btns = [(r["id"], r["title"][:20]) for r in rows] + [("act_open_menu", back_lbl)]
        msg = {
            "fr": "*Cycle Primaire — Choisissez votre matière disponible* :",
            "en": "*Primary School — Choose your available subject* :",
        }.get(lang, "*الطور الابتدائي — اختر مادتك المتوفرة حالياً* :")
        await wa.send_reply_buttons(conv_id, _prepend_ai(ai_prefix, msg), btns)
        return
    btn_l = {"fr": "Choisir matière", "en": "Choose subject"}.get(lang, "اختر المادة")
    sec_l = {"fr": "Matières", "en": "Subjects"}.get(lang, "المواد المتخصصة")
    msg = {"fr": "*Choisissez votre matière* :", "en": "*Choose your subject* :"}.get(lang, "*اختر مادتك المتخصصة* :")
    await wa.send_list_menu(conv_id, _prepend_ai(ai_prefix, msg), btn_l, sec_l, rows)


async def send_pole_matiere_list(conv_id: str, pole_id: str, lang: str = "ar") -> None:
    cfg = db.get_panel_config() if db.client is not None else dict(DEFAULT_PANEL_CONFIG)
    mat_ids = LYCEE_POLES.get(pole_id) or MOYEN_POLES.get(pole_id) or []
    filtered = [mid for mid in mat_ids if mid in SUBJECT_METADATA and is_subject_enabled(mid, cfg)]
    if not filtered:
        filtered = [mid for mid in mat_ids if mid in SUBJECT_METADATA]
    desc = {"fr": "Copie Drive modifiable", "en": "Editable Drive copy"}.get(lang, "نسخة Drive قابلة للتعديل")
    rows = [{"id": mid, "title": get_subject_label(mid, lang)[:24], "description": desc} for mid in filtered]
    btn_l = {"fr": "Choisir matière", "en": "Choose subject"}.get(lang, "اختر المادة")
    sec_l = {"fr": "Matières disponibles", "en": "Available subjects"}.get(lang, "المواد المتوفرة")
    msg = {"fr": "*Choisissez votre matière* :", "en": "*Choose your subject* :"}.get(lang, "*اختر مادتك التدريسية* :")
    await wa.send_list_menu(conv_id, msg, btn_l, sec_l, rows)


async def send_matiere_menu(conv_id: str, cycle_id: str, ai_prefix: str = "", lang: str = "ar") -> None:
    cfg = db.get_panel_config() if db.client is not None else dict(DEFAULT_PANEL_CONFIG)
    if cycle_id == "cycle_primaire":
        active_ap = get_active_subjects_for_cycle("cycle_primaire", cfg)
        has_gen = any(m in PRIMAIRE_GENERALISTE_MATIERES_BY_LEVEL["4AP"] for m in active_ap)
        has_spe = any(m in PRIMAIRE_SPECIALISTE_MATIERES for m in active_ap)
        if cfg.get("restrict_menus_to_active_subjects", True) and has_spe and not has_gen:
            await send_primaire_specialiste_matiere_menu(conv_id, ai_prefix=ai_prefix, lang=lang)
            return
        await send_primaire_profile_menu(conv_id, ai_prefix)
        return
    active_mats = get_active_subjects_for_cycle(cycle_id, cfg)
    cyc_label = get_cycle_label(cycle_id, lang)
    back_lbl = {"fr": "Retour", "en": "Back"}.get(lang, "رجوع")
    prompt_choose = {
        "fr": f"{cyc_label} — *Choisissez votre matière* :",
        "en": f"{cyc_label} — *Choose your subject* :",
    }.get(lang, f"{cyc_label} — *اختر مادتك التدريسية* :")
    if cfg.get("restrict_menus_to_active_subjects", True) and 1 <= len(active_mats) <= 2:
        btns = [(mid, get_subject_label(mid, lang)[:20]) for mid in active_mats] + [("act_open_menu", back_lbl)]
        await wa.send_reply_buttons(conv_id, _prepend_ai(ai_prefix, prompt_choose), btns)
        return
    if cfg.get("restrict_menus_to_active_subjects", True) and 3 <= len(active_mats) <= 10:
        desc = {"fr": "Copie Drive modifiable", "en": "Editable Drive copy"}.get(lang, "نسخة Drive قابلة للتعديل")
        rows = [{"id": mid, "title": get_subject_label(mid, lang)[:24], "description": desc} for mid in active_mats]
        btn_l = {"fr": "Choisir matière", "en": "Choose subject"}.get(lang, "اختر المادة")
        sec_l = {"fr": "Matières", "en": "Subjects"}.get(lang, "المواد المتوفرة")
        await wa.send_list_menu(conv_id, _prepend_ai(ai_prefix, prompt_choose), btn_l, sec_l, rows)
        return
    if cycle_id == "cycle_lycee":
        await wa.send_reply_buttons(conv_id, _prepend_ai(ai_prefix, prompt_choose), [("pole_lycee_sc", "علوم وتكنولوجيا"), ("pole_lycee_lit", "آداب/فلسفة/تسيير"), ("pole_lycee_lang", "اللغات الأجنبية")])
    else:
        await wa.send_reply_buttons(conv_id, _prepend_ai(ai_prefix, prompt_choose), [("pole_moyen_fond", "عربية/علوم/اجتماعيات"), ("pole_moyen_lang_spe", "لغات/إعلام/بدنية"), ("act_open_menu", back_lbl)])


async def send_annee_menu(conv_id: str, cycle_id: str, matiere_id: str = "", ai_prefix: str = "", lang: str = "ar") -> None:
    annees = get_annees_localized(cycle_id, matiere_id, lang=lang)
    body = {
        "fr": "*Choisissez l'année / le niveau ou le Mega-Pack* :",
        "en": "*Choose your grade / level or Mega-Pack* :",
    }.get(lang, "*اختر المستوى الدراسي أو الحقيبة الشاملة* :")
    btn_l = {"fr": "Choisir niveau", "en": "Choose level"}.get(lang, "اختر المستوى")
    sec_l = {"fr": "Niveaux", "en": "Levels"}.get(lang, "المستويات")
    await wa.send_list_menu(conv_id, _prepend_ai(ai_prefix, body), btn_l, sec_l, annees)


async def send_formule_pricing_menu(conv_id: str, cycle_id: str, matiere_id: str, annee_id: str, ai_prefix: str = "", lang: str = "ar") -> None:
    matiere_label = get_subject_label(matiere_id, lang)
    annee_obj = next((a for a in get_annees_localized(cycle_id, matiere_id, lang) if a["id"] == annee_id), {"title": annee_id.replace("an_", "").upper()})
    cur = "DZD" if lang != "ar" else "دج"
    if annee_id.startswith("an_megapack"):
        mp, vip = get_base_price_for_selection(cycle_id, matiere_id, annee_id, "type_megapack"), get_base_price_for_selection(cycle_id, matiere_id, annee_id, "type_megapack_vip")
        if lang == "fr":
            txt = f"*Mega-Pack {matiere_label}* — Complet : *{mp} DZD* | VIP : *{vip} DZD*"
            btns = [("type_megapack", f"Complet {mp}DZD"[:20]), ("type_megapack_vip", f"VIP {vip}DZD"[:20]), ("act_open_menu", "Changer")]
        elif lang == "en":
            txt = f"*Mega-Pack {matiere_label}* — Full: *{mp} DZD* | VIP: *{vip} DZD*"
            btns = [("type_megapack", f"Full {mp}DZD"[:20]), ("type_megapack_vip", f"VIP {vip}DZD"[:20]), ("act_open_menu", "Change")]
        else:
            txt = f"*Mega-Pack {matiere_label}* — الشامل: *{mp} دج* | VIP: *{vip} دج*"
            btns = [("type_megapack", f"الشامل {mp}دج"[:20]), ("type_megapack_vip", f"VIP {vip}دج"[:20]), ("act_open_menu", "تغيير")]
        await wa.send_reply_buttons(conv_id, _prepend_ai(ai_prefix, txt), btns)
        return

    p_yr = get_base_price_for_selection(cycle_id, matiere_id, annee_id, "type_annee")
    p_un = get_base_price_for_selection(cycle_id, matiere_id, annee_id, "type_unite")
    p_sq = get_base_price_for_selection(cycle_id, matiere_id, annee_id, "type_sequence")
    p_mp = get_base_price_for_selection(cycle_id, matiere_id, annee_id, "type_megapack")
    if lang == "fr":
        rows = [
            {"id": "type_annee", "title": f"Année complète ({p_yr}DZD)"[:24], "description": "Dossier Drive personnel modifiable"},
            {"id": "type_unite", "title": f"Unité / Projet ({p_un}DZD)"[:24], "description": "Une unité complète au choix"},
            {"id": "type_sequence", "title": f"Séquence ({p_sq}DZD)"[:24], "description": "Une séquence précise"},
            {"id": "type_megapack", "title": f"Tous niveaux ({p_mp}DZD)"[:24], "description": "Mega-Pack de tout le cycle"},
            {"id": "type_standalone_supp", "title": f"Bonus seuls ({Config.ADDON_STANDALONE_DZD}DZD)"[:24], "description": "Examens / TD-TP / Flashcards"},
        ]
        btn_l, sec_l = "Choisir formule", "Formules"
        cta = "Choisissez votre formule pour voir l'index + un aperçu PDF gratuit :"
    elif lang == "en":
        rows = [
            {"id": "type_annee", "title": f"Full Year ({p_yr} DZD)"[:24], "description": "Editable personal Drive folder"},
            {"id": "type_unite", "title": f"Unit / Project ({p_un}DZD)"[:24], "description": "One full unit of your choice"},
            {"id": "type_sequence", "title": f"Sequence ({p_sq} DZD)"[:24], "description": "One specific sequence"},
            {"id": "type_megapack", "title": f"All Levels ({p_mp}DZD)"[:24], "description": "Full cycle Mega-Pack"},
            {"id": "type_standalone_supp", "title": f"Extras only ({Config.ADDON_STANDALONE_DZD}DZD)"[:24], "description": "Exams / Worksheets / Flashcards"},
        ]
        btn_l, sec_l = "Choose plan", "Plans"
        cta = "Choose a plan to see the file list + a free PDF sample:"
    else:
        rows = [
            {"id": "type_annee", "title": f"السنة كاملة ({p_yr} دج)"[:24], "description": "نسخة Drive خاصة قابلة للتعديل"},
            {"id": "type_unite", "title": f"وحدة / مشروع ({p_un} دج)"[:24], "description": "وحدة كاملة من اختيارك"},
            {"id": "type_sequence", "title": f"مقطع محدد ({p_sq} دج)"[:24], "description": "مقطع تعلمي محدد"},
            {"id": "type_megapack", "title": f"كل المستويات ({p_mp} دج)"[:24], "description": "Mega-Pack كل مستويات الطور"},
            {"id": "type_standalone_supp", "title": f"إضافات فقط ({Config.ADDON_STANDALONE_DZD} دج)"[:24], "description": "اختبارات / TD-TP / Flashcards"},
        ]
        btn_l, sec_l = "اختر الصيغة", "الصيغ"
        cta = "اختر الصيغة لعرض الفهرس + عينة PDF مجانية :"
    t_credit = get_teacher_credit_line(matiere_id, db.get_panel_config(), annee_id=annee_id, lang=lang)
    t_line = f"\n{t_credit}" if t_credit else ""
    await wa.send_list_menu(conv_id, _prepend_ai(ai_prefix, f"*{matiere_label} — {annee_obj['title']}*{t_line}\n{cta}"), btn_l, sec_l, rows)


async def send_custom_unit_or_sequence_prompt(conv_id: str, item: Dict[str, Any]) -> None:
    if item.get("custom_prompt_type", "UNITE") == "UNITE":
        await wa.send_reply_buttons(conv_id, f"*اختر رقم الوحدة / الفصل ({item['price_dzd']} دج) أو اكتبه* :", [("qunit_1", "الوحدة 1"), ("qunit_2", "الوحدة 2"), ("qunit_3", "الوحدة 3")])
    else:
        await wa.send_reply_buttons(conv_id, f"*اختر رقم المقطع ({item['price_dzd']} دج) أو اكتبه* :", [("qseq_1", "المقطع 1"), ("qseq_2", "المقطع 2"), ("qseq_3", "المقطع 3")])


async def send_supplements_upsell_menu(phone: str, conv_id: str, item: Dict[str, Any]) -> None:
    db.update_session(phone, state="SELECT_SUPPLEMENTS", draft_item=item, conversation_id=conv_id)
    addon_price, selected = item["addon_unit_price_dzd"], item.get("selected_supplements", [])
    rows = [{"id": f"toggle_{sid}", "title": f"{''if sid in selected else ''}{smeta['short_btn']} (+{addon_price}دج)"[:24], "description": smeta["desc"][:72]} for sid, smeta in SUPPLEMENTS_CATALOG.items()]
    if len(selected) < 3 and item["type_id"] != "type_standalone_supp":
        rows.append({"id": "supp_add_all_3", "title": f"الثلاثة معاً (+{addon_price * 3}دج)"[:24], "description": "الاختبارات + TD/TP + PowerPoint"})
    rows.append({"id": "supp_done_continue", "title": f"تأكيد والدفع ({item['price_dzd']}دج)"[:24], "description": "المتابعة الفورية للدفع"})
    await wa.send_list_menu(conv_id, f"*الإضافات الاختيارية* — *{item['matiere_label']}*\nالإجمالي: *{item['price_dzd']} دج*", "إضافة / دفع", f"كل إضافة +{addon_price} دج", rows)


async def send_preview_and_confirm_buttons(phone: str, conv_id: str, item: Dict[str, Any], ai_prefix: str = "", lang: Optional[str] = None) -> None:
    sess = db.get_session(phone, conv_id)
    l = lang if lang in ("ar", "fr", "en") else sess.get("lang", "ar")
    db.update_session(phone, state="PREVIEW_SHOWN", draft_item=item, conversation_id=conv_id, lang=l)
    titles, sample_file, used_count, limit_reached = get_exact_titles_and_sample_docx(phone, item)
    max_s = Config.MAX_FREE_SAMPLES_PER_USER
    total_files_count = len(titles)
    m_lbl = get_subject_label(item.get("matiere_id", ""), l)
    lvl_code = item.get("level_code", "")
    t_cred = get_teacher_credit_line(item.get("matiere_id", ""), db.get_panel_config(), annee_id=item.get("annee_id", ""), lang=l)

    # Fail gracefully : si le niveau n'a encore aucun fichier prêt, ne JAMAIS exposer d'erreur technique ni afficher le bouton Acheter
    if total_files_count == 0:
        if l == "fr":
            msg = f"Le pack *{m_lbl} {lvl_code}* est actuellement en cours de mise à jour. Je peux vous mettre en relation avec *Mme Ilhem Boucherit* pour vous prévenir dès qu'il est prêt, ou vous proposer un autre niveau."
            btns_empty = [("act_help_human", "Parler à Mme Ilhem"), ("act_new_search", "Autre niveau")]
        elif l == "en":
            msg = f"The *{m_lbl} {lvl_code}* pack is currently being updated. I can connect you with *Mme Ilhem Boucherit* so she notifies you as soon as it's ready, or check another grade."
            btns_empty = [("act_help_human", "Talk to Mme Ilhem"), ("act_new_search", "Other grade")]
        else:
            msg = f"حقيبة *{m_lbl} {lvl_code}* قيد التحديث حالياً. يمكنني ربطك مباشرة مع *الأستاذة إلهام بوشريط* لإعلامك فور جهوزيتها أو التحقق من مستوى آخر."
            btns_empty = [("act_help_human", "التحدث مع إلهام"), ("act_new_search", "مستوى آخر")]
        await wa.send_reply_buttons(conv_id, _prepend_ai(ai_prefix, msg), btns_empty)
        return

    res_key = (item.get("allowed_resource_codes") or ["02"])[0]
    res_label = RESOURCE_TYPE_NAMES_I18N.get(res_key, RESOURCE_TYPE_NAMES_I18N["02"]).get(l, "fiches")
    preview_url, preview_name = (None, "")
    if sample_file and not limit_reached:
        preview_url, preview_name = await wa.get_or_upload_preview_docx_url(sample_file["file_id"], sample_file["file_name"])

    cyc_id = item.get("cycle_id", "")
    is_lycee_lang = (cyc_id == "cycle_lycee" and item.get("matiere_id") in ("mat_francais", "mat_anglais"))
    if l == "fr":
        reassure = "S'ouvre sur téléphone et PC (Word .docx modifiable, transférable à la photocopieuse)."
        if cyc_id == "cycle_moyen":
            upsell_txt = "Je vous rajoute les devoirs & examens (+500 DA), les TD ou les flashcards ?"
        elif cyc_id == "cycle_primaire":
            upsell_txt = "Je vous rajoute les devoirs & examens (+500 DA) ou les flashcards ?"
        elif is_lycee_lang:
            upsell_txt = "Je vous rajoute les devoirs & examens (+500 DA) ?"
        else:
            upsell_txt = "Je vous rajoute les devoirs & examens (+500 DA) ?"
        anchor = f"Pack fiches annuel : *{item['price_dzd']} DA* (moins de 6 DA/jour, prêt pour l'Inspecteur). {upsell_txt}"
        if limit_reached:
            body_text = f"Vous avez déjà reçu vos {max_s} échantillons gratuits. {anchor}"
        else:
            body_text = f"Voici votre échantillon {res_label} (*{m_lbl} {lvl_code}*, {used_count}/{max_s}).\n{reassure}\n{anchor}"
        btns = [("act_buy_now", "Oui, envoyer RIP"), ("toggle_supp_supp_examens_distrib", "+Examens (+500 DA)")]
    elif l == "en":
        reassure = "Opens on phone & PC in editable Word (.docx) format, ready to forward to any print shop."
        if cyc_id == "cycle_moyen":
            upsell_txt = "Would you like to add exams/tests (+500 DA), TD worksheets, or flashcards?"
        elif cyc_id == "cycle_primaire":
            upsell_txt = "Would you like to add exams/tests (+500 DA) or flashcards?"
        else:
            upsell_txt = "Would you like to add exams/tests (+500 DA)?"
        anchor = f"Full-year lesson plans pack: *{item['price_dzd']} DA* (less than 6 DA/day, Inspector-ready). {upsell_txt}"
        if limit_reached:
            body_text = f"You have already received your {max_s} free samples. {anchor}"
        else:
            body_text = f"Here is your {res_label} sample for *{m_lbl} {lvl_code}* ({used_count}/{max_s}).\n{reassure}\n{anchor}"
        btns = [("act_buy_now", "Yes, send RIP"), ("toggle_supp_supp_examens_distrib", "+Exams (+500 DA)")]
    else:
        reassure = "تفتح على الهاتف والكمبيوتر (Word .docx قابل للتعديل والإرسال مباشرة للطباعة)."
        if cyc_id == "cycle_moyen":
            upsell_txt = "هل أضيف لك الفروض والاختبارات (+500 دج)، الأعمال الموجهة (TD) أو بطاقات المراجعة؟"
        elif cyc_id == "cycle_primaire":
            upsell_txt = "هل أضيف لك الفروض والاختبارات (+500 دج) أو بطاقات المراجعة؟"
        else:
            upsell_txt = "هل أضيف لك الفروض والاختبارات (+500 دج)؟"
        anchor = f"حقيبة المذكرات السنوية : *{item['price_dzd']} دج* (أقل من 6 دج يومياً). {upsell_txt}"
        if limit_reached:
            body_text = f"استلمت العينات المجانية ({max_s}/{max_s}). {anchor}"
        else:
            body_text = f"إليك عينة {res_label} (*{m_lbl} {lvl_code}*، {used_count}/{max_s}).\n{reassure}\n{anchor}"
        btns = [("act_buy_now", "نعم، أرسل RIP"), ("toggle_supp_supp_examens_distrib", "+اختبارات (+500 دج)")]

    await wa.send_reply_buttons(
        conv_id, body_text, btns,
        attachment_url=preview_url, attachment_type="file" if preview_url else None, attachment_name=preview_name if preview_url else None,
    )


async def send_cart_menu(phone: str, conv_id: str, cart: List[Dict[str, Any]], ai_prefix: str = "", lang: Optional[str] = None) -> None:
    sess = db.get_session(phone, conv_id)
    l = lang if lang in ("ar", "fr", "en") else sess.get("lang", "ar")
    summary = _prepend_ai(ai_prefix, format_cart_summary_ar(cart, sess.get("flash_discount_active", 0), lang=l))
    if not cart:
        add_btn = {"fr": "Choisir un pack", "en": "Browse packs"}.get(l, "اختيار مذكرات")
        await wa.send_reply_buttons(conv_id, summary, [("act_add_more", add_btn)])
        return
    if l == "fr":
        await wa.send_reply_buttons(conv_id, f"{summary}\n\n*Finalisez votre commande* :", [("act_checkout", "Payer maintenant"), ("act_add_more", "Ajouter pack"), ("act_clear_cart", "Vider")])
    elif l == "en":
        await wa.send_reply_buttons(conv_id, f"{summary}\n\n*Complete your order* :", [("act_checkout", "Checkout"), ("act_add_more", "Add pack"), ("act_clear_cart", "Clear")])
    else:
        await wa.send_reply_buttons(conv_id, f"{summary}\n\n*أكمل طلبك الآن* :", [("act_checkout", "تأكيد والدفع"), ("act_add_more", "إضافة باقة"), ("act_clear_cart", "إفراغ السلة")])


async def send_payment_instructions(phone: str, conv_id: str, cart: List[Dict[str, Any]], banner: str = "", lang: Optional[str] = None) -> None:
    sess = db.get_session(phone, conv_id)
    l = lang if lang in ("ar", "fr", "en") else sess.get("lang", "ar")
    _, discount, total_dzd = compute_cart_pricing(cart, sess.get("flash_discount_active", 0))

    # Mode Simulation avec paiement désactivé -> validation immédiate et demande d'email pour livraison ZIP
    if _SIM_CAPTURE_VAR.get() is not None and _SIM_BYPASS_PAYMENT_VAR.get():
        saved_email = extract_and_fix_email(str(sess.get("email") or "")) or ""
        order_id = db.create_order(
            phone, conv_id, saved_email, cart, 0, "PAID_SIMULATION",
            "", f"sim_{uuid.uuid4().hex[:10]}", f"SIM-{int(time.time())}",
            {"simulation": True, "bypass_payment": True},
        )
        if saved_email:
            await finalize_clone_delivery_for_order(order_id, saved_email)
            return
        db.update_session(phone, state="PAID_WAIT_EMAIL", cart=cart, draft_item={}, pending_order_id=order_id, conversation_id=conv_id, lang=l)
        sim_msg = {
            "fr": f"[Mode Simulation — Paiement désactivé] Commande #{order_id} validée sans paiement.\nEnvoyez votre adresse email pour recevoir le pack en fichier .zip par mail.",
            "en": f"[Simulation Mode — Payment disabled] Order #{order_id} confirmed without payment.\nSend your email address to receive the .zip pack by email.",
            "ar": f"[وضع المحاكاة — الدفع معطّل] تم تأكيد الطلب #{order_id} بدون دفع.\nأرسل بريدك الإلكتروني الآن لاستلام الحقيبة بصيغة .zip عبر البريد.",
        }.get(l)
        await wa.send_text(conv_id, sim_msg)
        return

    db.update_session(phone, state="WAIT_RECEIPT", cart=cart, draft_item={}, conversation_id=conv_id, lang=l)
    if _SIM_CAPTURE_VAR.get() is None:
        try:
            sp_imgs = await asyncio.to_thread(drive_service.list_social_proof_images)
            if sp_imgs:
                picks = random.sample(sp_imgs, min(3, len(sp_imgs)))
                for pick in picks:
                    sp_bytes, _ = await asyncio.to_thread(drive_service._download_drive_file_bytes, pick["id"], pick.get("mimeType", ""))
                    if sp_bytes:
                        sp_url = await wa.upload_bytes_to_zernio(sp_bytes, pick.get("name", "avis.png"), pick.get("mimeType", "image/png"))
                        if sp_url:
                            await wa._post_message(conv_id, {"message": "", "attachmentUrl": sp_url, "attachmentType": "image"})
        except Exception:
            pass

    raw_rip = re.sub(r"\s+", "", str(Config.CCP_RIP or "")).strip()
    if raw_rip:
        await wa._post_message(conv_id, {"message": raw_rip, "linkPreview": False})

    prefix = f"{banner}\n\n" if banner else ""
    if l == "fr":
        txt = (
            f"{prefix}*3 façons simples de régler ({total_dzd} DA)* :\n"
            f"1. *BaridiMob* : copiez le RIP ci-dessus et envoyez la capture ici.\n"
            f"2. *Bureau de Poste (CCP {Config.CCP_COMPTE})* : envoyez la photo du reçu.\n"
            f"3. *Via un proche ou collègue* ayant BaridiMob si vous n'avez pas de solde ce soir.\n"
            f"Dès réception du reçu + votre email, livraison Drive + fichier .zip en 2 minutes."
        )
        btns = []
    elif l == "en":
        txt = (
            f"{prefix}*3 easy ways to pay ({total_dzd} DA)* :\n"
            f"1. *BaridiMob*: copy the RIP above and send the screenshot here.\n"
            f"2. *Post Office (CCP {Config.CCP_COMPTE})*: send a photo of the receipt.\n"
            f"3. *Via a colleague or family member* with BaridiMob if you don't have balance tonight.\n"
            f"Once confirmed with your email, Drive + .zip delivery within 2 minutes."
        )
        btns = []
    else:
        txt = (
            f"{prefix}*3 طرق سهلة للدفع ({total_dzd} دج)* :\n"
            f"1. *BaridiMob* : انسخ الرقم أعلاه وأرسل لقطة شاشة للوصل هنا.\n"
            f"2. *مكتب البريد (CCP {Config.CCP_COMPTE})* : أرسل صورة الوصل.\n"
            f"3. *عبر زميل أو قريب* يملك BaridiMob إذا لم يكن لديك رصيد الآن.\n"
            f"فور تأكيد الوصل مع بريدك الإلكتروني، يصلك ملف Drive + ملف .zip في دقيقتين."
        )
        btns = []
    await wa.send_text(conv_id, txt)


async def re_prompt_current_step_buttons(phone: str, conv_id: str, session: Dict[str, Any], ai_prefix: str = "") -> None:
    state, draft, cart = session.get("state", "WELCOME"), session.get("draft_item", {}), session.get("cart", [])
    l = session.get("lang", "ar")
    if state == "ASK_SUBJECT_YEAR":
        await send_ask_subject_year_prompt(phone, conv_id, lang=l, ai_prefix=ai_prefix)
    elif state == "SUPPORT_MODE":
        await send_support_menu(phone, conv_id, ai_prefix)
    elif state == "PAID_WAIT_EMAIL":
        msg = {
            "fr": "Envoyez votre adresse Gmail pour créer votre dossier personnel en mode Éditeur.",
            "en": "Please send your Gmail address to create your personal Editor folder.",
        }.get(l, "أرسل بريدك Gmail لإنشاء نسختك الخاصة من المجلد وتفعيل وضع المحرر فوراً.")
        await wa.send_text(conv_id, _prepend_ai(ai_prefix, msg))
    elif state == "SELECT_MATIERE" and draft.get("cycle_id"):
        await send_matiere_menu(conv_id, draft["cycle_id"], ai_prefix, lang=l)
    elif state == "SELECT_ANNEE" and draft.get("cycle_id"):
        await send_annee_menu(conv_id, draft["cycle_id"], draft.get("matiere_id", ""), ai_prefix, lang=l)
    elif state == "SELECT_AP_GEN_SCOPE" and draft.get("annee_id"):
        await send_primaire_generaliste_scope_menu(conv_id, draft["annee_id"], ai_prefix)
    elif state == "SELECT_TYPE" and draft.get("cycle_id") and draft.get("matiere_id") and draft.get("annee_id"):
        await send_formule_pricing_menu(conv_id, draft["cycle_id"], draft["matiere_id"], draft["annee_id"], ai_prefix, lang=l)
    elif state == "WAIT_CUSTOM_TEXT" and draft:
        await send_custom_unit_or_sequence_prompt(conv_id, draft)
    elif state == "SELECT_SUPPLEMENTS" and draft.get("sku"):
        await send_supplements_upsell_menu(phone, conv_id, draft)
    elif state == "PREVIEW_SHOWN" and draft.get("sku"):
        p = draft.get("price_dzd", "")
        m_lbl = get_subject_label(draft.get("matiere_id", ""), l)
        if l == "fr":
            await wa.send_reply_buttons(conv_id, _prepend_ai(ai_prefix, f"Pour commander *{m_lbl}* ({p} DZD) :"), [("act_buy_now", f"Acheter {p}DZD"[:20]), ("act_edit_supps", "Bonus"), ("act_add_cart", "Panier")])
        elif l == "en":
            await wa.send_reply_buttons(conv_id, _prepend_ai(ai_prefix, f"To order *{m_lbl}* ({p} DZD):"), [("act_buy_now", f"Buy {p}DZD"[:20]), ("act_edit_supps", "Extras"), ("act_add_cart", "Cart")])
        else:
            await wa.send_reply_buttons(conv_id, _prepend_ai(ai_prefix, f"لإتمام طلب *{m_lbl}* ({p} دج) :"), [("act_buy_now", f"شراء الآن {p}دج"[:20]), ("act_edit_supps", "إضافات"), ("act_add_cart", "أضف للسلة")])
    elif state == "CART_MENU" and cart:
        await send_cart_menu(phone, conv_id, cart, ai_prefix, lang=l)
    elif state == "WAIT_RECEIPT" and cart:
        await send_payment_instructions(phone, conv_id, cart, banner=f"{ai_prefix}"if ai_prefix else "", lang=l)
    else:
        await send_ask_subject_year_prompt(phone, conv_id, lang=l, ai_prefix=ai_prefix)


# ==============================================================================
# 9. LIVRAISON CLONAGE DRIVE + VISION REÇU + SAV IA
# ==============================================================================

async def finalize_pad_readonly_delivery_for_order(order_id: int, client_email: str) -> None:
    """
    Pay After Delivery (Lecture Seule révocable) :
    Crée le dossier Drive en LECTURE SEULE (sans téléchargement/copie, sans ZIP)
    pour permettre la révocation immédiate en cas de non-paiement, ou le passage en Éditeur + ZIP dès réception du reçu.
    """
    order = db.get_order(order_id)
    if not order:
        return
    phone = order["phone"]
    sess = db.get_session(phone)
    conv_id = order["conversation_id"] or sess.get("conversation_id", "")
    l = sess.get("lang", "fr")
    cart = order["cart"]
    db.update_order_email(order_id, client_email)

    folder_id, folder_url, cloned_files = await asyncio.to_thread(
        drive_service.clone_pack_folder_for_client, order_id, phone, client_email, cart, True
    )
    if not folder_id:
        msg = {
            "fr": f"Votre demande d'aperçu lecture seule (#{order_id}) est enregistrée pour `{client_email}`. Votre lien Drive arrive dans un instant.",
            "en": f"Your read-only preview request (#{order_id}) is saved for `{client_email}`. Your Drive link is on the way.",
            "ar": f"تم تسجيل طلب المعاينة للطلب #{order_id} على بريدك `{client_email}`. سيصلك رابط Drive خلال لحظات.",
        }.get(l)
        await wa.send_text(conv_id, msg)
        return

    db.update_order_status(order_id, "PAD_PREVIEW_SENT", cloned_folder_id=folder_id, cloned_folder_url=folder_url, cloned_files=cloned_files, phone=phone)
    db.update_session(phone, state="WAIT_RECEIPT", pending_order_id=order_id, email=client_email, conversation_id=conv_id, lang=l)

    _, _, total_dzd = compute_cart_pricing(cart, sess.get("flash_discount_active", 0))
    raw_rip = re.sub(r"\s+", "", str(Config.CCP_RIP or "")).strip()
    msg = {
        "fr": (
            f"Voici votre accès *lecture seule* sur Google Drive pour vérifier le pack (commande #{order_id}) :\n{folder_url}\n\n"
            f"Dès réception de votre reçu BaridiMob/CCP ({total_dzd} DA — RIP `{raw_rip}`), nous débloquons immédiatement le mode Éditeur + l'envoi du .zip par email."
        ),
        "en": (
            f"Here is your *read-only* Google Drive preview to inspect the full pack (Order #{order_id}):\n{folder_url}\n\n"
            f"Once you send your BaridiMob/CCP receipt ({total_dzd} DA — RIP `{raw_rip}`), we immediately unlock full Editor access + email the downloadable .zip."
        ),
        "ar": (
            f"إليك رابط المعاينة *للقراءة فقط* على Google Drive للتحقق من كامل الحقيبة (الطلب #{order_id}) :\n{folder_url}\n\n"
            f"فور إرسال وصل BaridiMob/CCP ({total_dzd} دج — RIP `{raw_rip}`), يتم تفعيل صلاحية التعديل الكاملة وإرسال ملف .zip عبر البريد فوراً."
        ),
    }.get(l)
    await wa.send_text(conv_id, msg)

async def finalize_clone_delivery_for_order(order_id: int, client_email: str) -> None:
    order = db.get_order(order_id)
    if not order or order["status"] == "DELIVERED":
        return
    phone = order["phone"]
    sess = db.get_session(phone)
    conv_id = order["conversation_id"] or sess.get("conversation_id", "")
    l = sess.get("lang", "fr")
    cart = order["cart"]
    db.update_order_email(order_id, client_email)

    if order.get("status") == "PAD_PREVIEW_SENT" and order.get("cloned_folder_id"):
        folder_id = order["cloned_folder_id"]
        folder_url = order.get("cloned_folder_url") or f"https://drive.google.com/drive/folders/{folder_id}"
        cloned_files = list(order.get("cloned_files") or [])
        await asyncio.to_thread(drive_service.unlock_and_upgrade_to_editor, folder_id, client_email, cloned_files)
    else:
        folder_id, folder_url, cloned_files = await asyncio.to_thread(
            drive_service.clone_pack_folder_for_client, order_id, phone, client_email, cart, False
        )
    zip_bytes, zip_filename, zip_download_url, zipped_count, zip_size_mb = await asyncio.to_thread(
        drive_service.build_order_zip_archive, order_id, cloned_files, cart, folder_id
    )

    if not folder_id and zipped_count == 0:
        if l == "fr":
            await wa.send_text(conv_id, f"Commande #{order_id} confirmée et email `{client_email}` enregistré. Mme Ilhem finalise votre envoi dans quelques instants.")
        elif l == "en":
            await wa.send_text(conv_id, f"Order #{order_id} confirmed and email `{client_email}` saved. Mme Ilhem will send your pack shortly.")
        else:
            await wa.send_text(conv_id, f"تم تأكيد الطلب #{order_id} وحفظ بريدك `{client_email}`. سيقوم المشرف بإرسال حقيبتك خلال لحظات.")
        admin_conv = db.get_admin_conversation_id()
        if admin_conv and _SIM_CAPTURE_VAR.get() is None:
            await wa.send_text(admin_conv, f"Livraison auto incomplète pour la commande #{order_id} ({client_email} / +{phone}).")
        return

    db.update_order_status(order_id, "DELIVERED", cloned_folder_id=folder_id, cloned_folder_url=folder_url, cloned_files=cloned_files, phone=phone)
    db.update_session(phone, state="WELCOME", draft_item={}, cart=[], email=client_email, pending_order_id=0, flash_discount_active=0, conversation_id=conv_id)

    zip_parts = getattr(drive_service, "_last_zip_parts_by_order", {}).pop(order_id, None)
    parts_sent_count = 0
    if zip_parts and len(zip_parts) > 1:
        mail_ok, mail_detail = True, ""
        for idx_p, (p_bytes, p_name, p_cnt, p_mb) in enumerate(zip_parts, 1):
            ok_i, det_i = await asyncio.to_thread(
                drive_service.send_delivery_email_with_clone_link,
                client_email, order_id, folder_url, cart, p_cnt,
                p_bytes, p_name, "", l,
            )
            if ok_i:
                parts_sent_count += 1
            else:
                mail_ok, mail_detail = False, det_i
                break
        if mail_ok:
            mail_detail = f"{parts_sent_count}/{len(zip_parts)} parties envoyées"
    else:
        mail_ok, mail_detail = await asyncio.to_thread(
            drive_service.send_delivery_email_with_clone_link,
            client_email, order_id, folder_url, cart, max(len(cloned_files), zipped_count),
            zip_bytes, zip_filename, zip_download_url, l,
        )

    if not mail_ok and not folder_url and not zip_download_url:
        err_msg = {
            "fr": f"Votre commande #{order_id} est validée, mais l'envoi automatique vers `{client_email}` a échoué ({mail_detail}). Nous restons disponibles pour votre suivi client.",
            "en": f"Your order #{order_id} is confirmed, but automatic delivery to `{client_email}` failed ({mail_detail}). We remain available for your follow-up.",
            "ar": f"تم تأكيد طلبك #{order_id}، لكن تعذر الإرسال التلقائي إلى `{client_email}` ({mail_detail}). نبقى في خدمتكم لمتابعة طلبكم.",
        }.get(l)
        await wa.send_reply_buttons(conv_id, err_msg, [("act_help_human", "Mme Ilhem" if l != "ar" else "التواصل مع إلهام")])
        return

    if parts_sent_count > 1:
        zip_line_fr = f"Pack complet envoyé en *{parts_sent_count} emails* (.zip, {zip_size_mb} Mo au total) à `{client_email}`."
    elif mail_ok and zip_bytes:
        zip_line_fr = f"Archive *{zip_filename}* ({zip_size_mb} Mo) envoyée en pièce jointe à `{client_email}`."
    elif zip_download_url:
        zip_line_fr = f"Lien de téléchargement ZIP ({zip_size_mb} Mo) : {zip_download_url}"
    elif mail_ok:
        zip_line_fr = f"Email envoyé à `{client_email}`."
    else:
        zip_line_fr = f"Archive prête ({zip_filename}, {zip_size_mb} Mo) — email non envoyé ({mail_detail})."

    drive_line_fr = f"\nDossier Google Drive (accès Éditeur — suivi client inclus) : {folder_url}" if folder_url else ""

    if l == "fr":
        await wa.send_reply_buttons(
            conv_id,
            f"*Commande #{order_id} livrée.*\n\n{zip_line_fr}{drive_line_fr}",
            [("act_add_more", "Menu")],
        )
    elif l == "en":
        drive_line_en = f"\nGoogle Drive folder: {folder_url}" if folder_url else ""
        zip_line_en = (
            f"Archive *{zip_filename}* ({zip_size_mb} MB) emailed as an attachment to `{client_email}`."
            if (mail_ok and zip_bytes) else (
                f"ZIP download link ({zip_size_mb} MB): {zip_download_url}"
                if zip_download_url else (
                    f"Delivery email sent to `{client_email}`." if mail_ok else f"Archive ready ({zip_filename}) — email not sent ({mail_detail})."
                )
            )
        )
        await wa.send_reply_buttons(
            conv_id,
            f"*Order #{order_id} delivered.*\n\n{zip_line_en}{drive_line_en}\n\nWe remain available for your follow-up.",
            [("act_add_more", "Menu")],
        )
    else:
        drive_line_ar = f"\nرابط مجلدك على Drive : {folder_url}" if folder_url else ""
        zip_line_ar = (
            f"تم إرسال الملف المضغوط *{zip_filename}* ({zip_size_mb} Mo) مباشرة إلى بريدك `{client_email}`."
            if (mail_ok and zip_bytes) else (
                f"رابط تحميل الملف المضغوط (.zip) : {zip_download_url}"
                if zip_download_url else (
                    f"تم الإرسال إلى بريدك `{client_email}`." if mail_ok else f"الملف المضغوط جاهز ({zip_filename}) — تعذر إرسال البريد ({mail_detail})."
                )
            )
        )
        await wa.send_reply_buttons(
            conv_id,
            f"*تم تسليم طلبك #{order_id}.*\n\n{zip_line_ar}{drive_line_ar}\n\nنبقى في خدمتكم لمتابعة طلبكم.",
            [("act_add_more", "القائمة الرئيسية")],
        )


async def trigger_post_payment_flow(order_id: int) -> None:
    order = db.get_order(order_id)
    if not order:
        return
    phone = order["phone"]
    conv_id = order["conversation_id"] or db.get_session(phone).get("conversation_id", "")
    email = extract_and_fix_email(order.get("email") or db.get_session(phone).get("email") or "")
    if email:
        await finalize_clone_delivery_for_order(order_id, email)
    else:
        db.update_order_status(order_id, "PAID_WAIT_EMAIL")
        db.update_session(phone, state="PAID_WAIT_EMAIL", pending_order_id=order_id, conversation_id=conv_id)
        await wa.send_text(conv_id, f"*تم تأكيد وصل الدفع بنجاح (الطلب #{order_id}) !*\n\n*أرسل بريدك الإلكتروني (Gmail) الآن* لإنشاء نسختك الخاصة وتفعيل صلاحية التعديل (Éditeur) فوراً ")


async def handle_receipt_submission(
    phone: str, conv_id: str, attachment_url: str, platform_msg_id: str, session: Dict[str, Any], caption_text: str = ""
) -> None:
    cart = session["cart"]
    if not cart and session.get("draft_item", {}).get("sku"):
        cart = [session["draft_item"]]
        db.update_session(phone, cart=cart, draft_item={}, conversation_id=conv_id)

    email_from_caption = extract_and_fix_email(caption_text) if caption_text else None
    email = email_from_caption or session.get("email") or ""
    if email_from_caption:
        db.update_session(phone, email=email_from_caption, conversation_id=conv_id)

    _, _, total_dzd = compute_cart_pricing(cart, session.get("flash_discount_active", 0))
    media_bytes, mime_type = await wa.download_attachment_bytes(attachment_url, conv_id, platform_msg_id, 0)
    if not media_bytes:
        await wa.send_text(conv_id, "تعذر قراءة الوصل (صورة أو PDF). يرجى إعادة إرساله بوضوح.")
        return

    receipt_hash = hashlib.sha256(media_bytes).hexdigest()
    ai_report = await ai_assistant.verify_receipt_media(media_bytes, mime_type, total_dzd)
    is_pdf = mime_type == "application/pdf" or media_bytes[:4] == b"%PDF"
    del media_bytes
    gc.collect()
    tx_id = str(ai_report.get("transaction_id", "UNKNOWN")).strip()

    if db.is_receipt_already_used(receipt_hash, tx_id):
        await wa.send_text(conv_id, "هذا الوصل مستخدم مسبقاً. يرجى إرسال وصل الدفع الجديد الخاص بطلبك.")
        return

    current_mode = db.get_payment_mode()
    is_valid_ai = (
        bool(ai_report.get("is_valid_receipt"))
        and int(ai_report.get("detected_amount_dzd", 0)) >= total_dzd
        and bool(ai_report.get("receiver_rip_match"))
        and float(ai_report.get("confidence", 0.0)) >= Config.AI_CONFIDENCE_THRESHOLD
    )

    order_id = db.create_order(phone, conv_id, email, cart, total_dzd, "VERIFYING", attachment_url, receipt_hash, tx_id, ai_report)

    if current_mode == "auto" and is_valid_ai:
        db.register_used_receipt(receipt_hash, tx_id, order_id, phone)
        await trigger_post_payment_flow(order_id)
        admin_conv = db.get_admin_conversation_id()
        if Config.ADMIN_NOTIFY_AUTO and admin_conv:
            await wa.send_text(admin_conv, f"تحقق آلي ({ai_report.get('document_format')}) #{order_id} | +{phone} | {total_dzd} دج")
        return

    db.update_session(phone, state="WAITING_ADMIN_APPROVAL", pending_order_id=order_id, conversation_id=conv_id)
    await wa.send_text(conv_id, "تم استلام الوصل! جاري التأكيد اليدوي السريع لتفعيل مجلدك الخاص هنا.")
    admin_conv = db.get_admin_conversation_id()
    cfg_notif = db.get_panel_config()
    if admin_conv and cfg_notif.get("notify_receipt_hybrid", True):
        badge = "مقبول IA"if is_valid_ai else "مراجعة يدوية"
        caption = f"*طلب #{order_id}* ({badge} — {ai_report.get('document_format', 'MEDIA')})\n+{phone} | {total_dzd} دج (المقروء: {ai_report.get('detected_amount_dzd', 0)} دج)\nRIP: {'نعم'if ai_report.get('receiver_rip_match') else 'لا'} | TX: `{tx_id}`"
        await wa.send_media_with_buttons(
            admin_conv, attachment_url, "file" if is_pdf else "image", caption,
            buttons=[(f"admin_ok_{order_id}", "تأكيد وإنشاء المجلد"), (f"admin_ko_{order_id}", "رفض الوصل")],
            filename=f"Recu_{order_id}.pdf" if is_pdf else "",
        )


async def handle_support_message(phone: str, conv_id: str, client_text: str) -> None:
    order = db.get_latest_delivered_order(phone)
    if not order:
        await send_support_menu(phone, conv_id, ai_prefix="لم نجد طلباً مسلماً مرتبطاً بهذا الرقم.")
        return

    plan = await ai_assistant.parse_support_action(client_text, order)
    action = plan.get("action", "answer_only")
    reply_ar = str(plan.get("reply_ar") or "").strip()

    if action == "resend_folder_link":
        db.log_support_ticket(phone, order["order_id"], client_text, action, 0)
        await wa.send_reply_buttons(conv_id, f"*رابط مجلدك (#{order['order_id']})* :\n{order['cloned_folder_url']}\nالمحرر : `{order['email']}`", [("act_open_support", "تعديل آخر"), ("act_new_search", "القائمة الرئيسية")])
        return

    if action == "escalate_admin":
        db.log_support_ticket(phone, order["order_id"], client_text, action, 0)
        admin_conv = db.get_admin_conversation_id()
        if admin_conv:
            await wa.send_text(admin_conv, f"*طلب SAV #{order['order_id']}*\n+{phone} ({order['email']})\n{order['cloned_folder_url']}\n{client_text}")
        await wa.send_reply_buttons(conv_id, f"{reply_ar or 'تم تحويل طلبك للمشرف وسيتواصل معك قريباً.'}", [("act_new_search", "القائمة الرئيسية")])
        return

    if action in ("replace_text_all", "replace_text_file", "append_text_file", "rename_file", "grant_editor_email"):
        mod_count, mod_names = await asyncio.to_thread(drive_service.execute_client_modification, order, plan)
        db.log_support_ticket(phone, order["order_id"], client_text, action, mod_count)
        if mod_count > 0:
            preview = "\n".join(f"• `{n[:50]}`" for n in mod_names[:6])
            extra = f"\n_... و +{mod_count - 6} ملفات أخرى._" if mod_count > 6 else ""
            await wa.send_reply_buttons(conv_id, f"*تم التعديل تلقائياً ({mod_count} عنصر) !*\n{reply_ar}\n\n{preview}{extra}\n\n{order['cloned_folder_url']}", [("act_open_support", "تعديل آخر"), ("act_new_search", "القائمة الرئيسية")])
        else:
            await wa.send_reply_buttons(conv_id, f"لم أجد النص أو الملف المطلوب بدقة.\n{reply_ar}\nمثال: غيّر « الاسم القديم » إلى « أ. أحمد »", [("act_help_human", "المشرف"), ("act_new_search", "القائمة الرئيسية")])
        return

    db.log_support_ticket(phone, order["order_id"], client_text, "answer_only", 0)
    await send_support_menu(phone, conv_id, ai_prefix=reply_ar)


async def execute_relance_for_session(sess: Dict[str, Any], stage: int) -> None:
    """Rule 03/04/05: Relance 2 vagues (2h friction check + 16h / 20h30 DZ Pay-After-Delivery), multilingue, 0 emoji, <=320 chars."""
    phone, conv_id = sess["phone"], sess.get("conversation_id", "")
    if not conv_id:
        return
    draft, cart = sess.get("draft_item", {}), sess.get("cart", [])
    l = sess.get("lang", "fr")
    state = sess.get("state", "")
    db.mark_relance_stage_sent(phone, stage)
    active = cart if cart else ([draft] if draft.get("sku") else [])
    if not active:
        return
    m_lbl = get_subject_label(active[0].get("matiere_id", ""), l) if active[0].get("matiere_id") else active[0].get("matiere_label", "")
    lvl = active[0].get("level_code") or active[0].get("annee_label", "")
    pack_desc = f"*{m_lbl} {lvl}*".strip()
    _, _, total_net = compute_cart_pricing(active, sess.get("flash_discount_active", 0))

    if state == "WAIT_RECEIPT":
        if stage == 1:
            msg = {
                "fr": f"Bonjour ! Avez-vous besoin d'aide pour le paiement BaridiMob ou au Bureau de Poste pour votre pack {pack_desc} ?",
                "en": f"Hi! Do you need any help completing your BaridiMob or post-office payment for your {pack_desc} pack?",
                "ar": f"مرحباً! هل تحتاجون إلى مساعدة لإتمام الدفع عبر BaridiMob أو مكتب البريد لحقيبة {pack_desc}؟",
            }.get(l)
            btns = {
                "fr": [("act_pay_after_delivery", "Livré AVANT paiement"), ("act_help_human", "Aide paiement")],
                "en": [("act_pay_after_delivery", "Delivered BEFORE pay"), ("act_help_human", "Payment help")],
                "ar": [("act_pay_after_delivery", "استلام قبل الدفع"), ("act_help_human", "مساعدة في الدفع")],
            }.get(l)
            await wa.send_reply_buttons(conv_id, msg, btns)
        elif stage == 2:
            msg = {
                "fr": f"Pour vous rassurer, nous proposons le *paiement après livraison* sur votre pack {pack_desc} ({total_net} DZD) : vous recevez et vérifiez d'abord vos fichiers Word.",
                "en": f"For complete peace of mind, we offer *Pay After Delivery* on your {pack_desc} pack ({total_net} DZD): you receive and verify your Word files first.",
                "ar": f"لراحتكم التامة، نوفر لكم خيار *الدفع بعد الاستلام* لحقيبة {pack_desc} ({total_net} دج) : تستلمون الملفات وتتحققون منها أولاً.",
            }.get(l)
            btns = {
                "fr": [("act_pay_after_delivery", "Recevoir d'abord"), ("act_help_human", "Parler à Mme Ilhem")],
                "en": [("act_pay_after_delivery", "Receive first"), ("act_help_human", "Talk to Mme Ilhem")],
                "ar": [("act_pay_after_delivery", "استلام الحقيبة أولاً"), ("act_help_human", "التحدث مع إلهام")],
            }.get(l)
            await wa.send_reply_buttons(conv_id, msg, btns)
        return

    if stage == 1:
        msg = {
            "fr": f"Avez-vous pu ouvrir l'échantillon {pack_desc} sur votre téléphone ou PC ? Le pack complet est prêt ({total_net} DZD).",
            "en": f"Were you able to open the {pack_desc} sample on your phone or PC? The complete pack is ready ({total_net} DZD).",
            "ar": f"هل تمكنتم من فتح عينة {pack_desc} على الهاتف أو الحاسوب؟ الحقيبة الكاملة جاهزة ({total_net} دج).",
        }.get(l)
        btns = {
            "fr": [("act_buy_now", f"Commander ({total_net} DZD)"[:20]), ("act_pay_after_delivery", "Livré AVANT paiement")],
            "en": [("act_buy_now", f"Order ({total_net} DZD)"[:20]), ("act_pay_after_delivery", "Delivered BEFORE pay")],
            "ar": [("act_buy_now", f"طلب ({total_net} دج)"[:20]), ("act_pay_after_delivery", "استلام قبل الدفع")],
        }.get(l)
        await wa.send_reply_buttons(conv_id, msg, btns)
    elif stage == 2:
        msg = {
            "fr": f"Votre pack {pack_desc} ({total_net} DZD) est disponible avec *paiement après livraison* : vous vérifiez vos fiches Word avant de régler.",
            "en": f"Your {pack_desc} pack ({total_net} DZD) is available with *Pay After Delivery*: verify your editable Word files first before paying.",
            "ar": f"حقيبة {pack_desc} ({total_net} دج) متوفرة مع خيار *الدفع بعد الاستلام* : تتحققون من ملفات Word أولاً قبل الدفع.",
        }.get(l)
        btns = {
            "fr": [("act_pay_after_delivery", "Livré AVANT paiement"), ("act_help_human", "Parler à Mme Ilhem")],
            "en": [("act_pay_after_delivery", "Delivered BEFORE pay"), ("act_help_human", "Talk to Mme Ilhem")],
            "ar": [("act_pay_after_delivery", "استلام قبل الدفع"), ("act_help_human", "التحدث مع إلهام")],
        }.get(l)
        await wa.send_reply_buttons(conv_id, msg, btns)


# ==============================================================================
# 10. ROUTEUR PRINCIPAL ZERNIO `message.received`
# ==============================================================================
QUICK_UNITE_BUTTONS = {"qunit_1": "الوحدة / الفصل 1", "qunit_2": "الوحدة / الفصل 2", "qunit_3": "الوحدة / الفصل 3"}
QUICK_SEQUENCE_BUTTONS = {"qseq_1": "المقطع 1", "qseq_2": "المقطع 2", "qseq_3": "المقطع 3"}


def _normalize_phone(raw: str) -> str:
    return normalize_dz_phone(raw)


def _extract_clicked_id(message: Dict[str, Any], metadata: Dict[str, Any], data: Dict[str, Any]) -> str:
    """Extrait l'ID de bouton/liste Zernio/WhatsApp depuis tous les formats de payload possibles."""
    candidates = [
        metadata.get("postbackPayload"),
        metadata.get("quickReplyPayload"),
        metadata.get("interactiveId"),
        metadata.get("buttonPayload"),
        metadata.get("listReplyId"),
        metadata.get("payload"),
        metadata.get("buttonId"),
        metadata.get("selectedRowId"),
    ]
    postback = message.get("postback")
    if isinstance(postback, dict):
        candidates.append(postback.get("payload") or postback.get("id"))
    elif isinstance(postback, str):
        candidates.append(postback)
    qr = message.get("quickReply") or message.get("quick_reply")
    if isinstance(qr, dict):
        candidates.append(qr.get("payload") or qr.get("id"))
    interactive = message.get("interactive")
    if isinstance(interactive, dict):
        br = interactive.get("button_reply") or interactive.get("buttonReply") or {}
        lr = interactive.get("list_reply") or interactive.get("listReply") or {}
        if isinstance(br, dict):
            candidates.append(br.get("id") or br.get("payload"))
        if isinstance(lr, dict):
            candidates.append(lr.get("id") or lr.get("payload"))
    data_pb = data.get("postback")
    if isinstance(data_pb, dict):
        candidates.append(data_pb.get("payload") or data_pb.get("id"))
    for c in candidates:
        if c and str(c).strip():
            return str(c).strip()
    return ""


HUMAN_HANDOFF_PATTERNS = [
    "مباشر", "مباشرة", "شخصيا", "شخصياً", "التحدث معك", "اتحدث معك", "أتحدث معك", "نحكي معاك",
    "نهدر معاك", "أكلمك", "اكلمك", "الأستاذة", "الاستاذة", "إلهام", "الهام", "بوشريط",
    "مشرف", "المشرف", "مسؤول", "إنسان", "انسان", "تواصل مباشر", "مكالمة",
    "parler directement", "vous parler", "te parler", "en direct", "directement",
    "humain", "personne reelle", "personne réelle", "ilhem", "boucherit", "madame ilhem", "mme ilhem", "madame", "miss ilhem",
    "appeler", "contact direct", "parler a un humain", "parler à un humain",
]


def _is_human_handoff_request(text_body: str) -> bool:
    t = (text_body or "").strip().lower()
    if not t:
        return False
    return any(p in t for p in HUMAN_HANDOFF_PATTERNS)



def _append_chat_history(history: List[Dict[str, str]], role: str, text: str, max_len: int = 6) -> List[Dict[str, str]]:
    h = list(history or [])
    clean = str(text or "").strip()
    if clean:
        h.append({"role": role, "text": clean[:240]})
    return h[-max_len:]



RESOURCE_TYPE_NAMES_I18N: Dict[str, Dict[str, str]] = {
    "00": {"fr": "progressions et cahier du professeur", "en": "yearly progressions and teacher logs", "ar": "التدرجات السنوية ودفتر الأستاذ"},
    "01": {"fr": "plans de séquences et distributions", "en": "sequence maps and distributions", "ar": "المخططات والتوزيعات السنوية"},
    "02": {"fr": "fiches de séances (cours)", "en": "lesson plans", "ar": "مذكرات الدروس"},
    "03": {"fr": "séances TD/TP et remédiation", "en": "remediation and practice worksheets", "ar": "الأعمال الموجهة وحصص المعالجة"},
    "04": {"fr": "devoirs et examens (compositions)", "en": "tests and term exams", "ar": "الفروض والاختبارات الفصلية"},
    "05": {"fr": "flashcards et fiches de vocabulaire", "en": "flashcards and vocabulary sheets", "ar": "بطاقات المفردات (Flashcards)"},
    "06": {"fr": "ressources audio et vidéo", "en": "audio and video resources", "ar": "الوسائط الصوتية والمرئية"},
}


def detect_requested_resource_codes(text_body: str) -> Tuple[List[str], str]:
    """Détecte le type de ressource demandé (examens -> 04, progressions -> 00/01, TD -> 03, flashcards -> 05, sinon cours -> 02)."""
    t = (text_body or "").strip().lower()
    if re.search(r"(ex[ae]?m|eam[ae]n|devoir|compos|contr[oô]le|eval|[ée]val|sujet|test|فرض|فروض|اختبار|اختبارات|تقويم)", t):
        return ["04"], "04"
    if re.search(r"(progression|tadarouj|cahier|log|distribution|تدرج|توزيع|دفتر)", t):
        return ["00", "01"], "00"
    if re.search(r"(td|tp|atelier|rem[ée]diation|int[ée]gration|أعمال موجهة|معالجة|إدماج)", t):
        return ["03"], "03"
    if re.search(r"(flashcard|vocab|carte|بطاقات|مفردات)", t):
        return ["05"], "05"
    return ["02"], "02"


def get_indexed_resource_summary_for_llm(cycle_id: str, matiere_id: str, level_code: str, lang: str = "fr") -> str:
    """Résume les types de ressources réellement disponibles dans l'index Drive pour CE niveau/matière (sans exposer le nombre de fichiers)."""
    if not (cycle_id and matiere_id):
        return ""
    rows = db.query_indexed_files(cycle_id, matiere_id, level_code or "", None, "")
    if not rows:
        return "Aucune ressource encore prête dans l'index pour ce niveau (en cours de mise à jour)."
    codes = sorted({str(r.get("resource_code") or "02") for r in rows})
    labels = [RESOURCE_TYPE_NAMES_I18N.get(c, {}).get(lang, RESOURCE_TYPE_NAMES_I18N.get(c, {}).get("fr", c)) for c in codes if c in RESOURCE_TYPE_NAMES_I18N]
    return "Ressources disponibles dans l'index pour ce niveau : " + ", ".join(dict.fromkeys(labels)) + "."

def _detect_fiche_style_preference(text_body: str) -> Optional[str]:
    """Détecte si l'enseignant (Lycée langues) demande des fiches Adaptées/Intégrées ou Basées sur le Manuel."""
    t = (text_body or "").strip().lower()
    if not t:
        return None
    if re.search(r"(adapt[ée]e?s?|int[ée]gr[ée]e?s?|supports?\s+in[ée]dits?|in[ée]dits?|hors[- ]?manuel|nouveau[x]?\s+texte)", t):
        return "adaptee"
    if re.search(r"(manuel|textbook|livre\s+scolaire|bas[ée]e?s?\s+sur\s+le\s+manuel|manuel[- ]?based)", t):
        return "manuel"
    return None


def _detect_followup_topic(text_body: str) -> Optional[str]:
    """Détecte les questions de suivi fréquentes même avec fautes de frappe (exames, eamens, devoirs, prix, word)."""
    t = (text_body or "").strip().lower()
    if not t:
        return None
    # Examens / devoirs / compositions / contrôles / évaluations (tolérant aux fautes : exames, eamens, exmens...)
    if re.search(r"(ex[ae]?m|eam[ae]n|devoir|compos|contr[oô]le|eval|[ée]val|sujet|test|فرض|فروض|اختبار|اختبارات|تقويم|نماذج)", t):
        return "exams"
    if re.search(r"(prix|tarif|combien|co[uû]t|price|how much|chhal|بكم|شحال|السعر|سعر|ثمن)", t):
        return "price"
    if re.search(r"(n'?aime pas|pas top|pas bon|trop long|trop court|mise en page|canevas|pr[ée]sentation|sur[- ]?mesure|personnalis|autre mod[èe]le|changer le format|format|لا يعجبني|ما عجبنيش|الشكل|النموذج|تخصيص|حسب الطلب)", t) and not re.search(r"(word|docx)", t):
        return "custom_format"
    if re.search(r"(word|docx|modifi|edit|تعديل|وورد|قابل)", t):
        return "format"
    if re.search(r"(td|tp|atelier|rem[ée]diation|exercic|أعمال موجهة|معالجة|تمارين)", t):
        return "td_tp"
    if re.search(r"(flashcard|vocab|audio|vid[ée]o|youtube|بطاقات|فيديو)", t):
        return "multimedia"
    return None


def _build_contextual_followup_reply(topic: str, draft: Dict[str, Any], lang: str = "ar") -> Tuple[str, List[Tuple[str, str]]]:
    mat_id = draft.get("matiere_id", "")
    ann_id = draft.get("annee_id", "")
    cyc_id = draft.get("cycle_id", "cycle_moyen")
    m_lbl = get_subject_label(mat_id, lang) if mat_id else ""
    lvl = ann_id.replace("an_", "").upper() if ann_id else ""
    ctx_name = f"{m_lbl} {lvl}".strip()
    addon_p = Config.ADDON_YEAR_DZD
    standalone_p = Config.ADDON_STANDALONE_DZD
    year_p = get_base_price_for_selection(cyc_id, mat_id or "mat_francais", ann_id or "an_4am", "type_annee")

    if topic == "exams":
        if lang == "fr":
            lead = f"Pour *{ctx_name}*, " if ctx_name else ""
            txt = (
                f"{lead}les devoirs et compositions (T1, T2 et T3 avec corrigés) sont disponibles en option à *+{addon_p} DZD* avec le pack annuel ({year_p} DZD), "
                f"ou séparément à *{standalone_p} DZD*. Souhaitez-vous les inclure ?"
            )
            btns = [("toggle_supp_supp_examens_distrib", f"Ajouter (+{addon_p} DZD)"[:20]), ("act_buy_now", "Commander le pack")]
        elif lang == "en":
            lead = f"For *{ctx_name}*, " if ctx_name else ""
            txt = (
                f"{lead}tests and term exams (T1, T2, T3 with answer keys) can be added for *+{addon_p} DZD* with the full-year pack ({year_p} DZD), "
                f"or ordered separately for *{standalone_p} DZD*. Would you like to include them?"
            )
            btns = [("toggle_supp_supp_examens_distrib", f"Add (+{addon_p} DZD)"[:20]), ("act_buy_now", "Order pack")]
        else:
            lead = f"بالنسبة لـ *{ctx_name}*، " if ctx_name else ""
            txt = (
                f"{lead}الفروض والاختبارات الفصلية (T1-T2-T3 مع التصحيح) متوفرة كإضافة بـ *+{addon_p} دج* مع الحقيبة السنوية ({year_p} دج)، "
                f"أو بشكل مستقل بـ *{standalone_p} دج*. هل تود إضافتها؟"
            )
            btns = [("toggle_supp_supp_examens_distrib", f"إضافة (+{addon_p} دج)"[:20]), ("act_buy_now", "تأكيد الطلب")]
        return txt, btns

    if topic == "price":
        if lang == "fr":
            lead = f"Pour *{ctx_name}*, le " if ctx_name else "Le "
            txt = f"{lead}pack annuel complet est à *{year_p} DZD* (Word .docx modifiables sur votre Google Drive personnel). Les devoirs et examens sont en option (+{addon_p} DZD)."
            btns = [("act_buy_now", f"Commander ({year_p} DZD)"[:20])]
        elif lang == "en":
            lead = f"For *{ctx_name}*, the " if ctx_name else "The "
            txt = f"{lead}full-year pack is *{year_p} DZD* (editable Word .docx in your personal Google Drive folder). Term exams can be added for +{addon_p} DZD."
            btns = [("act_buy_now", f"Order ({year_p} DZD)"[:20])]
        else:
            lead = f"بالنسبة لـ *{ctx_name}*، " if ctx_name else ""
            txt = f"{lead}سعر الحقيبة السنوية الكاملة هو *{year_p} دج* (ملفات Word قابلة للتعديل في مجلد Google Drive خاص بك)، ويمكن إضافة الفروض والاختبارات بـ +{addon_p} دج."
            btns = [("act_buy_now", f"شراء ({year_p} دج)"[:20])]
        return txt, btns

    if topic == "custom_format":
        if lang == "fr":
            lead = f"Pour *{ctx_name}*, " if ctx_name else ""
            txt = (
                f"Je comprends tout à fait. {lead}nous proposons aussi du *sur-mesure* : "
                "vous pouvez nous envoyer le modèle ou le canevas demandé par votre inspecteur (photo ou Word), "
                "et nous adaptons toutes vos fiches à votre format exact. Souhaitez-vous voir un autre échantillon ou en discuter avec Mme Ilhem ?"
            )
            btns = [("act_help_human", "Demander sur-mesure"), ("act_another_sample", "Autre échantillon")]
        elif lang == "en":
            lead = f"For *{ctx_name}*, " if ctx_name else ""
            txt = (
                f"I completely understand. {lead}we also offer *custom formatting*: "
                "send us your preferred template or inspector layout (photo or Word), and we will adapt all your lesson plans to match it. "
                "Would you like another sample or to arrange a custom pack with Mme Ilhem?"
            )
            btns = [("act_help_human", "Request custom pack"), ("act_another_sample", "Another sample")]
        else:
            lead = f"بالنسبة لـ *{ctx_name}*، " if ctx_name else ""
            txt = (
                f"أتفهم ذلك تماماً. {lead}نوفّر أيضاً خدمة *التصميم حسب الطلب (sur-mesure)* : "
                "يمكنك إرسال النموذج المعتمد لديك أو من طرف مفتش المادة، وسنعدّل لك جميع المذكرات وفق نفس القالب. "
                "هل تود رؤية نموذج آخر أم التنسيق مباشرة مع الأستاذة إلهام؟"
            )
            btns = [("act_help_human", "طلب تصميم خاص"), ("act_another_sample", "نموذج آخر")]
        return txt, btns

    if topic == "format":
        if lang == "fr":
            txt = "Toutes les fiches sont livrées en format *Word (.docx)* 100 % modifiable dans votre propre dossier Google Drive (vous pouvez changer votre nom, établissement, date et exercices librement)."
            btns = [("act_buy_now", "Commander")]
        elif lang == "en":
            txt = "All lesson plans are delivered in 100% editable *Word (.docx)* format in your own Google Drive folder so you can customize your name, school, and activities freely."
            btns = [("act_buy_now", "Order")]
        else:
            txt = "جميع المذكرات تُسلّم بصيغة *Word (.docx)* قابلة للتعديل 100% داخل مجلد Google Drive خاص بك لتعديل اسمك ومؤسستك بحرية تامة."
            btns = [("act_buy_now", "تأكيد الطلب")]
        return txt, btns

    if topic == "td_tp":
        if lang == "fr":
            lead = f"Pour *{ctx_name}*, " if ctx_name else ""
            txt = f"{lead}les séances TD/TP, situations d'intégration et fiches de remédiation sont disponibles en option (+{addon_p} DZD avec le pack annuel)."
            btns = [("toggle_supp_supp_td_tp_integration", f"Ajouter (+{addon_p} DZD)"[:20]), ("act_buy_now", "Commander")]
        elif lang == "en":
            lead = f"For *{ctx_name}*, " if ctx_name else ""
            txt = f"{lead}remediation worksheets, integration tasks, and TD/TP sessions are available as an add-on (+{addon_p} DZD with the full-year pack)."
            btns = [("toggle_supp_supp_td_tp_integration", f"Add (+{addon_p} DZD)"[:20]), ("act_buy_now", "Order")]
        else:
            lead = f"بالنسبة لـ *{ctx_name}*، " if ctx_name else ""
            txt = f"{lead}حصص الأعمال الموجهة (TD/TP) ووضعيات الإدماج والمعالجة متوفرة كإضافة (+{addon_p} دج مع الحقيبة السنوية)."
            btns = [("toggle_supp_supp_td_tp_integration", f"إضافة (+{addon_p} دج)"[:20]), ("act_buy_now", "تأكيد الطلب")]
        return txt, btns

    # multimedia / flashcards
    if lang == "fr":
        txt = f"Les flashcards à découper, fiches de vocabulaire et ressources multimédias sont disponibles en option (+{addon_p} DZD avec le pack annuel)."
        btns = [("toggle_supp_supp_videos_pptx", f"Ajouter (+{addon_p} DZD)"[:20]), ("act_buy_now", "Commander")]
    elif lang == "en":
        txt = f"Printable flashcards, vocabulary sheets, and multimedia links are available as an add-on (+{addon_p} DZD with the full-year pack)."
        btns = [("toggle_supp_supp_videos_pptx", f"Add (+{addon_p} DZD)"[:20]), ("act_buy_now", "Order")]
    else:
        txt = f"بطاقات المفردات (Flashcards) والوسائط التعليمية متوفرة كإضافة (+{addon_p} دج مع الحقيبة السنوية)."
        btns = [("toggle_supp_supp_videos_pptx", f"إضافة (+{addon_p} دج)"[:20]), ("act_buy_now", "تأكيد الطلب")]
    return txt, btns


def _resolve_deterministic_action(text_body: str, state: str) -> str:
    """Résout sans latence ni IA les réponses texte ou libellés de boutons (corrige la boucle cycle secondaire)."""
    t = re.sub(r"\s+", " ", (text_body or "").strip().lower())
    if not t:
        return ""
    # 1. Demande explicite de parler directement à Madame Ilhem
    if _is_human_handoff_request(t):
        return "act_help_human"
    if re.search(r"\b(rip|baridimob|ccp|envoyer\s+le\s+rip|envoie\s+le\s+rip|envoit\s+le\s+rip|je\s+commande|je\s+veux\s+payer|how\s+to\s+pay|send\s+rip)\b", t):
        if state in ("PREVIEW_SHOWN", "CART_MENU", "SELECT_SUPPLEMENTS", "ASK_SUBJECT_YEAR"):
            return "act_buy_now"

    # 1b. Boutons de formules / menu envoyés en texte brut
    if any(w in t for w in ("ouvrir le menu", "open menu", "فتح القائمة")):
        return "act_open_menu"
    if any(w in t for w in ("année complète", "annee complete", "full year", "السنة كاملة")):
        return "type_annee"
    if any(w in t for w in ("unité / projet", "unite / projet", "unit / project", "وحدة / مشروع")):
        return "type_unite"
    if any(w in t for w in ("séquence", "sequence", "مقطع محدد")) and state == "SELECT_TYPE":
        return "type_sequence"
    if any(w in t for w in ("acheter", "buy now", "شراء الآن", "شراء الان")) and state == "PREVIEW_SHOWN":
        return "act_buy_now"

    # 2. Correspondance directe sur les cycles (libellé bouton OU texte libre FR/AR/niveau)
    lycee_tokens = ("الطور الثانوي", "الثانوي", "ثانوي", "cycle secondaire", "secondaire", "lycee", "lycée", "1as", "2as", "3as")
    moyen_tokens = ("الطور المتوسط", "المتوسط", "متوسط", "cycle moyen", "moyen", "cem", "1am", "2am", "3am", "4am")
    primaire_tokens = ("الطور الابتدائي", "الابتدائي", "ابتدائي", "cycle primaire", "primaire", "1ap", "2ap", "3ap", "4ap", "5ap")

    if any(tok in t for tok in lycee_tokens):
        return "cycle_lycee"
    if any(tok in t for tok in moyen_tokens):
        return "cycle_moyen"
    if any(tok in t for tok in primaire_tokens):
        return "cycle_primaire"

    # 3. Choix numérotés ou profils primaire quand on est à l'étape correspondante
    if state in ("WELCOME", "SELECT_CYCLE"):
        if t in ("1", "١"):
            return "cycle_primaire"
        if t in ("2", "٢"):
            return "cycle_moyen"
        if t in ("3", "٣"):
            return "cycle_lycee"

    if "أستاذ قسم" in t or "استاذ قسم" in t or "generaliste" in t or "généraliste" in t:
        return "ap_prof_generaliste"
    if "أستاذ متخصص" in t or "استاذ متخصص" in t or "specialiste" in t or "spécialiste" in t:
        return "ap_prof_specialiste"

    # 4. Boutons pôles lycée / moyen envoyés en texte brut
    pole_titles = {
        "pole_lycee_sc": ("علوم وتكنولوجيا", "sciences"),
        "pole_lycee_lit": ("آداب", "فلسفة", "تسيير"),
        "pole_lycee_lang": ("اللغات الأجنبية", "langues"),
        "pole_moyen_fond": ("عربية", "اجتماعيات"),
        "pole_moyen_lang_spe": ("لغات", "إعلام", "بدنية"),
    }
    for pid, toks in pole_titles.items():
        if any(tok in t for tok in toks):
            return pid

    return ""


def _matches_trigger_keywords(text_body: str, keywords: List[str]) -> bool:
    t = (text_body or "").strip().lower()
    if not t:
        return False
    for kw in keywords:
        k = str(kw or "").strip().lower()
        if k and k in t:
            return True
    return False


async def _trigger_human_handoff(phone: str, conv_id: str, state: str, text_body: str, cfg: Dict[str, Any], lang: str = "ar") -> None:
    if _SIM_CAPTURE_VAR.get() is None:
        pause_h = float(cfg.get("human_pause_hours", 24))
        db.mute_phone(phone, hours=pause_h, human_requested=True, note=text_body)
    handoff_msg = {
        "fr": "Votre demande a bien été transmise à *Madame Ilhem BOUCHERIT*. Le bot est mis en pause sur cette conversation afin qu'elle vous réponde personnellement.",
        "en": "Your message has been forwarded directly to *Madame Ilhem BOUCHERIT*. Automated replies are paused so she can answer you personally.",
        "ar": "تم تحويل رسالتك مباشرة إلى *Madame Ilhem BOUCHERIT (الأستاذة إلهام بوشريط)*، وتم إيقاف الرد الآلي مؤقتاً في هذه المحادثة حتى ترد عليك شخصياً في أقرب وقت إن شاء الله.",
    }.get(lang, "تم تحويل رسالتك مباشرة إلى *Madame Ilhem BOUCHERIT*.")
    await wa.send_text(conv_id, handoff_msg)
    if cfg.get("notify_human_requests", True):
        admin_conv = db.get_admin_conversation_id()
        if admin_conv:
            snippet = (text_body or "Bouton contact direct")[:180]
            await wa.send_text(
                admin_conv,
                f"*طلب تواصل مباشر مع Madame Ilhem*\nالرقم: +{phone}\nالمرحلة: `{state}`\nالرسالة: {snippet}",
            )


async def process_zernio_incoming_event(payload: Dict[str, Any]) -> None:
    event_type = payload.get("event") or payload.get("type") or ""
    if event_type and event_type != "message.received":
        return

    data = payload.get("data") if isinstance(payload.get("data"), dict) else payload
    message = data.get("message") if isinstance(data.get("message"), dict) else {}
    conversation = data.get("conversation") if isinstance(data.get("conversation"), dict) else {}
    sender = message.get("sender") if isinstance(message.get("sender"), dict) else data.get("sender", {})
    metadata = message.get("metadata") if isinstance(message.get("metadata"), dict) else {}

    conv_id = str(conversation.get("id") or message.get("conversationId") or data.get("conversationId") or "")
    phone = _normalize_phone(sender.get("phoneNumber") or sender.get("id") or conversation.get("participantId") or "")
    platform_msg_id = str(message.get("platformMessageId") or message.get("id") or "")
    raw_event_id = str(payload.get("id") or payload.get("eventId") or "")

    # Déduplication stricte (platformMessageId prioritaire + eventId)
    dedup_key = platform_msg_id or raw_event_id
    if dedup_key and not db.mark_event_if_new(dedup_key):
        return

    cfg = db.get_panel_config()

    # Auto-pause & commandes rapides (#stop / #bot) sur réponse manuelle (outbound non généré par le bot)
    if message.get("direction") == "outbound" or metadata.get("standby") is True:
        out_txt = str(message.get("text") or "").strip().lower()
        target_phone = _normalize_phone(conversation.get("participantId") or "")
        if target_phone and out_txt in ("#bot", "/bot", "#resume"):
            db.unmute_phone(target_phone)
            return
        if target_phone and out_txt in ("#stop", "/stop", "#pause"):
            db.mute_phone(target_phone, hours=float(cfg.get("human_pause_hours", 24)), note="#stop manuel")
            return
        if (
            message.get("direction") == "outbound"
            and cfg.get("auto_pause_on_manual_reply", True)
            and conv_id
            and not wa.is_recent_bot_outbound(conv_id)
            and target_phone
        ):
            db.mute_phone(target_phone, hours=float(cfg.get("human_pause_hours", 24)), note="Réponse manuelle")
            # Auto-apprentissage passif : capturer la vraie réponse humaine de Mme Ilhem face à la dernière question du prof
            raw_manual_reply = str(message.get("text") or "").strip()
            if len(raw_manual_reply) >= 8:
                prev_sess = db.get_session(target_phone, conv_id)
                last_q = str(prev_sess.get("last_user_text") or "").strip()
                if len(last_q) >= 3:
                    db.save_learning_item({
                        "kind": "manual_pair",
                        "status": "pending",
                        "source": "human_reply_whatsapp",
                        "question": last_q,
                        "ideal_reply": raw_manual_reply,
                        "error_type": "human_takeover",
                        "lang": detect_user_language(last_q, prev_sess.get("lang", "fr")),
                    })
        return

    if not phone or not conv_id:
        return

    text_body = str(message.get("text") or "").strip()
    attachments = message.get("attachments") or []
    clicked_id = _extract_clicked_id(message, metadata, data)

    admin_phone = _normalize_phone(cfg.get("admin_whatsapp") or Config.ADMIN_WHATSAPP)

    # ---------- A. COMMANDES ADMIN ----------
    if phone == admin_phone:
        db.set_admin_conversation_id(conv_id)
        if text_body.lower().startswith("/mode"):
            parts = text_body.lower().split()
            if len(parts) >= 2 and parts[1] in ("auto", "hybrid"):
                db.set_payment_mode(parts[1])
                await wa.send_text(conv_id, f"Mode paiement : *{parts[1].upper()}*")
                return
        if text_body.lower().startswith("/bot"):
            parts = text_body.lower().split()
            if len(parts) >= 2 and parts[1] in ("on", "off"):
                db.save_panel_config({"bot_enabled": parts[1] == "on"})
                await wa.send_text(conv_id, f"Bot : *{parts[1].upper()}*")
                return
        if text_body.lower().startswith(("#stop ", "/stop ", "#pause ")):
            target = _normalize_phone(text_body.split(None, 1)[1])
            if target:
                db.mute_phone(target, hours=float(cfg.get("human_pause_hours", 24)), note="#stop admin")
                await wa.send_text(conv_id, f"Bot mis en pause {cfg.get('human_pause_hours', 24)}h pour *+{target}*.")
                return
        if text_body.lower().startswith(("#bot ", "#resume ")):
            target = _normalize_phone(text_body.split(None, 1)[1])
            if target:
                db.unmute_phone(target)
                await wa.send_text(conv_id, f"▶ Bot réactivé pour *+{target}*.")
                return
        if text_body.lower().startswith(("#bl ", "/bl ")):
            target = _normalize_phone(text_body.split(None, 1)[1])
            if target:
                bl = list(cfg.get("blacklist_phones") or [])
                if target not in bl:
                    bl.append(target)
                db.save_panel_config({"blacklist_phones": bl})
                db.mute_phone(target, hours=8760, note="Blacklist admin")
                await wa.send_text(conv_id, f"*+{target}* ajouté à la Blacklist.")
                return
        if text_body.lower().startswith("/resetindex"):
            res = await asyncio.to_thread(drive_service.index_edugen_v4_folder, "", None, True)
            await wa.send_text(conv_id, f"Index vidé et reconstruit de zéro (`{res['status']}`) — *{res.get('indexed_files', 0)} fichiers*")
            return
        if text_body.lower().startswith("/index"):
            res = await asyncio.to_thread(drive_service.index_fiches_finales_folder)
            await wa.send_text(conv_id, f"Indexation Firestore: `{res['status']}`— *{res.get('indexed_files', 0)} fichiers*")
            return
        if text_body.lower().startswith("/revoke "):
            oid_str = text_body.split(None, 1)[1].strip().lstrip("#")
            if oid_str.isdigit():
                ord_obj = db.get_order(int(oid_str))
                if ord_obj and ord_obj.get("cloned_folder_id"):
                    ok_rev = await asyncio.to_thread(drive_service.revoke_drive_access, ord_obj["cloned_folder_id"], "", ord_obj.get("email", ""))
                    db.update_order_status(int(oid_str), "PAD_REVOKED")
                    await wa.send_text(conv_id, f"Accès Drive commande #{oid_str} ({ord_obj.get('email', '')}) : {'révoqué' if ok_rev else 'échec révocation'}.")
                else:
                    await wa.send_text(conv_id, f"Commande #{oid_str} introuvable ou sans dossier Drive.")
                return
        if text_body.lower().startswith("/relance"):
            due_list = db.get_sessions_due_for_relance(force_all=True)
            for sess, stg in due_list:
                await execute_relance_for_session(sess, stg)
            await wa.send_text(conv_id, f"Relance envoyée à *{len(due_list)}* prospects.")
            return
        if text_body.lower().startswith("/stats"):
            st = db.get_relance_stats()
            await wa.send_text(conv_id, f"*Stats v5.0 (Panel + Firestore)* :\n• Bot actif: *{'OUI'if cfg.get('bot_enabled') else 'NON'}*\n• Mode: `{cfg.get('trigger_mode')}`\n• Relances (30m / 18h): *{st['relance_stage_1_sent']}* / *{st['relance_stage_2_sent']}*\n• Commandes livrées: *{st['orders_delivered']}*\n• Actions SAV IA: *{st['support_actions_completed']}*\n• Fichiers Drive indexés: *{st['indexed_files']}*")
            return
        if clicked_id.startswith("admin_ok_"):
            order_id = int(clicked_id.replace("admin_ok_", ""))
            order = db.get_order(order_id)
            if order:
                db.register_used_receipt(order["receipt_hash"], order["transaction_id"], order_id, order["phone"])
                await trigger_post_payment_flow(order_id)
                await wa.send_text(conv_id, f"الطلب #{order_id} مؤكد وتم تفعيل التسليم.")
            return
        if clicked_id.startswith("admin_ko_"):
            order_id = int(clicked_id.replace("admin_ko_", ""))
            order = db.get_order(order_id)
            if order:
                db.update_order_status(order_id, "REJECTED")
                db.update_session(order["phone"], state="WAIT_RECEIPT")
                if order.get("conversation_id"):
                    await wa.send_text(order["conversation_id"], "تعذر تأكيد الوصل. يرجى إعادة إرساله بوضوح.")
                await wa.send_text(conv_id, f"تم رفض الوصل #{order_id}.")
            return
        return

    # ---------- A2. GARDE-FOUS PANEL (ON/OFF, BLACKLIST, PAUSE HUMAINE, MODE MOTS-CLÉS) ----------
    in_sim = _SIM_CAPTURE_VAR.get() is not None
    if not in_sim and not cfg.get("bot_enabled", True):
        return
    if not in_sim and phone in set(cfg.get("blacklist_phones") or []):
        return

    # Rule 01: Filtre d'exclusion Coexistence (denylist personnelle env + panel_config)
    env_deny = {_normalize_phone(p) for p in (Config.PERSONAL_CONTACT_DENYLIST or "").split(",") if p.strip()}
    cfg_deny = {_normalize_phone(p) for p in (cfg.get("personal_denylist") or cfg.get("blacklist_phones") or []) if str(p).strip()}
    if phone in (env_deny | cfg_deny) and _SIM_CAPTURE_VAR.get() is None:
        return

    session = db.get_session(phone, conv_id)
    now = int(time.time())
    state, draft, cart = session["state"], session["draft_item"], session["cart"]

    # Rule 07: Transcription Whisper en amont pour les notes vocales avant détection de langue & routage
    if attachments and not text_body:
        first_att = attachments[0]
        att_type = str(first_att.get("type") or "").lower()
        att_url = str(first_att.get("url") or "")
        att_name = str(first_att.get("filename") or first_att.get("name") or "").lower()
        is_audio = att_type in ("audio", "voice", "ptt") or att_name.endswith((".ogg", ".opus", ".mp3", ".m4a", ".wav", ".aac"))
        if is_audio and att_url:
            audio_bytes, mime = await wa.download_attachment_bytes(att_url, conv_id, platform_msg_id, 0)
            if audio_bytes:
                transcript = await ai_assistant._transcribe_audio_with_groq(audio_bytes, mime)
                del audio_bytes
                gc.collect()
                if transcript:
                    text_body = transcript.strip()
                    attachments = []

    # Rule 02: Verrouiller la langue sur le dernier message substantiel, PAS sur le CTA français par défaut de Meta
    referral_text = extract_referral_text(payload, data, message, metadata)
    ad_hl_lang = _detect_lang_from_ad_headline(referral_text)
    is_meta_cta = _is_meta_default_cta(text_body)
    if text_body and not is_meta_cta:
        user_lang = detect_user_language(text_body, fallback=ad_hl_lang or session.get("lang", "fr"))
        session["lang"] = user_lang
        db.update_session(phone, conversation_id=conv_id, reset_reminder=False, last_user_text=text_body, lang=user_lang)
    else:
        user_lang = ad_hl_lang or session.get("lang") or (detect_user_language(text_body, fallback="fr") if text_body else "fr")
        if text_body:
            db.update_session(phone, conversation_id=conv_id, reset_reminder=False, last_user_text=text_body, lang=user_lang)

    if int(session.get("muted_until", 0)) > now:
        if text_body.lower() not in {"menu", "القائمة", "/menu"} and clicked_id not in ("act_new_search", "act_open_menu"):
            return
        db.unmute_phone(phone)

    ad_intent = (
        detect_ad_intent(text_body, cfg, referral_text=referral_text)
        if cfg.get("auto_detect_ad_subject", True) and not clicked_id
        else {"matiere_id": None, "cycle_id": None, "annee_id": None, "is_active": False, "source": ""}
    )

    # Pas d'escalade humaine automatique : le bot gère 100% du closing sauf demande explicite du client (act_help_human)
    if not clicked_id and text_body:
        inferred_id = _resolve_deterministic_action(text_body, state)
        if inferred_id == "act_help_human":
            clicked_id = "act_help_human"
        elif inferred_id and not ad_intent.get("matiere_id") and not ad_intent.get("annee_id"):
            clicked_id = inferred_id

    if clicked_id == "act_help_human":
        await _trigger_human_handoff(phone, conv_id, state, text_body, cfg, lang=user_lang)
        return

    # Pay After Delivery -> Livraison Google Drive en LECTURE SEULE révocable (0 escalade humaine)
    if clicked_id == "act_pay_after_delivery":
        active_cart = cart if cart else ([draft] if draft.get("sku") else [])
        saved_email = extract_and_fix_email(str(session.get("email") or "")) or ""
        _, _, tot_dzd = compute_cart_pricing(active_cart, session.get("flash_discount_active", 0)) if active_cart else (0, 0, 0)
        order_id = db.create_order(
            phone, conv_id, saved_email, active_cart, tot_dzd, "PAD_WAIT_EMAIL",
            "", f"pad_{uuid.uuid4().hex[:10]}", f"PAD-{int(time.time())}",
            {"pay_after_delivery": True, "read_only": True},
        )
        if saved_email and active_cart:
            await finalize_pad_readonly_delivery_for_order(order_id, saved_email)
            return
        db.update_session(phone, state="PAD_WAIT_EMAIL", cart=active_cart, draft_item={}, pending_order_id=order_id, conversation_id=conv_id, lang=user_lang)
        pad_msg = {
            "fr": "Parfait. Pour vérifier le pack complet en *lecture seule* sur Google Drive avant de payer, envoyez simplement votre adresse Gmail ici.",
            "en": "Great. To inspect the full pack in *read-only* mode on Google Drive before paying, just send your Gmail address here.",
            "ar": "ممتاز. لمعاينة الحقيبة الكاملة في وضع *القراءة فقط* على Google Drive قبل الدفع، أرسل بريدك Gmail هنا مباشرة.",
        }.get(user_lang)
        await wa.send_text(conv_id, pad_msg)
        return

    # Rule 01: Filtre Coexistence strict — exiger attribution CTWA ou intention pédagogique
    is_greeting = _is_greeting_message(text_body)
    is_in_active_funnel = state not in ("WELCOME",) and (now - int(session.get("last_user_msg_at", 0))) < 48 * 3600
    has_pedagogical_trigger = bool(
        referral_text
        or ad_intent.get("matiere_id")
        or ad_intent.get("annee_id")
        or is_meta_cta
        or _matches_trigger_keywords(text_body, cfg.get("trigger_keywords") or DEFAULT_TRIGGER_KEYWORDS)
    )
    if (
        _SIM_CAPTURE_VAR.get() is None
        and cfg.get("trigger_mode", "keywords_only") == "keywords_only"
        and not is_in_active_funnel
        and not clicked_id
        and not has_pedagogical_trigger
        and not attachments
    ):
        return

    # Routage direct intelligent si une matière ou une année/niveau a été détectée dans la pub / message du prospect
    if (ad_intent.get("matiere_id") or ad_intent.get("annee_id")) and not clicked_id and state not in ("WAIT_RECEIPT", "PAID_WAIT_EMAIL", "SUPPORT_MODE", "WAIT_CUSTOM_TEXT"):
        det_mat = ad_intent.get("matiere_id") or draft.get("matiere_id")
        det_cyc = ad_intent.get("cycle_id") or draft.get("cycle_id")
        det_ann = ad_intent.get("annee_id") or draft.get("annee_id")

        if det_mat and not is_subject_enabled(det_mat, cfg) and cfg.get("restrict_menus_to_active_subjects", True):
            # Règle en dur : ne jamais mentionner nos autres matières
            human_lbl = {"fr": "Parler à Mme Ilhem", "en": "Talk to Mme Ilhem"}.get(user_lang, "التحدث مع إلهام")
            inactive_msg = {
                "fr": f"Bonjour ! Les ressources de *{get_subject_label(det_mat, 'fr')}* ne sont pas encore disponibles en ligne. Souhaitez-vous que je vous mette en relation avec *Mme Ilhem Boucherit* ?",
                "en": f"Hi! *{get_subject_label(det_mat, 'en')}* resources are not available online yet. Would you like me to connect you with *Mme Ilhem Boucherit*?",
                "ar": f"مرحباً! موارد *{get_subject_label(det_mat, 'ar')}* غير متوفرة حالياً عبر الرد الآلي. هل تود التواصل مباشرة مع *الأستاذة إلهام بوشريط*؟",
            }.get(user_lang)
            await wa.send_reply_buttons(conv_id, inactive_msg, [("act_help_human", human_lbl)])
            return

        new_draft = dict(draft)
        if det_mat:
            new_draft["matiere_id"] = det_mat
        if det_cyc:
            new_draft["cycle_id"] = det_cyc
            if det_cyc == "cycle_primaire" and det_mat in PRIMAIRE_SPECIALISTE_MATIERES:
                new_draft["ap_profile"] = "specialiste"
        if det_ann:
            new_draft["annee_id"] = det_ann

        # Si uniquement l'année/niveau est donné (ex: "3AS") -> demander simplement la matière souhaitée
        if not det_mat and det_cyc:
            db.update_session(phone, state="ASK_SUBJECT_YEAR", draft_item=new_draft, conversation_id=conv_id, last_welcome_at=now, lang=user_lang)
            lvl_txt = det_ann.replace("an_", "").upper() if det_ann else get_cycle_label(det_cyc, user_lang)
            ask_mat = {
                "fr": f"Très bien pour *{lvl_txt}*. *Pour quelle matière* souhaitez-vous recevoir votre échantillon gratuit (.docx) ?",
                "en": f"Great, noted *{lvl_txt}*. *Which subject* would you like to receive a free sample (.docx) for?",
                "ar": f"ممتاز، تم تسجيل *{lvl_txt}*. *ما هي المادة* التي ترغب في استلام عينة مجانية (.docx) لها؟",
            }.get(user_lang)
            await wa.send_text(conv_id, ask_mat)
            return

        mat_label = get_subject_label(det_mat, user_lang)
        t_credit = get_teacher_credit_line(det_mat, cfg, annee_id=det_ann or "", lang=user_lang)
        banner_head = {
            "fr": f"*Matière détectée : {mat_label}*",
            "en": f"*Detected subject: {mat_label}*",
            "ar": f"*تم التعرف تلقائياً على مادتك : {mat_label}*",
        }.get(user_lang)
        banner = banner_head + (f"\n{t_credit}" if t_credit else "")

        if det_cyc and det_ann:
            req_codes, main_rc = detect_requested_resource_codes(text_body)
            item_type = "type_standalone_supp" if main_rc == "04" else "type_annee"
            supps = ["supp_examens_distrib"] if main_rc == "04" else []
            sp = _detect_fiche_style_preference(text_body) or ""
            item = build_catalog_item(det_cyc, det_mat, det_ann, item_type, selected_supplements=supps, style_pref=sp)
            item["allowed_resource_codes"] = req_codes
            await send_preview_and_confirm_buttons(phone, conv_id, item, lang=user_lang)
            return
        if det_cyc:
            db.update_session(phone, state="SELECT_ANNEE", draft_item=new_draft, conversation_id=conv_id, last_welcome_at=now, lang=user_lang)
            await send_annee_menu(conv_id, det_cyc, det_mat, ai_prefix=banner, lang=user_lang)
            return
        db.update_session(phone, state="ASK_SUBJECT_YEAR", draft_item=new_draft, conversation_id=conv_id, last_welcome_at=now, lang=user_lang)
        ask_year_txt = {
            "fr": f"{banner}\n\n*Pour quelle année / niveau* souhaitez-vous recevoir votre échantillon gratuit (.docx) ?\n_(Exemples : 3AP, 4AP, 5AP, 1AM à 4AM, 1AS à 3AS)_",
            "en": f"{banner}\n\n*Which grade / year* would you like to receive a free sample (.docx) for?\n_(Examples: 3AP–5AP, 1AM–4AM, 1AS–3AS)_",
            "ar": f"{banner}\n\n*لأي سنة أو مستوى دراسي* ترغب في استلام عينة مجانية (.docx)؟\n_(مثال : 4 ابتدائي، 4 متوسط، 3 ثانوي)_",
        }.get(user_lang)
        await wa.send_text(conv_id, ask_year_txt)
        return

    # ---------- B. PARCOURS ENSEIGNANT & SAV ----------
    if state == "PAD_WAIT_EMAIL" and text_body and not clicked_id:
        extracted_email = extract_and_fix_email(text_body)
        if extracted_email and session.get("pending_order_id"):
            await finalize_pad_readonly_delivery_for_order(session["pending_order_id"], extracted_email)
            return
        bad_mail_msg = {
            "fr": "Merci d'envoyer votre adresse Gmail (ex : `nom@gmail.com`) pour ouvrir l'accès lecture seule sur Google Drive.",
            "en": "Please send your Gmail address (e.g. `name@gmail.com`) to open your read-only Google Drive preview.",
            "ar": "أرسل بريدك Gmail بشكل صحيح (مثال: `nom@gmail.com`) لفتح رابط المعاينة على Google Drive.",
        }.get(user_lang)
        await wa.send_text(conv_id, bad_mail_msg)
        return

    if state == "PAID_WAIT_EMAIL" and text_body and not clicked_id:
        extracted_email = extract_and_fix_email(text_body)
        if extracted_email and session.get("pending_order_id"):
            await finalize_clone_delivery_for_order(session["pending_order_id"], extracted_email)
            return
        bad_mail_msg = {
            "fr": "Merci d'envoyer une adresse email valide (ex : `nom@gmail.com`) pour recevoir votre pack (.zip).",
            "en": "Please send a valid email address (e.g. `name@gmail.com`) to receive your .zip pack.",
            "ar": "أرسل بريدك الإلكتروني بشكل صحيح (مثال: `nom@gmail.com`) لاستلام حقيبتك فوراً.",
        }.get(user_lang, "Merci d'envoyer une adresse email valide (ex : `nom@gmail.com`).")
        await wa.send_text(conv_id, bad_mail_msg)
        return

    if state == "PREVIEW_SHOWN" and text_body and not clicked_id:
        low_ack = re.sub(r"[!.,?؟]+", "", text_body.strip().lower())
        if low_ack in {"merci", "merci beaucoup", "ok", "okay", "d'accord", "daccord", "bien", "super", "parfait", "thanks", "thank you", "شكرا", "بارك الله فيك", "يعطيك الصحة", "مشكور"}:
            ack_msg = {
                "fr": "Avec plaisir ! Est-ce que la mise en page correspond aux attentes de votre Inspecteur ? Je vous envoie le RIP BaridiMob / CCP pour le pack complet ?",
                "en": "You're welcome! Does the layout match your Inspector's expectations? Shall I send our BaridiMob / CCP details for the full pack?",
                "ar": "بكل سرور! هل التصميم يوافق متطلبات مفتشكم؟ هل أرسل لكم رقم BaridiMob / CCP لاستلام الحقيبة الكاملة الآن؟",
            }.get(user_lang)
            ack_btns = {
                "fr": [("act_buy_now", "Oui, envoyer RIP"), ("toggle_supp_supp_examens_distrib", "+Examens (+500 DA)")],
                "en": [("act_buy_now", "Yes, send RIP"), ("toggle_supp_supp_examens_distrib", "+Exams (+500 DA)")],
                "ar": [("act_buy_now", "نعم، أرسل RIP"), ("toggle_supp_supp_examens_distrib", "+اختبارات (+500 دج)")],
            }.get(user_lang)
            await wa.send_reply_buttons(conv_id, ack_msg, ack_btns)
            return

    if clicked_id == "act_open_support" or text_body.lower() in {"sav", "support", "خدمة العملاء", "تعديل", "تعديل الملفات", "الدعم", "مجلدي"}:
        await send_support_menu(phone, conv_id)
        return
    if clicked_id == "sav_resend_link":
        await handle_support_message(phone, conv_id, "أعد إرسال رابط مجلدي")
        return
    if state == "SUPPORT_MODE" and text_body and not clicked_id:
        if text_body.lower() in {"menu", "start", "القائمة", "بداية"}:
            await send_welcome_menu(phone, conv_id)
            return
        await handle_support_message(phone, conv_id, text_body)
        return

    if clicked_id == "act_claim_flash_discount":
        if not cart and draft.get("sku"):
            cart = [draft]
        db.update_session(phone, state="WAIT_RECEIPT", cart=cart, draft_item={}, flash_discount_active=1, conversation_id=conv_id)
        await send_payment_instructions(phone, conv_id, cart, banner=f"*تم تفعيل تخفيض -{Config.RELANCE_FLASH_DISCOUNT_PCT}% بنجاح!*")
        return

    if attachments:
        first_att = attachments[0]
        att_type, att_url = str(first_att.get("type") or "").lower(), str(first_att.get("url") or "")
        if att_type == "audio" and att_url:
            audio_bytes, mime = await wa.download_attachment_bytes(att_url, conv_id, platform_msg_id, 0)
            if audio_bytes:
                ai_res = await ai_assistant.understand_voice_note(audio_bytes, mime, session)
                del audio_bytes
                gc.collect()
                if state == "SUPPORT_MODE":
                    await handle_support_message(phone, conv_id, ai_res.get("reply_ar") or text_body)
                else:
                    await _handle_ai_response_and_route(phone, conv_id, session, ai_res, cfg)
                return
        elif att_url and (att_type in ("image", "document", "file", "pdf") or cart or draft.get("sku")):
            await handle_receipt_submission(phone, conv_id, att_url, platform_msg_id, session, caption_text=text_body)
            return
        elif att_type in ("audio", "voice", "ptt"):
            fallback_voice = {
                "fr": "Je n'ai pas pu transcrire votre message vocal. Pouvez-vous écrire votre matière et votre niveau (ex : Anglais 2AS) ?",
                "en": "I could not transcribe your voice note. Could you type your subject and grade (e.g. English 2AS)?",
                "ar": "تعذر تفريغ الرسالة الصوتية. هل يمكنكم كتابة المادة والمستوى (مثال : إنجليزية 2 ثانوي)؟",
            }.get(user_lang)
            await wa.send_text(conv_id, fallback_voice)
            return

    if state == "WAIT_RECEIPT" and text_body and not clicked_id:
        extracted_email = extract_and_fix_email(text_body)
        if extracted_email:
            db.update_session(phone, email=extracted_email, conversation_id=conv_id)
            await wa.send_text(conv_id, f"تم حفظ بريدك `{extracted_email}`(لوضع المحرر). أرسل الآن صورة أو PDF وصل الدفع لإنشاء مجلدك فوراً ")
            return

    # Ouverture explicite du menu complet OU initiation de conversation (demande matière & année d'abord)
    open_full_menu = clicked_id == "act_open_menu" or text_body.lower() in {"menu", "/menu", "القائمة"}
    restart_cmd = text_body.lower() in {"start", "بداية"} or clicked_id in ("act_new_search", "act_add_more")
    cooldown_sec = float(cfg.get("menu_cooldown_hours", 12)) * 3600
    last_welcome_at = int(session.get("last_welcome_at", 0))
    can_send_welcome = (now - last_welcome_at) >= cooldown_sec

    if open_full_menu:
        await send_welcome_menu(phone, conv_id, lang=user_lang)
        return
    if restart_cmd:
        await send_ask_subject_year_prompt(phone, conv_id, lang=user_lang)
        return
    # Initiation de conversation (salutation ou 1er message générique sans matière/année) -> demander matière & année avant de dérouler le menu
    if is_greeting or (state == "WELCOME" and not clicked_id):
        if can_send_welcome or state == "WELCOME":
            await send_ask_subject_year_prompt(phone, conv_id, lang=user_lang)
        return

    if clicked_id in CYCLES:
        pre_mat = draft.get("matiere_id")
        if pre_mat and pre_mat in SUBJECT_METADATA and clicked_id in (SUBJECT_METADATA[pre_mat].get("cycles") or []) and is_subject_enabled(pre_mat, cfg):
            new_draft = {"cycle_id": clicked_id, "matiere_id": pre_mat}
            if clicked_id == "cycle_primaire" and pre_mat in PRIMAIRE_SPECIALISTE_MATIERES:
                new_draft["ap_profile"] = "specialiste"
            db.update_session(phone, state="SELECT_ANNEE", draft_item=new_draft, conversation_id=conv_id, lang=user_lang)
            await send_annee_menu(conv_id, clicked_id, pre_mat, ai_prefix=f"{get_subject_label(pre_mat, user_lang)} — {get_cycle_label(clicked_id, user_lang)}", lang=user_lang)
            return
        db.update_session(phone, state="SELECT_MATIERE", draft_item={"cycle_id": clicked_id}, conversation_id=conv_id, lang=user_lang)
        await send_matiere_menu(conv_id, clicked_id, lang=user_lang)
        return
    if clicked_id in LYCEE_POLES or clicked_id in MOYEN_POLES:
        await send_pole_matiere_list(conv_id, clicked_id, lang=user_lang)
        return
    if clicked_id == "ap_prof_generaliste":
        db.update_session(phone, state="SELECT_ANNEE", draft_item={"cycle_id": "cycle_primaire", "ap_profile": "generaliste"}, conversation_id=conv_id)
        await send_primaire_generaliste_annee_menu(conv_id)
        return
    if clicked_id == "ap_prof_specialiste":
        db.update_session(phone, state="SELECT_MATIERE", draft_item={"cycle_id": "cycle_primaire", "ap_profile": "specialiste"}, conversation_id=conv_id)
        await send_primaire_specialiste_matiere_menu(conv_id)
        return
    if clicked_id == "ap_gen_all_year":
        await send_preview_and_confirm_buttons(phone, conv_id, build_catalog_item("cycle_primaire", "mat_all_ap", draft.get("annee_id", "an_4ap"), "type_gen_all_matieres_year"))
        return
    if clicked_id == "ap_gen_all_unit":
        item = build_catalog_item("cycle_primaire", "mat_all_ap", draft.get("annee_id", "an_4ap"), "type_gen_all_matieres_unit")
        db.update_session(phone, state="WAIT_CUSTOM_TEXT", draft_item=item, conversation_id=conv_id)
        await send_custom_unit_or_sequence_prompt(conv_id, item)
        return
    if clicked_id == "ap_gen_single_mat":
        lvl = draft.get("annee_id", "an_4ap").replace("an_", "").upper()
        db.update_session(phone, state="SELECT_MATIERE", draft_item=draft, conversation_id=conv_id)
        await send_primaire_generaliste_single_matiere_menu(conv_id, lvl)
        return
    if clicked_id.startswith("mat_"):
        cycle_id = draft.get("cycle_id", "cycle_moyen")
        draft["matiere_id"] = clicked_id
        if draft.get("annee_id"):
            # Matière + année définies -> envoi immédiat de l'échantillon .docx
            item = build_catalog_item(cycle_id, clicked_id, draft["annee_id"], "type_annee")
            await send_preview_and_confirm_buttons(phone, conv_id, item, lang=user_lang)
            return
        db.update_session(phone, state="SELECT_ANNEE", draft_item=draft, conversation_id=conv_id, lang=user_lang)
        await send_annee_menu(conv_id, cycle_id, clicked_id, lang=user_lang)
        return
    if clicked_id.startswith("an_"):
        cycle_id = draft.get("cycle_id", "cycle_moyen")
        draft["annee_id"] = clicked_id
        if cycle_id == "cycle_primaire" and draft.get("ap_profile") == "generaliste" and not draft.get("matiere_id"):
            db.update_session(phone, state="SELECT_AP_GEN_SCOPE", draft_item=draft, conversation_id=conv_id, lang=user_lang)
            await send_primaire_generaliste_scope_menu(conv_id, clicked_id)
            return
        mat_id = draft.get("matiere_id") or "mat_anglais"
        # Matière + année définies -> envoi immédiat de l'échantillon .docx
        item = build_catalog_item(cycle_id, mat_id, clicked_id, "type_annee")
        await send_preview_and_confirm_buttons(phone, conv_id, item, lang=user_lang)
        return
    if clicked_id in FORMULES_LABELS:
        item = build_catalog_item(draft.get("cycle_id", "cycle_moyen"), draft.get("matiere_id", "mat_arabe"), draft.get("annee_id", "an_1am"), clicked_id)
        if item["requires_custom_text"]:
            db.update_session(phone, state="WAIT_CUSTOM_TEXT", draft_item=item, conversation_id=conv_id)
            await send_custom_unit_or_sequence_prompt(conv_id, item)
            return
        if clicked_id == "type_standalone_supp":
            await send_supplements_upsell_menu(phone, conv_id, item)
            return
        await send_preview_and_confirm_buttons(phone, conv_id, item)
        return
    if clicked_id in QUICK_UNITE_BUTTONS or clicked_id in QUICK_SEQUENCE_BUTTONS:
        label = QUICK_UNITE_BUTTONS.get(clicked_id) or QUICK_SEQUENCE_BUTTONS.get(clicked_id) or ""
        await send_preview_and_confirm_buttons(phone, conv_id, build_catalog_item(draft["cycle_id"], draft["matiere_id"], draft["annee_id"], draft["type_id"], draft.get("selected_supplements", []), custom_note=label))
        return
    if state == "WAIT_CUSTOM_TEXT" and text_body and not clicked_id:
        await send_preview_and_confirm_buttons(phone, conv_id, build_catalog_item(draft["cycle_id"], draft["matiere_id"], draft["annee_id"], draft["type_id"], draft.get("selected_supplements", []), custom_note=text_body))
        return

    if clicked_id == "act_another_sample" and draft.get("cycle_id") and draft.get("matiere_id") and draft.get("annee_id"):
        item = build_catalog_item(draft["cycle_id"], draft["matiere_id"], draft["annee_id"], draft.get("type_id") or "type_annee", draft.get("selected_supplements") or [])
        if draft.get("allowed_resource_codes"):
            item["allowed_resource_codes"] = draft["allowed_resource_codes"]
        await send_preview_and_confirm_buttons(phone, conv_id, item, lang=user_lang)
        return
    if clicked_id == "act_edit_supps" and draft.get("sku"):
        await send_supplements_upsell_menu(phone, conv_id, draft)
        return
    if clicked_id.startswith("toggle_supp_"):
        supp_id = clicked_id.replace("toggle_", "")
        cur_supps = list(draft.get("selected_supplements", []))
        if supp_id in cur_supps:
            cur_supps.remove(supp_id)
        elif supp_id in SUPPLEMENTS_CATALOG:
            cur_supps.append(supp_id)
        await send_supplements_upsell_menu(phone, conv_id, build_catalog_item(draft["cycle_id"], draft["matiere_id"], draft["annee_id"], draft["type_id"], cur_supps, draft.get("custom_note", "")))
        return
    if clicked_id == "supp_add_all_3":
        updated = build_catalog_item(draft["cycle_id"], draft["matiere_id"], draft["annee_id"], draft["type_id"], list(SUPPLEMENTS_CATALOG.keys()), draft.get("custom_note", ""))
        await send_payment_instructions(phone, conv_id, cart + [updated])
        return
    if clicked_id == "supp_done_continue":
        if draft.get("type_id") == "type_standalone_supp" and not draft.get("selected_supplements"):
            draft = build_catalog_item(draft["cycle_id"], draft["matiere_id"], draft["annee_id"], "type_standalone_supp", ["supp_examens_distrib"])
        await send_payment_instructions(phone, conv_id, cart + [draft])
        return
    if clicked_id == "act_buy_now":
        if draft.get("sku"):
            cart.append(draft)
        if not cart:
            await send_welcome_menu(phone, conv_id)
            return
        await send_payment_instructions(phone, conv_id, cart)
        return
    if clicked_id == "act_add_cart":
        if draft.get("sku"):
            cart.append(draft)
            db.update_session(phone, state="CART_MENU", draft_item={}, cart=cart, conversation_id=conv_id)
            await send_cart_menu(phone, conv_id, cart)
        else:
            await send_welcome_menu(phone, conv_id)
        return
    if clicked_id == "act_view_cart":
        db.update_session(phone, state="CART_MENU", conversation_id=conv_id)
        await send_cart_menu(phone, conv_id, cart)
        return
    if clicked_id == "act_clear_cart":
        db.update_session(phone, state="WELCOME", draft_item={}, cart=[], flash_discount_active=0, conversation_id=conv_id)
        await send_welcome_menu(phone, conv_id, ai_prefix="تم إفراغ السلة.")
        return
    if clicked_id == "act_checkout":
        if not cart:
            await send_welcome_menu(phone, conv_id)
            return
        await send_payment_instructions(phone, conv_id, cart)
        return

    if text_body and not clicked_id:
        # 1. Enregistrer le message dans l'historique court (5 derniers tours)
        hist = _append_chat_history(draft.get("_chat_history") or [], "user", text_body)
        draft["_chat_history"] = hist
        session["chat_history"] = hist

        # 1b. Demande explicite de version Adaptée/Intégrée vs Basée sur le Manuel
        sp_fu = _detect_fiche_style_preference(text_body)
        if sp_fu and draft.get("matiere_id") and draft.get("annee_id"):
            item_sp = build_catalog_item(
                draft["cycle_id"], draft["matiere_id"], draft["annee_id"],
                draft.get("type_id") or "type_annee",
                selected_supplements=draft.get("selected_supplements") or [],
                custom_note=draft.get("custom_note", ""),
                style_pref=sp_fu,
            )
            lbl_sp = (
                {"fr": "version *Adaptée et Intégrée avec supports inédits*", "en": "*Adapted & Integrated with original texts* version", "ar": "النسخة *المكيّفة والمدمجة بنصوص ودعامات حصرية*"}.get(user_lang)
                if sp_fu == "adaptee" else
                {"fr": "version *Basée sur le Manuel*", "en": "*Textbook / Manuel-based* version", "ar": "النسخة *المعتمدة على الكتاب المدرسي*"}.get(user_lang)
            )
            await send_preview_and_confirm_buttons(phone, conv_id, item_sp, ai_prefix=f"Voici un échantillon ({lbl_sp}) :", lang=user_lang)
            return

        # 2. Questions de suivi contextuelles (exames, eamens, devoirs, compositions, prix, word...) en gardant matière/niveau mémorisés
        f_topic = _detect_followup_topic(text_body)
        if f_topic:
            draft["_fail_count"] = 0
            f_txt, f_btns = _build_contextual_followup_reply(f_topic, draft, lang=user_lang)
            draft["_chat_history"] = _append_chat_history(hist, "assistant", f_txt)
            db.update_session(phone, draft_item=draft, conversation_id=conv_id, lang=user_lang)
            await wa.send_reply_buttons(conv_id, f_txt, f_btns)
            return

        faq_hit = match_instant_faq(text_body, cfg)
        if faq_hit:
            draft["_fail_count"] = 0
            draft["_chat_history"] = _append_chat_history(hist, "assistant", faq_hit)
            db.update_session(phone, draft_item=draft, conversation_id=conv_id, lang=user_lang)
            await wa.send_text(conv_id, faq_hit)
            return

        if not cfg.get("ai_assistant_enabled", True):
            return
        ai_res = await ai_assistant.answer_teacher_question_or_intent(text_body, session)
        if ai_res.get("wants_support"):
            await handle_support_message(phone, conv_id, text_body)
            return
        # Escalade automatique après 2 échecs de compréhension consécutifs (zéro boucle infinie)
        if ai_res.get("provider") == "fallback":
            fails = int(draft.get("_fail_count", 0)) + 1
            draft["_fail_count"] = fails
            db.update_session(phone, draft_item=draft, conversation_id=conv_id, lang=user_lang)
            if fails >= 2:
                db.save_learning_item({
                    "kind": "friction",
                    "status": "pending",
                    "source": "bot_escalation",
                    "question": text_body,
                    "bad_reply": "(2 incompréhensions consécutives)",
                    "ideal_reply": "",
                    "error_type": "unrecognized_intent",
                    "lang": user_lang,
                })
                esc_txt = {
                    "fr": "Je préfère ne pas vous faire perdre de temps. Je peux vous mettre directement en relation avec *Mme Ilhem Boucherit* pour répondre précisément à votre demande.",
                    "en": "Let me save you time — I can connect you directly with *Mme Ilhem Boucherit* to answer your exact question.",
                    "ar": "حتى لا أضيع وقتك، يمكنني ربطك مباشرة مع *الأستاذة إلهام بوشريط* للإجابة بدقة على طلبك.",
                }.get(user_lang)
                esc_btn = {"fr": "Parler à Mme Ilhem", "en": "Talk to Mme Ilhem"}.get(user_lang, "التحدث مع إلهام")
                await wa.send_reply_buttons(conv_id, esc_txt, [("act_help_human", esc_btn)])
                return
        else:
            draft["_fail_count"] = 0
            draft["_chat_history"] = _append_chat_history(hist, "assistant", str(ai_res.get("reply_ar") or ""))
            db.update_session(phone, draft_item=draft, conversation_id=conv_id, lang=user_lang)
        await _handle_ai_response_and_route(phone, conv_id, session, ai_res, cfg)
        return

    # Anti-boucle : si message non reconnu (sticker, réaction...) et menu déjà envoyé récemment, silence !
    if state in ("WELCOME", "SELECT_CYCLE") and (not can_send_welcome or cfg.get("silent_on_off_topic", True)):
        return
    await re_prompt_current_step_buttons(phone, conv_id, session)


async def _handle_ai_response_and_route(
    phone: str, conv_id: str, session: Dict[str, Any], ai_res: Dict[str, Any], cfg: Dict[str, Any]
) -> None:
    user_lang = session.get("lang", "ar")
    ai_reply = strip_emojis_pro(str(ai_res.get("reply_ar") or ""))[:320]
    draft = dict(session.get("draft_item") or {})

    new_cyc = ai_res.get("detected_cycle_id") if ai_res.get("detected_cycle_id") in CYCLES else None
    new_mat = ai_res.get("detected_matiere_id") if ai_res.get("detected_matiere_id") in SUBJECT_METADATA else None
    new_ann = ai_res.get("detected_annee_id") or None
    det_type = ai_res.get("detected_type_id") if ai_res.get("detected_type_id") in FORMULES_LABELS else None

    changed_selection = bool(
        (new_cyc and new_cyc != draft.get("cycle_id"))
        or (new_mat and new_mat != draft.get("matiere_id"))
        or (new_ann and new_ann != draft.get("annee_id"))
        or det_type
    )
    if new_cyc:
        draft["cycle_id"] = new_cyc
    if new_mat:
        draft["matiere_id"] = new_mat
    if new_ann:
        draft["annee_id"] = new_ann

    # Ne déclencher un changement d'écran que si l'IA a détecté une NOUVELLE sélection (matière/niveau/formule)
    if changed_selection and draft.get("cycle_id") and draft.get("matiere_id") and draft.get("annee_id"):
        item = build_catalog_item(draft["cycle_id"], draft["matiere_id"], draft["annee_id"], det_type or "type_annee")
        await send_preview_and_confirm_buttons(phone, conv_id, item, ai_prefix=ai_reply, lang=user_lang)
        return

    # Sinon : réponse conversationnelle naturelle dans la langue de l'utilisateur (AUCUN menu imposé, AUCUN code-switch)
    if ai_reply:
        if draft.get("sku") and draft.get("price_dzd"):
            buy_lbl = {"fr": f"Commander ({draft['price_dzd']} DZD)", "en": f"Order ({draft['price_dzd']} DZD)"}.get(user_lang, f"طلب ({draft['price_dzd']} دج)")
            await wa.send_reply_buttons(conv_id, ai_reply, [("act_buy_now", buy_lbl[:20])])
        else:
            await wa.send_text(conv_id, ai_reply)
        return

    await re_prompt_current_step_buttons(phone, conv_id, session, ai_prefix=ai_reply)


# ==============================================================================
# 11. APPLICATION FASTAPI (CLOUD RUN + CLOUD SCHEDULER)
# ==============================================================================
@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info(f"Démarrage Bot WhatsApp EduGen (db={getattr(db, 'backend_name', 'firestore')}, llm={ai_assistant.get_providers_status()})")
    yield
    await wa.close()
    try:
        await ai_assistant.http.aclose()
    except Exception:
        pass
    if hasattr(db, "close"):
        db.close()


app = FastAPI(title="WhatsApp EduGen Bot v4.6 (Cloud Run + Firestore)", version="5.0.0", lifespan=lifespan)


def verify_zernio_signature(raw_body: bytes, signature_header: Optional[str]) -> bool:
    if not Config.ZERNIO_WEBHOOK_SECRET:
        return True
    if not signature_header:
        return False
    expected = hmac.new(Config.ZERNIO_WEBHOOK_SECRET.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
    received = signature_header.strip().lower().removeprefix("sha256=")
    return hmac.compare_digest(expected, received)


def _verify_cron_secret(header_secret: Optional[str], query_secret: Optional[str]) -> None:
    if not Config.CRON_SECRET:
        return
    provided = header_secret or query_secret or ""
    if not hmac.compare_digest(provided, Config.CRON_SECRET):
        raise HTTPException(status_code=401, detail="CRON_SECRET invalide.")


@app.post("/webhook/zernio")
@app.post("/webhook")
async def receive_zernio_webhook(request: Request, background_tasks: BackgroundTasks):
    raw_body = await request.body()
    if not verify_zernio_signature(raw_body, request.headers.get("X-Zernio-Signature")):
        raise HTTPException(status_code=401, detail="Signature Zernio invalide.")
    try:
        payload = json.loads(raw_body.decode("utf-8"))
    except Exception:
        raise HTTPException(status_code=400, detail="Payload JSON invalide.")

    if Config.USE_BACKGROUND_TASKS:
        background_tasks.add_task(process_zernio_incoming_event, payload)
    else:
        # Sur Cloud Run (scaling à 0 / CPU request-based), on exécute avant le 200 OK
        await process_zernio_incoming_event(payload)
    return JSONResponse(content={"status": "ok"}, status_code=200)


@app.post("/cron/relances")
@app.post("/admin/trigger-relances")
async def trigger_relances_cron(
    x_cron_secret: Optional[str] = Header(None, alias="X-Cron-Secret"),
    secret: Optional[str] = Query(None),
    force: bool = Query(False),
):
    """Appelé toutes les 15 min par Cloud Scheduler (1 job gratuit sur 3)."""
    global LAST_CRON_AT
    _verify_cron_secret(x_cron_secret, secret)
    LAST_CRON_AT = time.time()
    cfg = db.get_panel_config()
    if not force and (not cfg.get("bot_enabled", True) or not cfg.get("relances_enabled", True)):
        return JSONResponse(content={"status": "paused", "relances_sent": 0})
    due_list = db.get_sessions_due_for_relance(force_all=force)
    for sess, stg in due_list:
        await execute_relance_for_session(sess, stg)
    return JSONResponse(content={"status": "ok", "relances_sent": len(due_list)})


@app.post("/admin/index-drive")
async def trigger_drive_indexing(
    x_cron_secret: Optional[str] = Header(None, alias="X-Cron-Secret"),
    secret: Optional[str] = Query(None),
):
    _verify_cron_secret(x_cron_secret, secret)
    return JSONResponse(content=await asyncio.to_thread(drive_service.index_fiches_finales_folder))


@app.get("/ping")
async def lightweight_ping():
    """Endpoint ultra-léger anti-veille Render (0 lecture Firestore)."""
    global LAST_PING_AT
    LAST_PING_AT = time.time()
    return {"status": "pong", "ts": int(LAST_PING_AT), "uptime_sec": int(LAST_PING_AT - SERVER_STARTED_AT)}


@app.get("/health")
async def health_check():
    return {
        "status": "healthy",
        "version": "5.0.0-edugen-engine-sans-api",
        "db_backend": getattr(db, "backend_name", "firestore"),
        "firestore_connected": db.client is not None,
        "zernio_configured": bool(Config.ZERNIO_API_KEY and Config.ZERNIO_ACCOUNT_ID),
        "llm_providers": ai_assistant.get_providers_status(),
        "clone_parent_folder_configured": bool(Config.CLIENT_CLONES_PARENT_FOLDER_ID),
        "stats": db.get_relance_stats() if db.client is not None else {},
    }



# ==============================================================================
# 12. PANEL D'ADMINISTRATION WEB INTÉGRÉ (/admin) — v5.0 COMPLET
# ==============================================================================
def _get_panel_password() -> str:
    return (Config.ADMIN_PANEL_PASSWORD or Config.CRON_SECRET or "edugen-admin").strip()


def _make_panel_cookie_token() -> str:
    pw = _get_panel_password()
    return hmac.new(pw.encode("utf-8"), b"edugen-admin-session-v49", hashlib.sha256).hexdigest()


def _is_panel_authenticated(request: Request, cookie_val: Optional[str]) -> bool:
    expected = _make_panel_cookie_token()
    if cookie_val and hmac.compare_digest(cookie_val, expected):
        return True
    q_token = request.query_params.get("token") or request.headers.get("X-Admin-Password") or ""
    if q_token and hmac.compare_digest(q_token, _get_panel_password()):
        return True
    return False


def _get_github_creds(cfg: Dict[str, Any]) -> Tuple[str, str, str]:
    token = (cfg.get("github_token") or Config.GITHUB_TOKEN or "").strip()
    repo = (cfg.get("github_repo") or Config.GITHUB_REPO or "shems28/moudakirat").strip()
    repo = re.sub(r"^https?://github\.com/", "", repo).strip("/").removesuffix(".git")
    branch = (cfg.get("github_branch") or Config.GITHUB_BRANCH or "main").strip()
    return token, repo, branch


ADMIN_LOGIN_HTML = r"""<!DOCTYPE html>
<html lang="fr"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Panel Bot WhatsApp — Madame Ilhem BOUCHERIT</title>
<style>
  body{font-family:system-ui,-apple-system,sans-serif;background:#0f172a;color:#e2e8f0;display:flex;align-items:center;justify-content:center;min-height:100vh;margin:0;padding:16px}
  .card{background:#1e293b;border:1px solid #334155;border-radius:16px;padding:28px;max-width:380px;width:100%;box-shadow:0 20px 40px rgba(0,0,0,.4)}
  h1{font-size:20px;margin:0 0 6px} p{color:#94a3b8;font-size:13px;margin:0 0 20px}
  input{width:100%;box-sizing:border-box;padding:12px;border-radius:10px;border:1px solid #475569;background:#0f172a;color:#fff;font-size:15px;margin-bottom:14px}
  button{width:100%;padding:12px;border:0;border-radius:10px;background:#10b981;color:#052e16;font-weight:700;font-size:15px;cursor:pointer}
  .err{color:#f87171;font-size:13px;margin-bottom:12px}
</style></head><body>
<form class="card" method="POST" action="/admin/login">
  <h1>Panel EduGen Bot v5.0</h1>
  <p>Madame Ilhem BOUCHERIT — CRM, QC Moudakirats & Déploiement</p>
  __ERR__
  <input type="password" name="password" placeholder="Mot de passe du panel" required autofocus>
  <button type="submit">Se connecter</button>
</form></body></html>"""


ADMIN_DASHBOARD_HTML = r"""<!DOCTYPE html>
<html lang="fr"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Panel Bot WhatsApp v5.0 — Madame Ilhem BOUCHERIT</title>
<style>
  :root{--bg:#0f172a;--card:#1e293b;--border:#334155;--text:#e2e8f0;--muted:#94a3b8;--accent:#10b981;--danger:#ef4444;--warn:#f59e0b;--blue:#3b82f6}
  *{box-sizing:border-box} body{font-family:system-ui,-apple-system,sans-serif;background:var(--bg);color:var(--text);margin:0;padding:16px}
  .wrap{max-width:1120px;margin:0 auto}
  header{display:flex;flex-wrap:wrap;justify-content:space-between;align-items:center;gap:12px;margin-bottom:14px}
  h1{font-size:21px;margin:0} .sub{color:var(--muted);font-size:13px}
  .tabs{display:flex;gap:8px;margin-bottom:16px;flex-wrap:wrap}
  .tab{padding:9px 14px;border-radius:10px;border:1px solid var(--border);background:var(--card);color:var(--text);cursor:pointer;font-weight:600;font-size:13.5px}
  .tab.active{background:var(--accent);color:#052e16;border-color:var(--accent)}
  .panel{display:none} .panel.active{display:block}
  .grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(310px,1fr));gap:16px}
  .card{background:var(--card);border:1px solid var(--border);border-radius:14px;padding:18px;margin-bottom:16px}
  .card h2{font-size:15px;margin:0 0 12px;color:#fff;display:flex;align-items:center;gap:8px;flex-wrap:wrap}
  .alert-box{background:#451a03;border:1px solid #f59e0b;border-radius:12px;padding:14px;margin-bottom:16px}
  label{display:block;font-size:13px;color:#cbd5e1;margin:10px 0 5px}
  input[type=text],input[type=password],input[type=number],select,textarea{width:100%;padding:10px;border-radius:8px;border:1px solid #475569;background:#0f172a;color:#fff;font-size:14px;font-family:inherit}
  textarea{min-height:85px;resize:vertical}
  textarea.code{font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:12.5px;min-height:360px;line-height:1.45}
  .row{display:flex;align-items:center;justify-content:space-between;gap:10px;padding:8px 0;border-bottom:1px solid #263449}
  .row:last-child{border-bottom:0}
  .switch{display:flex;align-items:center;gap:8px;cursor:pointer;font-size:14px}
  .switch input{width:18px;height:18px;accent-color:var(--accent)}
  .btn{padding:9px 14px;border:0;border-radius:10px;font-weight:700;cursor:pointer;font-size:13.5px;text-decoration:none;display:inline-flex;align-items:center;gap:5px}
  .btn-primary{background:var(--accent);color:#052e16}
  .btn-blue{background:var(--blue);color:#fff}
  .btn-sec{background:#334155;color:#fff}
  .btn-warn{background:var(--warn);color:#451a03}
  .btn-danger{background:var(--danger);color:#fff}
  .btn-sm{padding:5px 10px;font-size:12px;border-radius:7px}
  .badge{display:inline-block;padding:3px 9px;border-radius:999px;font-size:12px;font-weight:700}
  .b-on{background:#064e3b;color:#6ee7b7} .b-off{background:#7f1d1d;color:#fca5a5} .b-warn{background:#78350f;color:#fde68a} .b-blue{background:#1e3a8a;color:#93c5fd}
  table{width:100%;border-collapse:collapse;font-size:13px}
  th,td{text-align:left;padding:8px;border-bottom:1px solid #263449;vertical-align:middle}
  th{color:var(--muted);font-weight:600}
  .chat-box{background:#0b141a;border:1px solid #334155;border-radius:12px;padding:14px;min-height:320px;max-height:460px;overflow-y:auto;display:flex;flex-direction:column;gap:10px}
  .msg{max-width:82%;padding:10px 13px;border-radius:12px;font-size:13.5px;white-space:pre-wrap;line-height:1.45}
  .msg.user{align-self:flex-end;background:#005c4b;color:#fff}
  .msg.bot{align-self:flex-start;background:#202c33;color:#e9edef}
  .msg.sys{align-self:center;background:#1e293b;color:#94a3b8;font-size:12px}
  .sim-btns{display:flex;flex-wrap:wrap;gap:6px;margin-top:8px}
  #toast{position:fixed;bottom:18px;right:18px;background:#10b981;color:#052e16;padding:12px 18px;border-radius:10px;font-weight:700;display:none;box-shadow:0 10px 25px rgba(0,0,0,.4);z-index:999}
</style></head><body>
<div class="wrap">
  <header>
    <div>
      <h1>Panel WhatsApp Bot EduGen v5.0</h1>
      <div class="sub">Madame Ilhem BOUCHERIT — <span id="uptime_badge"class="badge b-on">Serveur actif</span></div>
    </div>
    <div style="display:flex;gap:8px;flex-wrap:wrap">
      <button class="btn btn-sec"onclick="indexDrive()">Indexer Drive</button>
      <button class="btn btn-primary"onclick="saveConfig()">Enregistrer</button>
      <a href="/admin/logout" class="btn btn-sec">Déconnexion</a>
    </div>
  </header>

  <!-- FILE PRIORITAIRE "À RAPPELER" -->
  <div id="callback_banner" class="alert-box" style="display:none">
    <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:8px;flex-wrap:wrap;gap:8px">
      <b style="color:#fde68a;font-size:15px">File « À rappeler » — Demandes directes pour Madame Ilhem (<span id="cb_count">0</span>)</b>
      <span style="font-size:12px;color:#fcd34d">Commandes rapides WhatsApp : <code>#stop 0555...</code> · <code>#bot 0555...</code> · <code>#bl 0555...</code></span>
    </div>
    <div id="callback_list"></div>
  </div>

  <div class="tabs">
    <button class="tab active"onclick="showTab('tab_main', this)">Contrôle & CRM</button>
    <button class="tab"onclick="showTab('tab_ads', this); renderAdsSubjects();">Ads & Matières</button>
    <button class="tab"onclick="showTab('tab_teachers', this)">Équipe & FAQ</button>
    <button class="tab"onclick="showTab('tab_index', this); loadIndex();">Index EduGen v4 & QC</button>
    <button class="tab" onclick="showTab('tab_learning', this); loadLearning();">Apprentissage IA</button>
    <button class="tab" onclick="showTab('tab_sim', this)">Simulateur Chat</button>
    <button class="tab"onclick="showTab('tab_code', this)">Push Code & Déploiement</button>
  </div>

  <!-- TAB 1: CONTRÔLE & MINI-CRM -->
  <div id="tab_main" class="panel active">
    <div class="grid">
      <div class="card">
        <h2>Contrôle Global & Anti-Contacts Persos</h2>
        <div class="row">
          <label class="switch"><input type="checkbox" id="bot_enabled"> <b>Bot actif (ON / OFF)</b></label>
          <span id="status_badge" class="badge b-on">ACTIF</span>
        </div>
        <label>Mode de déclenchement</label>
        <select id="trigger_mode">
          <option value="keywords_only">Mots-clés / Pubs uniquement (protège vos contacts)</option>
          <option value="all_except_blacklist">Tous les nouveaux contacts (sauf Blacklist)</option>
        </select>
        <label>Mode paiement</label>
        <select id="payment_mode">
          <option value="auto">AUTO (validation IA + livraison directe)</option>
          <option value="hybrid">HYBRID (validation manuelle admin)</option>
        </select>
        <div class="row"><label class="switch"><input type="checkbox" id="relances_enabled"> Relances automatiques (30 min / 18 h)</label></div>
        <div class="row"><label class="switch"><input type="checkbox" id="silent_on_off_topic"> Silence si message hors-tunnel (anti-boucle)</label></div>
        <div class="row"><label class="switch"><input type="checkbox" id="auto_pause_on_manual_reply"> Auto-pause si je réponds manuellement</label></div>
      </div>

      <div class="card">
        <h2>Notifications & Cooldown Anti-Répétition</h2>
        <div class="row"><label class="switch"><input type="checkbox"id="notify_human_requests">Notifier quand un contact demande Madame Ilhem</label></div>
        <div class="row"><label class="switch"><input type="checkbox"id="notify_ads_prospects">Notifier chaque nouveau prospect Ads (OFF recommandé)</label></div>
        <div class="row"><label class="switch"><input type="checkbox"id="notify_receipt_hybrid">Notifier les reçus à valider (mode HYBRID)</label></div>
        <label>Numéro WhatsApp Admin (pour <code>#stop</code>, <code>#bot</code>, <code>#bl</code>)</label>
        <input type="text" id="admin_whatsapp" placeholder="213556622244">
        <div style="display:grid;grid-template-columns:1fr 1fr;gap:10px">
          <div><label>Cooldown menu (heures)</label><input type="number" id="menu_cooldown_hours" min="0" max="168"></div>
          <div><label>Pause humaine (heures)</label><input type="number" id="human_pause_hours" min="1" max="720"></div>
        </div>
      </div>

      <div class="card">
        <h2>Salutation Personnelle (Madame Ilhem BOUCHERIT)</h2>
        <textarea id="welcome_message" dir="auto" style="min-height:160px"></textarea>
      </div>

      <div class="card">
        <h2>Blacklist & Mots-Clés</h2>
        <label>Blacklist — Un numéro par ligne (ex: 0555123456)</label>
        <textarea id="blacklist_phones" placeholder="0555123456&#10;213661000000"></textarea>
        <label>Mots-clés déclencheurs (séparés par des virgules)</label>
        <textarea id="trigger_keywords" dir="auto"></textarea>
      </div>
    </div>

    <div class="card">
      <h2>
         Mini-CRM Prospects Chauds
        <select id="crm_filter" style="width:auto;margin-left:auto" onchange="renderSessions()">
          <option value="ALL">Tous les contacts</option>
          <option value="HUMAN">À rappeler (Madame Ilhem)</option>
          <option value="PREVIEW_SHOWN">Aperçu PDF vu (Chaud)</option>
          <option value="WAIT_RECEIPT">En attente de reçu (Très chaud)</option>
          <option value="MUTED">En pause</option>
        </select>
        <a href="/admin/api/crm/export.csv"class="btn btn-sec btn-sm">Export CSV</a>
        <button class="btn btn-sec btn-sm"onclick="loadAll()"></button>
      </h2>
      <div style="display:flex;gap:8px;margin-bottom:12px;flex-wrap:wrap">
        <input type="text"id="crm_relance_msg"dir="auto"style="flex:1;min-width:240px"value="مرحباً أستاذ(ة) معك فريق Madame Ilhem BOUCHERIT — حقيبة المذكرات ما زالت جاهزة لك، استفد اليوم من تخفيض -15% لفترة محدودة!">
        <button class="btn btn-warn btn-sm"onclick="sendBulkRelance()">Relancer le filtre affiché</button>
      </div>
      <div style="overflow-x:auto">
        <table>
          <thead><tr><th>Numéro</th><th>Étape</th><th>Dernier message</th><th>Statut</th><th>Actions</th></tr></thead>
          <tbody id="sessions_body"><tr><td colspan="5" style="color:#94a3b8">Chargement...</td></tr></tbody>
        </table>
      </div>
    </div>
  </div>

  <!-- TAB ADS: ACTIVATION MATIÈRES PAR PUB & DÉTECTION AUTO -->
  <div id="tab_ads" class="panel">
    <div class="card">
      <h2>
         Activation des Matières selon vos Campagnes Ads
        <span id="ads_active_badge" class="badge b-on">2 matières actives</span>
        <div style="margin-left:auto;display:flex;gap:6px;flex-wrap:wrap">
          <button class="btn btn-primary btn-sm"onclick="applyAdsPreset('en_fr')">Anglais + Français</button>
          <button class="btn btn-sec btn-sm"onclick="applyAdsPreset('all')">Tout activer</button>
          <button class="btn btn-danger btn-sm"onclick="applyAdsPreset('none')">Tout désactiver</button>
        </div>
      </h2>
      <div class="row">
        <label class="switch"><input type="checkbox"id="restrict_menus_to_active_subjects"><b>Restreindre les menus WhatsApp uniquement aux matières activées ci-dessous</b></label>
      </div>
      <div class="row">
        <label class="switch"><input type="checkbox"id="auto_detect_ad_subject"><b>Détecter automatiquement la matière mentionnée par la pub (texte prospect + métadonnées Meta/Zernio)</b></label>
      </div>
      <div style="margin-top:12px;overflow-x:auto">
        <table>
          <thead><tr><th style="width:70px">Active</th><th>Matière</th><th>Cycles</th><th>Fiches EduGen v4</th><th>Mots-clés détection Pub Ads (AR / FR / EN / Darija)</th></tr></thead>
          <tbody id="ads_subjects_body"></tbody>
        </table>
      </div>
      <div style="margin-top:12px;display:flex;justify-content:flex-end">
        <button class="btn btn-primary"onclick="saveConfig()">Enregistrer les matières Ads actives</button>
      </div>
    </div>

    <div class="card">
      <h2>Testeur de Détection Pub Ads (Temps Réel · 0 token)</h2>
      <div style="display:grid;grid-template-columns:1fr 1fr;gap:10px">
        <div>
          <label>Message du prospect WhatsApp</label>
          <input type="text" id="ads_test_text" dir="auto" value="السلام عليكم، مهتم بمذكرات اللغة الإنجليزية 3 ثانوي" placeholder="Ex: prix fiches français 4am">
        </div>
        <div>
          <label>Texte / Titre de la pub Meta (optionnel, referral CTWA)</label>
          <input type="text" id="ads_test_ref" dir="auto" placeholder="Ex: Pack Complet Anglais 1AS-3AS EduGen">
        </div>
      </div>
      <div style="margin-top:10px;display:flex;gap:8px;align-items:center;flex-wrap:wrap">
        <button class="btn btn-blue btn-sm"onclick="runAdsDetectTest()">Tester la détection</button>
        <div id="ads_test_out" style="font-size:13px;color:#cbd5e1"></div>
      </div>
    </div>
  </div>

  <!-- TAB 2: ÉQUIPE PÉDAGOGIQUE & FAQ INSTANTANÉE -->
  <div id="tab_teachers" class="panel">
    <div class="card">
      <h2>Feature Flags (Effet immédiat, sans redéploiement)</h2>
      <div class="row"><label class="switch"><input type="checkbox"id="show_teacher_credits">Afficher le nom de l'enseignant(e) collaborateur(trice) sur chaque matière / niveau</label></div>
      <div class="row"><label class="switch"><input type="checkbox"id="ai_assistant_enabled">Assistant IA Gemini actif pour questions libres</label></div>
    </div>

    <div class="card">
      <h2>FAQ Instantanée (0 ms · 0 quota Gemini) <button class="btn btn-sec btn-sm"style="margin-left:auto"onclick="addFaqRow()">Ajouter FAQ</button></h2>
      <div style="overflow-x:auto">
        <table>
          <thead><tr><th style="width:28%">Mots-clés (virgules)</th><th>Réponse instantanée</th><th style="width:60px"></th></tr></thead>
          <tbody id="faq_body"></tbody>
        </table>
      </div>
    </div>

    <div class="card">
      <h2>Équipe Pédagogique (5 Femmes Primaire 1AP–5AP · Femmes Langues · Hommes Sciences · Amazigh Berbère)</h2>
      <div style="overflow-x:auto">
        <table>
          <thead><tr><th>Matière / Niveau</th><th>Genre</th><th>Nom (Arabe)</th><th>Nom (Français)</th><th>Spécialité affichée</th></tr></thead>
          <tbody id="teachers_body"></tbody>
        </table>
      </div>
    </div>
  </div>

  <!-- TAB 3: INDEX & QC MOUDAKIRATS ENGINE -->
  <div id="tab_index" class="panel">
    <div id="drive_diag_banner" class="alert-box" style="display:none">
      <b style="color:#fde68a">Index Drive vide (0 fichier)</b>— Activez Google Drive API sur le projet <code>moudakirats</code>puis cliquez sur <b>Indexer Drive</b>.
      <a href="https://console.developers.google.com/apis/api/drive.googleapis.com/overview?project=34712727521"target="_blank"class="btn btn-warn btn-sm"style="margin-left:8px">Activer Drive API</a>
    </div>
    <div class="card">
      <h2>
         Index <code>EduGen_Catalogue_v4</code>— Par Dossier &amp; Par Type de Ressource (QC HR02–HR12)
        <span id="idx_count_badge" class="badge b-blue">0 fiches</span>
        <div style="margin-left:auto;display:flex;gap:6px;flex-wrap:wrap">
          <button class="btn btn-danger btn-sm"onclick="resetAndIndexDrive(true)">Vider &amp; Ré-indexer Ads (de zéro)</button>
          <button class="btn btn-danger btn-sm"onclick="resetAndIndexDrive(false)">Vider &amp; Ré-indexer Tout (de zéro)</button>
          <button class="btn btn-primary btn-sm"onclick="indexDrive(true, false)">Indexer Matières Ads</button>
          <button class="btn btn-sec btn-sm"onclick="indexDrive(false, false)">Indexer Tout</button>
          <button class="btn btn-warn btn-sm"onclick="runBatchQc()">QC Batch (10)</button>
        </div>
      </h2>
      <div style="display:flex;gap:8px;margin-bottom:10px;flex-wrap:wrap;align-items:center">
        <input type="text" id="edugen_v4_folder_id" value="1qM3BjqmeVW-AJTVzoAheDWTnziN2hA3N" placeholder="ID ou lien Drive EduGen_Catalogue_v4" style="width:310px">
        <input type="text" id="idx_search" placeholder="Rechercher fiche, dossier, niveau (ex: 3AS, Sequence 1)..." style="flex:1;min-width:200px" oninput="IDX_PAGE=1;loadIndex()">
        <select id="idx_mat_filter" style="width:auto" onchange="IDX_PAGE=1;loadIndex()">
          <option value="ALL">Toutes matières</option>
        </select>
        <select id="idx_res_filter" style="width:auto" onchange="IDX_PAGE=1;loadIndex()">
          <option value="ALL">Tous types de ressources</option>
          <option value="00">00 - Progressions &amp; Tadarouj</option>
          <option value="01">01 - Plans &amp; Distributions</option>
          <option value="02">02 - Fiches de Séances (3-en-1)</option>
          <option value="03">03 - TD, TP &amp; Remédiation</option>
          <option value="04">04 - Évaluations &amp; Examens</option>
          <option value="05">05 - Flashcards &amp; Vocabulaire</option>
          <option value="06">06 - Multimédia &amp; Vidéos</option>
          <option value="07">07 - Compendiums &amp; Archives</option>
        </select>
        <select id="idx_folder_filter" style="width:auto;max-width:260px" onchange="IDX_PAGE=1;loadIndex()">
          <option value="ALL">Tous les dossiers</option>
        </select>
        <select id="idx_qc_filter" style="width:auto" onchange="IDX_PAGE=1;loadIndex()">
          <option value="ALL">Tous QC</option>
          <option value="PASS">PASS (≥80)</option>
          <option value="WARN">WARN (60-79)</option>
          <option value="FAIL">FAIL (&lt;60)</option>
          <option value="NONE">Non audité</option>
        </select>
      </div>
      <div id="res_type_summary_bar" style="display:flex;gap:6px;flex-wrap:wrap;margin-bottom:8px;font-size:12px"></div>
      <div id="qc_summary_bar" style="display:flex;gap:8px;flex-wrap:wrap;margin-bottom:10px;font-size:12.5px"></div>

      <details style="margin-bottom:12px;background:#0f172a;border:1px solid #334155;border-radius:10px;padding:10px" open>
        <summary style="cursor:pointer;font-weight:700;font-size:13.5px;color:#93c5fd">Répartition par Dossier (<span id="folders_total_count">0</span>dossiers) — cliquer sur un dossier pour filtrer</summary>
        <div style="overflow-x:auto;margin-top:8px;max-height:220px;overflow-y:auto">
          <table>
            <thead><tr><th>Chemin du Dossier (EduGen v4)</th><th>Matière / Niveau</th><th>Types</th><th>Fiches</th></tr></thead>
            <tbody id="folders_summary_body"><tr><td colspan="4" style="color:#94a3b8">Aucun dossier indexé.</td></tr></tbody>
          </table>
        </div>
      </details>

      <div style="overflow-x:auto">
        <table>
          <thead><tr><th>Niveau / Matière</th><th>Dossier &amp; Type de Ressource</th><th>Fichier Drive</th><th>Score QC</th><th>Action</th></tr></thead>
          <tbody id="index_body"><tr><td colspan="5" style="color:#94a3b8">Cliquez sur l'onglet pour charger l'index...</td></tr></tbody>
        </table>
      </div>
      <div style="display:flex;justify-content:space-between;align-items:center;margin-top:10px;gap:8px;flex-wrap:wrap">
        <span id="idx_page_info" style="font-size:12.5px;color:#94a3b8">Page 1 / 1</span>
        <div style="display:flex;gap:6px">
          <button class="btn btn-sec btn-sm"onclick="changeIdxPage(-1)">Précédent</button>
          <button class="btn btn-sec btn-sm"onclick="changeIdxPage(1)">Suivant </button>
        </div>
      </div>
    </div>

    <!-- RESSOURCES PÉDAGOGIQUES (OCR MANUELS, GUIDES DIDACTIQUES, TADAROUJ) -->
    <div class="card">
      <h2>
         Ressources Pédagogiques (<code>ocr_run</code>: Manuels OCR, Guides Didactiques, Tadarouj)
        <span id="res_count_badge" class="badge b-blue">0 ressources</span>
        <button class="btn btn-primary btn-sm"style="margin-left:auto"onclick="indexResources()">Indexer ocr_run (0 API Gemini)</button>
      </h2>
      <div style="display:flex;gap:8px;margin-bottom:10px;flex-wrap:wrap">
        <input type="text" id="ocr_run_folder_id" placeholder="ID dossier Drive ocr_run" style="width:280px">
        <input type="text" id="res_search" placeholder="Filtrer ressource (ex: 1AP, Maths, extraction.json, guide)..." style="flex:1;min-width:200px" oninput="renderResourcesTable()">
        <select id="res_cat_filter" style="width:auto" onchange="renderResourcesTable()">
          <option value="ALL">Toutes catégories</option>
          <option value="OCR_MANUEL">OCR Manuels</option>
          <option value="GUIDE_DIDACTIQUE">Guides Didactiques</option>
          <option value="PROGRESSION_TADAROUJ">Tadarouj / Progressions</option>
          <option value="PROGRAMME_OFFICIEL">Programmes Officiels</option>
          <option value="EVALUATION_EXAMEN">Évaluations / Examens</option>
        </select>
      </div>
      <div style="overflow-x:auto">
        <table>
          <thead><tr><th>Catégorie</th><th>Niveau / Matière</th><th>Fichier & Chemin</th><th>Lien Drive</th></tr></thead>
          <tbody id="res_body"><tr><td colspan="4" style="color:#94a3b8">Cliquez sur « Indexer ocr_run » ou rechargez l'onglet.</td></tr></tbody>
        </table>
      </div>
    </div>

    <!-- OUTILS MOTEUR MOUDAKIRATS SANS-API (BLOOM + CALENDRIER MEN 2026-2027) -->
    <div class="grid">
      <div class="card">
        <h2>Validateur Bloom & Anti-IA (0 token Gemini)</h2>
        <div style="display:flex;gap:8px;margin-bottom:8px">
          <select id="bloom_lang" style="width:120px"><option value="ar">Arabe</option><option value="fr">Français</option><option value="en">English</option></select>
          <button class="btn btn-primary btn-sm"onclick="runBloomCheck()">Vérifier Objectifs</button>
        </div>
        <textarea id="bloom_input" dir="auto" placeholder="Un objectif par ligne (ex: أن يحدد المتعلم الفاعل في الجملة&#10;أن يطبق القاعدة في فقرة)..."></textarea>
        <div id="bloom_out" style="margin-top:8px;font-size:13px;color:#cbd5e1"></div>
      </div>

      <div class="card">
        <h2>Calendrier MEN 2026–2027 & Répartiteur T1/T2/T3</h2>
        <div style="font-size:12.5px;color:#94a3b8;margin-bottom:8px">
          Rentrée : <b>06/09/2026</b> · T1 (13 sem) · T2 (10 sem) · T3 (7 sem)
        </div>
        <textarea id="men_units_input" dir="auto" placeholder="Collez vos unités / projets (1 par ligne) pour les répartir automatiquement sur T1 / T2 / T3..."></textarea>
        <button class="btn btn-sec btn-sm"style="margin-top:8px"onclick="runMenSplit()">Répartir sur T1 / T2 / T3</button>
        <div id="men_out" style="margin-top:8px;font-size:12.5px;color:#cbd5e1"></div>
      </div>
    </div>
  </div>

  <!-- TAB APPRENTISSAGE IA & AUDIT 1800 CONVOS WHATSAPP -->
  <div id="tab_learning" class="panel">
    <div class="grid">
      <div class="card">
        <h2>Extraction 1800 Convos WhatsApp (Zernio Inbox) <span id="lrn_scanned_badge" class="badge b-blue" style="margin-left:auto">0 scannées</span></h2>
        <p style="font-size:13px;color:#94a3b8;margin-top:0">Extrait vos anciennes conversations WhatsApp par lots de 25 depuis Zernio et utilise Groq/OpenRouter pour identifier les erreurs de Meta Business Agent et les meilleures réponses de Mme Ilhem.</p>
        <div style="display:flex;gap:8px;flex-wrap:wrap">
          <button class="btn btn-primary btn-sm" onclick="importZernioBatch(false)">Analyser lot suivant (25 convos)</button>
          <button class="btn btn-sec btn-sm" onclick="importZernioBatch(true)">Recommencer au début</button>
        </div>
        <div id="lrn_import_out" style="margin-top:8px;font-size:12.5px;color:#cbd5e1"></div>
      </div>

      <div class="card">
        <h2>Importer un Export WhatsApp (.txt / JSON)</h2>
        <p style="font-size:13px;color:#94a3b8;margin-top:0">Pour les conversations antérieures à Zernio : importez un fichier .txt exporté de WhatsApp Business ou collez des échanges ratés de Meta Business Agent.</p>
        <textarea id="lrn_export_txt" dir="auto" style="min-height:70px" placeholder="Collez ici un extrait d'anciennes conversations WhatsApp..."></textarea>
        <div style="display:flex;gap:8px;margin-top:8px;flex-wrap:wrap">
          <label class="btn btn-sec btn-sm" style="margin:0;cursor:pointer">Charger .txt/.json <input type="file" style="display:none" onchange="readLearningFile(this)"></label>
          <button class="btn btn-blue btn-sm" onclick="importLearningExport()">Extraire les leçons via IA</button>
        </div>
      </div>
    </div>

    <div class="card">
      <h2>
        Validation des Leçons Apprises (En attente : <span id="lrn_pending_cnt">0</span> · Actives : <span id="lrn_approved_cnt">0</span>)
        <select id="lrn_status_filter" style="width:auto;margin-left:auto" onchange="loadLearning()">
          <option value="pending">En attente de validation</option>
          <option value="approved">Approuvées (Actives dans le bot)</option>
          <option value="ALL">Toutes</option>
        </select>
        <button class="btn btn-sec btn-sm" onclick="loadLearning()">Actualiser</button>
      </h2>
      <div style="overflow-x:auto">
        <table>
          <thead><tr><th>Type / Source</th><th>Question Prof</th><th>Erreur Meta / Bot</th><th>Réponse Idéale (éditable)</th><th>Validation</th></tr></thead>
          <tbody id="lrn_body"><tr><td colspan="5" style="color:#94a3b8">Cliquez sur l'onglet pour charger les leçons...</td></tr></tbody>
        </table>
      </div>
    </div>
  </div>

  <!-- TAB 4: SIMULATEUR DE CHAT INTÉGRÉ -->
  <div id="tab_sim" class="panel">
    <div class="card">
      <h2>
         Simulateur WhatsApp (Test en local · 0 message réel envoyé)
        <label style="font-size:12.5px;font-weight:500;display:flex;align-items:center;gap:6px;margin-left:auto;margin-right:10px;cursor:pointer"><input type="checkbox" id="sim_bypass_payment" checked style="width:auto"> Désactiver le paiement (livraison directe)</label>
        <button class="btn btn-sec btn-sm" onclick="resetSim()">Réinitialiser session</button>
      </h2>
      <div id="sim_chat" class="chat-box">
        <div class="msg sys">Envoyez un message (ex: « مذكرات », « cycle secondaire », « 1ap », « باريدي موب », « parler directement ») pour tester le bot en direct.</div>
      </div>
      <div style="display:flex;gap:8px;margin-top:10px">
        <input type="text" id="sim_input" dir="auto" placeholder="Écrire un message client simulé..." onkeydown="if(event.key==='Enter') sendSim()">
        <button class="btn btn-primary" onclick="sendSim()">Envoyer</button>
      </div>
    </div>
    <div class="card">
      <h2>
        Logs Backend (Drive / ZIP / Email / LLM)
        <input type="text" id="test_email_to" placeholder="Email test (ex: vous@gmail.com)" style="width:220px;margin-left:auto;margin-right:6px">
        <button class="btn btn-blue btn-sm" onclick="testEmailDelivery()">Tester Email</button>
        <button class="btn btn-sec btn-sm" style="margin-left:6px" onclick="loadBackendLogs()">Rafraîchir Logs</button>
      </h2>
      <div id="email_test_out" style="font-size:12.5px;color:#93c5fd;margin-bottom:6px"></div>
      <pre id="backend_logs_pre" style="background:#020617;color:#cbd5e1;padding:10px;border-radius:8px;max-height:260px;overflow:auto;font-size:11.5px;white-space:pre-wrap">Cliquez sur "Rafraîchir Logs" pour voir les logs temps réel...</pre>
    </div>
  </div>

  <!-- TAB 5: PUSH CODE & DÉPLOIEMENT GITHUB -> RENDER -->
  <div id="tab_code" class="panel">
    <div class="grid">
      <div class="card">
        <h2>Connexion GitHub & Render Deploy Hook <span id="gh_tok_badge"class="badge b-warn"style="margin-left:auto">Token non configuré</span></h2>
        <label>Dépôt GitHub (owner/repo)</label>
        <input type="text" id="github_repo" placeholder="shems28/moudakirat">
        <label>Branche</label>
        <input type="text" id="github_branch" placeholder="main">
        <label>GitHub Personal Access Token (scope repo)</label>
        <input type="password" id="github_token" placeholder="ghp_... (masqué après sauvegarde)">
        <label>Render Deploy Hook URL (optionnel)</label>
        <input type="text" id="render_deploy_hook_url" placeholder="https://api.render.com/deploy/srv-...">
        <div style="display:flex;gap:8px;margin-top:12px;flex-wrap:wrap">
          <button class="btn btn-primary"onclick="saveGithubConfig()">Sauvegarder Config GitHub</button>
          <button class="btn btn-blue"onclick="triggerRenderDeploy()">Forcer Redeploy Render</button>
        </div>
      </div>

      <div class="card">
        <h2>Moteur IA Gratuit (GroqCloud -&gt; OpenRouter -&gt; Gemini) <span id="llm_status_badge" class="badge b-blue" style="margin-left:auto">...</span></h2>
        <label>GROQ_API_KEY (Primaire — console.groq.com)</label>
        <input type="password" id="groq_api_key" placeholder="gsk_... (ou variable Render GROQ_API_KEY)">
        <label>Modèle Groq</label>
        <input type="text" id="groq_model" value="llama-3.3-70b-versatile">
        <label>OPENROUTER_API_KEY (Fallback — openrouter.ai)</label>
        <input type="password" id="openrouter_api_key" placeholder="sk-or-v1-... (ou variable Render OPENROUTER_API_KEY)">
        <label>Modèle OpenRouter</label>
        <input type="text" id="openrouter_model" value="openrouter/free">
        <div style="display:flex;gap:8px;margin-top:12px;flex-wrap:wrap">
          <button class="btn btn-primary btn-sm" onclick="saveLlmConfig()">Enregistrer Clés IA</button>
          <button class="btn btn-blue btn-sm" onclick="testLlmChain()">Tester Groq -&gt; OpenRouter</button>
        </div>
        <div id="llm_test_out" style="margin-top:8px;font-size:12.5px;color:#cbd5e1"></div>
      </div>

      <div class="card">
        <h2>Derniers Commits GitHub</h2>
        <button class="btn btn-sec btn-sm"onclick="loadCommits()"style="margin-bottom:10px">Charger l'historique</button>
        <div id="commits_box" style="font-size:13px;color:#94a3b8">Cliquez sur « Charger l'historique » pour voir les commits récents.</div>
      </div>
    </div>

    <div class="card">
      <h2>Éditeur & Push Direct vers GitHub <span id="code_meta"class="badge b-blue"style="margin-left:auto">0 lignes</span></h2>
      <div style="display:flex;gap:8px;flex-wrap:wrap;align-items:end;margin-bottom:10px">
        <div style="flex:1;min-width:200px">
          <label>Fichier cible</label>
          <input type="text" id="code_file_path" value="whatsapp_edugen_bot_zernio.py" list="quick_files">
          <datalist id="quick_files">
            <option value="whatsapp_edugen_bot_zernio.py">
            <option value="requirements.txt">
            <option value="Dockerfile">
          </datalist>
        </div>
        <div style="width:190px">
          <label>Rechercher dans le code</label>
          <input type="text" id="code_find" placeholder="Mot-clé..." onkeydown="if(event.key==='Enter') findInCode()">
        </div>
        <button class="btn btn-sec"onclick="loadCodeFromGithub()">Charger GitHub</button>
        <label class="btn btn-sec"style="margin:0;cursor:pointer">Importer .py <input type="file"id="code_file_upload"style="display:none"onchange="readLocalFile(this)"></label>
      </div>
      <textarea id="code_editor" class="code" oninput="updateCodeMeta()" placeholder="Chargez le fichier depuis GitHub ou importez un fichier .py local..."></textarea>
      <div style="display:flex;gap:10px;margin-top:10px;flex-wrap:wrap;align-items:center">
        <input type="text" id="commit_message" style="flex:1;min-width:220px" placeholder="Message de commit (ex: Update v5.0 via webpanel)">
        <button class="btn btn-sec"onclick="validateCode()">Tester Syntaxe</button>
        <button class="btn btn-primary"onclick="pushCodeToGithub()">Commit & Push (Auto-Deploy Render)</button>
      </div>
    </div>
  </div>
</div>
<div id="toast"></div>

<script>
let CURRENT_TEACHERS = {};
let SUBJECT_LABELS = {};
let SUBJECT_META_MAP = {};
let CURRENT_ENABLED_SUBJECTS = ['mat_anglais', 'mat_francais'];
let CURRENT_AD_KEYWORDS = {};
let INDEX_BY_SUBJECT = {};
let CURRENT_SESSIONS = [];
let CURRENT_FAQS = [];
let INDEX_ITEMS = [];
let SIM_STATE = {state: 'WELCOME', draft_item: {}};

function showTab(id, btn){
  document.querySelectorAll('.panel').forEach(p=>p.classList.remove('active'));
  document.querySelectorAll('.tab').forEach(t=>t.classList.remove('active'));
  document.getElementById(id).classList.add('active');
  btn.classList.add('active');
}

function toast(msg, isErr=false){
  const t=document.getElementById('toast');
  t.textContent=msg; t.style.background=isErr?'#ef4444':'#10b981'; t.style.color=isErr?'#fff':'#052e16';
  t.style.display='block'; setTimeout(()=>t.style.display='none',3500);
}
function updateBadge(){
  const on=document.getElementById('bot_enabled').checked;
  const b=document.getElementById('status_badge');
  b.textContent=on?'ACTIF':'EN PAUSE'; b.className='badge '+(on?'b-on':'b-off');
}
document.getElementById('bot_enabled').addEventListener('change', updateBadge);

function esc(s){ return String(s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/"/g,'&quot;'); }

function renderTeachers(){
  const tbody=document.getElementById('teachers_body');
  tbody.innerHTML=Object.keys(CURRENT_TEACHERS).map(k=>{
    const t=CURRENT_TEACHERS[k]||{};
    const label=SUBJECT_LABELS[k]||k;
    return `<tr data-mat="${k}">
      <td><b>${esc(label)}</b><br><code style="color:#94a3b8;font-size:11px">${k}</code></td>
      <td><select class="t-gender"style="width:72px"><option value="F"${t.gender==='F'?'selected':''}>F</option><option value="M"${t.gender==='M'?'selected':''}>M</option></select></td>
      <td><input type="text" class="t-ar" dir="rtl" value="${esc(t.name_ar)}"></td>
      <td><input type="text" class="t-fr" value="${esc(t.name_fr)}"></td>
      <td><input type="text" class="t-role" dir="rtl" value="${esc(t.role)}"></td>
    </tr>`;
  }).join('');
}

function collectTeachers(){
  const res={};
  document.querySelectorAll('#teachers_body tr').forEach(tr=>{
    res[tr.dataset.mat]={
      gender: tr.querySelector('.t-gender').value,
      name_ar: tr.querySelector('.t-ar').value.trim(),
      name_fr: tr.querySelector('.t-fr').value.trim(),
      role: tr.querySelector('.t-role').value.trim(),
    };
  });
  return res;
}

function renderFaqs(){
  const tbody=document.getElementById('faq_body');
  tbody.innerHTML=CURRENT_FAQS.map((f,i)=>`<tr data-idx="${i}">
    <td><input type="text" class="f-kw" dir="auto" value="${esc(Array.isArray(f.keywords)?f.keywords.join(', '):f.keywords)}"></td>
    <td><textarea class="f-rep" dir="auto" style="min-height:58px">${esc(f.reply)}</textarea></td>
    <td><button class="btn btn-danger btn-sm"onclick="removeFaqRow(${i})"></button></td>
  </tr>`).join('');
}
function addFaqRow(){ CURRENT_FAQS=collectFaqs(); CURRENT_FAQS.push({id:'faq_'+Date.now(), keywords:[], reply:''}); renderFaqs(); }
function removeFaqRow(i){ CURRENT_FAQS=collectFaqs(); CURRENT_FAQS.splice(i,1); renderFaqs(); }
function collectFaqs(){
  const out=[];
  document.querySelectorAll('#faq_body tr').forEach((tr,i)=>{
    const kws=tr.querySelector('.f-kw').value.split(/[,;\n]+/).map(x=>x.trim()).filter(Boolean);
    const rep=tr.querySelector('.f-rep').value.trim();
    if(kws.length && rep) out.push({id:'faq_'+i, keywords:kws, reply:rep});
  });
  return out;
}

function renderCallbacks(){
  const cbs=CURRENT_SESSIONS.filter(s=>s.human_requested);
  const box=document.getElementById('callback_banner');
  document.getElementById('cb_count').textContent=cbs.length;
  if(!cbs.length){ box.style.display='none'; return; }
  box.style.display='block';
  document.getElementById('callback_list').innerHTML=cbs.map(s=>`
    <div class="row" style="border-color:#78350f">
      <div><b>+${esc(s.phone)}</b> <span style="color:#fcd34d;font-size:12px">(${esc(s.state)})</span> — <span dir="auto">${esc((s.last_user_text||'').slice(0,90))}</span></div>
      <div style="display:flex;gap:6px;white-space:nowrap">
        <a href="https://wa.me/${esc(s.phone)}"target="_blank"class="btn btn-primary btn-sm">Ouvrir WhatsApp</a>
        <button class="btn btn-sec btn-sm"onclick="sessionAction('${esc(s.phone)}','unmute')">Traité & Réactiver</button>
      </div>
    </div>`).join('');
}

function getFilteredSessions(){
  const f=document.getElementById('crm_filter').value;
  const now=Math.floor(Date.now()/1000);
  return CURRENT_SESSIONS.filter(s=>{
    if(f==='HUMAN') return !!s.human_requested;
    if(f==='PREVIEW_SHOWN') return s.state==='PREVIEW_SHOWN';
    if(f==='WAIT_RECEIPT') return s.state==='WAIT_RECEIPT';
    if(f==='MUTED') return (s.muted_until||0)>now;
    return true;
  });
}

function renderSessions(){
  const tbody=document.getElementById('sessions_body');
  const rows=getFilteredSessions();
  const now=Math.floor(Date.now()/1000);
  if(!rows.length){ tbody.innerHTML='<tr><td colspan="5" style="color:#94a3b8">Aucun contact dans ce filtre.</td></tr>'; return; }
  tbody.innerHTML=rows.map(s=>{
    const muted=(s.muted_until||0)>now;
    const badge=s.human_requested?'<span class="badge b-warn">Demande Madame Ilhem</span>':(muted?'<span class="badge b-off">En pause</span>':'<span class="badge b-on">Actif</span>');
    return `<tr>
      <td><b>+${esc(s.phone)}</b></td>
      <td><code>${esc(s.state||'WELCOME')}</code></td>
      <td dir="auto">${esc((s.last_user_text||'-').slice(0,80))}</td>
      <td>${badge}</td>
      <td style="white-space:nowrap">
        <a href="https://wa.me/${esc(s.phone)}"target="_blank"class="btn btn-blue btn-sm"></a>
        ${muted
          ? `<button class="btn btn-primary btn-sm"onclick="sessionAction('${esc(s.phone)}','unmute')">▶</button>`
          : `<button class="btn btn-sec btn-sm"onclick="sessionAction('${esc(s.phone)}','mute')"></button>`}
        <button class="btn btn-danger btn-sm"onclick="sessionAction('${esc(s.phone)}','blacklist')"></button>
      </td></tr>`;
  }).join('');
}

async function sendBulkRelance(){
  const rows=getFilteredSessions();
  const msg=document.getElementById('crm_relance_msg').value.trim();
  if(!rows.length || !msg){ toast('Aucun contact ou message vide', true); return; }
  if(!confirm('Envoyer cette relance WhatsApp à '+rows.length+' contact(s) ?')) return;
  const r=await fetch('/admin/api/crm/relance',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({phones:rows.map(x=>x.phone), message:msg})});
  const d=await r.json();
  if(r.ok){ toast('Relance envoyée à '+(d.sent||0)+'contacts'); } else { toast(''+(d.detail||'Erreur'), true); }
}

async function loadAll(){
  let r;
  try{
    r=await fetch('/admin/api/state');
  } catch(e){
    toast('Erreur réseau chargement : '+e.message, true); return;
  }
  if(r.status===401){ window.location.reload(); return; }
  if(!r.ok){
    const txt=await r.text().catch(()=>'');
    toast('Erreur chargement (HTTP '+r.status+') '+txt.slice(0,80), true); return;
  }
  const d=await r.json();
  const c=d.config||{};
  SUBJECT_LABELS=d.subject_labels||{};
  CURRENT_TEACHERS=c.subject_teachers||{};
  CURRENT_FAQS=c.faq_rules||[];
  CURRENT_SESSIONS=d.sessions||[];
  const upMin=Math.floor((d.uptime_sec||0)/60);
  const ub=document.getElementById('uptime_badge');
  const dbTag=d.db_backend==='neon_postgres'?'Neon Postgres · ':(d.firestore_quota_paused?'Cache local (Firestore 429) · ':'Firestore · ');
  ub.textContent=dbTag+upMin+' min · '+(d.stats?.indexed_files||0)+' fiches';
  ub.className='badge '+(d.firestore_quota_paused?'b-warn':'b-on');
  document.getElementById('bot_enabled').checked=!!c.bot_enabled;
  document.getElementById('trigger_mode').value=c.trigger_mode||'keywords_only';
  document.getElementById('payment_mode').value=d.payment_mode||'auto';
  document.getElementById('relances_enabled').checked=!!c.relances_enabled;
  document.getElementById('silent_on_off_topic').checked=!!c.silent_on_off_topic;
  document.getElementById('auto_pause_on_manual_reply').checked=!!c.auto_pause_on_manual_reply;
  document.getElementById('notify_human_requests').checked=!!c.notify_human_requests;
  document.getElementById('notify_ads_prospects').checked=!!c.notify_ads_prospects;
  document.getElementById('notify_receipt_hybrid').checked=!!c.notify_receipt_hybrid;
  document.getElementById('show_teacher_credits').checked=c.show_teacher_credits!==false;
  document.getElementById('ai_assistant_enabled').checked=c.ai_assistant_enabled!==false;
  document.getElementById('admin_whatsapp').value=c.admin_whatsapp||'';
  document.getElementById('menu_cooldown_hours').value=c.menu_cooldown_hours??12;
  document.getElementById('human_pause_hours').value=c.human_pause_hours??24;
  document.getElementById('welcome_message').value=c.welcome_message||'';
  document.getElementById('blacklist_phones').value=(c.blacklist_phones||[]).join('\n');
  document.getElementById('trigger_keywords').value=(c.trigger_keywords||[]).join(', ');
  document.getElementById('github_repo').value=c.github_repo||'shems28/moudakirat';
  document.getElementById('github_branch').value=c.github_branch||'main';
  document.getElementById('render_deploy_hook_url').value=c.render_deploy_hook_url||'';
  const gtb=document.getElementById('gh_tok_badge');
  if(gtb){
    gtb.textContent=c.github_token_configured?'Token GitHub configuré':'Token non configuré';
    gtb.className='badge '+(c.github_token_configured?'b-on':'b-warn');
  }
  document.getElementById('groq_model').value=c.groq_model||'llama-3.3-70b-versatile';
  document.getElementById('openrouter_model').value=c.openrouter_model||'openrouter/free';
  const lp=c.llm_providers||{};
  const lb=document.getElementById('llm_status_badge');
  if(lb){
    const active=[lp.groq?'Groq':null, lp.openrouter?'OpenRouter':null, lp.gemini?'Gemini':null].filter(Boolean);
    lb.textContent=active.length?('Actif : '+active.join(' -> ')):'Aucune clé IA';
    lb.className='badge '+(active.length?'b-on':'b-warn');
  }
  document.getElementById('ocr_run_folder_id').value=c.ocr_run_folder_id||'10wQlbjF3lsZLTQ0vhoy26Wf6PvQe7KwH';
  document.getElementById('edugen_v4_folder_id').value=c.edugen_v4_folder_id||'1qM3BjqmeVW-AJTVzoAheDWTnziN2hA3N';
  SUBJECT_META_MAP=d.subject_meta||{};
  CURRENT_ENABLED_SUBJECTS=Array.isArray(c.enabled_subjects)?c.enabled_subjects:['mat_anglais','mat_francais'];
  CURRENT_AD_KEYWORDS=c.ad_subject_keywords||{};
  INDEX_BY_SUBJECT=d.index_by_subject||{};
  document.getElementById('restrict_menus_to_active_subjects').checked=c.restrict_menus_to_active_subjects!==false;
  document.getElementById('auto_detect_ad_subject').checked=c.auto_detect_ad_subject!==false;
  updateBadge();
  renderAdsSubjects();
  renderTeachers();
  renderFaqs();
  renderCallbacks();
  renderSessions();
}

async function saveLlmConfig(){
  const payload={
    groq_model: document.getElementById('groq_model').value.trim()||'llama-3.3-70b-versatile',
    openrouter_model: document.getElementById('openrouter_model').value.trim()||'openrouter/free',
  };
  const gk=document.getElementById('groq_api_key').value.trim();
  const ok=document.getElementById('openrouter_api_key').value.trim();
  if(gk) payload.groq_api_key=gk;
  if(ok) payload.openrouter_api_key=ok;
  const r=await fetch('/admin/api/config',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(payload)});
  const d=await r.json().catch(()=>({}));
  if(r.ok){
    document.getElementById('groq_api_key').value='';
    document.getElementById('openrouter_api_key').value='';
    const lp=d.config?.llm_providers||{};
    const active=[lp.groq?'Groq':null, lp.openrouter?'OpenRouter':null, lp.gemini?'Gemini':null].filter(Boolean);
    const lb=document.getElementById('llm_status_badge');
    if(lb){ lb.textContent=active.length?('Actif : '+active.join(' -> ')):'Aucune clé IA'; lb.className='badge '+(active.length?'b-on':'b-warn'); }
    toast('Configuration IA Groq / OpenRouter enregistrée.');
  } else { toast('Erreur sauvegarde IA : '+(d.detail||r.status), true); }
}

async function testLlmChain(){
  const out=document.getElementById('llm_test_out');
  out.textContent='Test en cours (Groq -> OpenRouter -> Gemini)...';
  const r=await fetch('/admin/api/llm/test',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({text:'Bonjour, comment recevoir les fiches de français 4AM ?'})});
  const d=await r.json().catch(()=>({}));
  if(r.ok){
    const diagLines=Object.entries(d.diagnostics||{}).map(([k,v])=>{
      const st=v.ok?'OK ('+(v.model||'')+')':(v.configured?('ERREUR: '+(v.error||'')):'Non configuré ('+(v.error||'')+')');
      return '<div>• <b>'+esc(k)+'</b> : <code>'+esc(st)+'</code></div>';
    }).join('');
    out.innerHTML='<b>Fournisseur :</b> <code>'+esc(d.provider)+'</code><br><b>Réponse :</b> '+esc(d.reply)+(diagLines?'<div style="margin-top:6px;font-size:11.5px;color:#94a3b8">'+diagLines+'</div>':'');
  } else { out.textContent='Erreur test LLM'; }
}

async function saveGithubConfig(){
  const payload={
    github_repo: document.getElementById('github_repo').value.trim(),
    github_branch: document.getElementById('github_branch').value.trim()||'main',
    render_deploy_hook_url: document.getElementById('render_deploy_hook_url').value.trim(),
  };
  const ghTok=document.getElementById('github_token').value.trim();
  if(ghTok) payload.github_token=ghTok;
  try{
    const r=await fetch('/admin/api/config',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(payload)});
    if(r.status===401){ window.location.reload(); return; }
    const d=await r.json().catch(()=>({}));
    if(r.ok){
      document.getElementById('github_token').value='';
      const gtb=document.getElementById('gh_tok_badge');
      if(gtb && (ghTok || d.config?.github_token_configured)){
        gtb.textContent='Token GitHub configuré';
        gtb.className='badge b-on';
      }
      toast('Config GitHub / Render enregistrée !');
    } else {
      toast('Erreur sauvegarde GitHub : '+(d.detail||('HTTP '+r.status)), true);
    }
  } catch(e){
    toast('Erreur réseau : '+e.message, true);
  }
}

async function saveConfig(){
  const payload={
    bot_enabled: document.getElementById('bot_enabled').checked,
    trigger_mode: document.getElementById('trigger_mode').value,
    payment_mode: document.getElementById('payment_mode').value,
    relances_enabled: document.getElementById('relances_enabled').checked,
    silent_on_off_topic: document.getElementById('silent_on_off_topic').checked,
    auto_pause_on_manual_reply: document.getElementById('auto_pause_on_manual_reply').checked,
    notify_human_requests: document.getElementById('notify_human_requests').checked,
    notify_ads_prospects: document.getElementById('notify_ads_prospects').checked,
    notify_receipt_hybrid: document.getElementById('notify_receipt_hybrid').checked,
    show_teacher_credits: document.getElementById('show_teacher_credits').checked,
    ai_assistant_enabled: document.getElementById('ai_assistant_enabled').checked,
    admin_whatsapp: document.getElementById('admin_whatsapp').value.trim(),
    menu_cooldown_hours: Number(document.getElementById('menu_cooldown_hours').value||12),
    human_pause_hours: Number(document.getElementById('human_pause_hours').value||24),
    welcome_message: document.getElementById('welcome_message').value,
    blacklist_phones: document.getElementById('blacklist_phones').value.split(/[\n,;]+/).map(x=>x.trim()).filter(Boolean),
    trigger_keywords: document.getElementById('trigger_keywords').value.split(/[,\n]+/).map(x=>x.trim()).filter(Boolean),
    subject_teachers: collectTeachers(),
    faq_rules: collectFaqs(),
    github_repo: document.getElementById('github_repo').value.trim(),
    github_branch: document.getElementById('github_branch').value.trim()||'main',
    render_deploy_hook_url: document.getElementById('render_deploy_hook_url').value.trim(),
    ocr_run_folder_id: document.getElementById('ocr_run_folder_id').value.trim(),
    edugen_v4_folder_id: document.getElementById('edugen_v4_folder_id').value.trim()||'1qM3BjqmeVW-AJTVzoAheDWTnziN2hA3N',
    enabled_subjects: collectEnabledSubjects(),
    restrict_menus_to_active_subjects: document.getElementById('restrict_menus_to_active_subjects').checked,
    auto_detect_ad_subject: document.getElementById('auto_detect_ad_subject').checked,
    ad_subject_keywords: collectAdKeywords(),
  };
  const ghTok=document.getElementById('github_token').value.trim();
  if(ghTok) payload.github_token=ghTok;
  const r=await fetch('/admin/api/config',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(payload)});
  if(r.ok){ document.getElementById('github_token').value=''; toast('Réglages enregistrés en direct !'); loadAll(); } else { toast('Erreur sauvegarde', true); }
}

async function sessionAction(phone, action){
  const r=await fetch('/admin/api/session-action',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({phone,action})});
  if(r.ok){ toast('Action appliquée sur +'+phone); loadAll(); } else { toast('Erreur', true); }
}

function renderAdsSubjects(){
  const tbody=document.getElementById('ads_subjects_body');
  if(!tbody) return;
  const keys=Object.keys(SUBJECT_META_MAP).filter(k=>k!=='mat_all_ap');
  const enSet=new Set(CURRENT_ENABLED_SUBJECTS||[]);
  document.getElementById('ads_active_badge').textContent=enSet.size+' matière(s) active(s)';
  tbody.innerHTML=keys.map(mid=>{
    const m=SUBJECT_META_MAP[mid]||{};
    const checked=enSet.has(mid);
    const kws=(CURRENT_AD_KEYWORDS[mid]||[]).join(', ');
    const cnt=INDEX_BY_SUBJECT[mid]||0;
    const cycles=(m.cycles||[]).map(c=>c.replace('cycle_','').toUpperCase()).join(' · ');
    return `<tr data-mid="${mid}" style="${checked?'background:rgba(16,185,129,0.08)':''}">
      <td><input type="checkbox" class="ads-chk" ${checked?'checked':''} onchange="updateAdsBadgeCount()"></td>
      <td><b>${esc(m.title||mid)}</b> ${checked?'<span class="badge b-on">PUB ACTIVE</span>':''}<br><code style="color:#94a3b8;font-size:11px">${mid}</code></td>
      <td style="font-size:12px;color:#94a3b8">${esc(cycles)}</td>
      <td><span class="badge b-blue">${cnt} fiches</span></td>
      <td><input type="text" class="ads-kws" dir="auto" value="${esc(kws)}" placeholder="Mots-clés séparés par virgules..."></td>
    </tr>`;
  }).join('');
}
function updateAdsBadgeCount(){
  const n=collectEnabledSubjects().length;
  document.getElementById('ads_active_badge').textContent=n+' matière(s) active(s)';
}
function collectEnabledSubjects(){
  const out=[];
  document.querySelectorAll('#ads_subjects_body tr').forEach(tr=>{
    if(tr.querySelector('.ads-chk')?.checked) out.push(tr.dataset.mid);
  });
  return out;
}
function collectAdKeywords(){
  const out={};
  document.querySelectorAll('#ads_subjects_body tr').forEach(tr=>{
    const raw=tr.querySelector('.ads-kws')?.value||'';
    out[tr.dataset.mid]=raw.split(/[,;\n]+/).map(x=>x.trim()).filter(Boolean);
  });
  return out;
}
function applyAdsPreset(mode){
  if(mode==='en_fr') CURRENT_ENABLED_SUBJECTS=['mat_anglais','mat_francais'];
  else if(mode==='all') CURRENT_ENABLED_SUBJECTS=Object.keys(SUBJECT_META_MAP).filter(k=>k!=='mat_all_ap');
  else CURRENT_ENABLED_SUBJECTS=[];
  renderAdsSubjects();
  toast('Preset appliqué — cliquez sur « Enregistrer » pour activer en direct');
}
async function runAdsDetectTest(){
  const text=document.getElementById('ads_test_text').value.trim();
  const referral_text=document.getElementById('ads_test_ref').value.trim();
  const r=await fetch('/admin/api/ads/detect-test',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({text, referral_text})});
  const d=await r.json();
  const out=document.getElementById('ads_test_out');
  if(!r.ok){ out.textContent='Erreur test'; return; }
  const statusBadge=d.matiere_id?(d.is_active?'<span class="badge b-on">PUB ACTIVE</span>':'<span class="badge b-off">MATIÈRE INACTIVE</span>'):'<span class="badge b-warn">Aucune matière détectée</span>';
  out.innerHTML=`${statusBadge} · Matière: <b>${esc(d.matiere_label||d.matiere_id||'-')}</b> · Cycle: <code>${esc(d.cycle_id||'-')}</code> · Niveau: <code>${esc(d.annee_id||'-')}</code> · Mot-clé: <code>${esc(d.matched_keyword||'-')}</code> (${esc(d.source||'-')})`;
}

async function resetAndIndexDrive(onlyActive=true){
  const label=onlyActive?'les matières Ads actives (Anglais + Français)':'tout le dossier EduGen_Catalogue_v4';
  if(!confirm('Supprimer TOUTES les anciennes fiches de l\'index Firestore (et caches d\'aperçus) puis ré-indexer '+label+'de zéro ?')) return;
  await indexDrive(onlyActive, true);
}

async function indexDrive(onlyActive=false, resetIndex=false){
  const folder_id=document.getElementById('edugen_v4_folder_id')?.value.trim()||'1qM3BjqmeVW-AJTVzoAheDWTnziN2hA3N';
  toast(resetIndex?'Suppression ancien index & ré-indexation de zéro...':(onlyActive?'Indexation EduGen v4 (matières Ads actives)...':'Indexation complète EduGen_Catalogue_v4...'));
  try{
    const r=await fetch('/admin/api/index-drive',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({folder_id, only_active_subjects: !!onlyActive, reset_index: !!resetIndex})});
    const d=await r.json().catch(()=>({}));
    if(r.ok && d.status==='ok'){
      const diag=document.getElementById('drive_diag_banner');
      const is429=(d.firestore_sync||'').includes('429');
      if(diag){
        if(is429){
          diag.style.display='block';
          diag.innerHTML='<b style="color:#fde68a">Index actif en cache local ('+(d.indexed_files||0)+'fiches)</b>— Quota journalier Firestore (429) atteint aujourd\'hui ; le bot fonctionne normalement via le cache serveur et se resynchronisera après réinitialisation du quota (09h00 heure d\'Algérie).';
        } else {
          diag.style.display='none';
        }
      }
      toast((resetIndex?'Index vidé + ':'')+'EduGen v4 indexé : '+(d.indexed_files||0)+'fiches ('+(is429?'cache local, Firestore 429':'Firestore OK')+')');
      loadAll(); loadIndex();
    } else {
      const errMsg=d.error||d.detail||('HTTP '+r.status);
      toast(''+errMsg, true);
      const diag=document.getElementById('drive_diag_banner');
      if(diag){
        diag.style.display='block';
        diag.innerHTML='<b style="color:#fca5a5">Erreur indexation Drive :</b>'+esc(errMsg);
      }
    }
  } catch(e){
    toast('Erreur réseau : '+e.message, true);
  }
}

/* --- INDEX EDUGEN v4 & QC MOUDAKIRATS --- */
let RES_ITEMS = [];
let IDX_PAGE = 1;
let IDX_TOTAL_PAGES = 1;
function changeIdxPage(delta){
  const np=Math.max(1, Math.min(IDX_TOTAL_PAGES, IDX_PAGE+delta));
  if(np!==IDX_PAGE){ IDX_PAGE=np; loadIndex(); }
}
function filterByFolder(fp){
  const sel=document.getElementById('idx_folder_filter');
  sel.value=fp; IDX_PAGE=1; loadIndex();
}
function filterByResCode(rc){
  const sel=document.getElementById('idx_res_filter');
  sel.value=(sel.value===rc?'ALL':rc); IDX_PAGE=1; loadIndex();
}
async function loadIndex(){
  loadResources();
  const q=encodeURIComponent(document.getElementById('idx_search').value||'');
  const qf=encodeURIComponent(document.getElementById('idx_qc_filter').value||'ALL');
  const mf=encodeURIComponent(document.getElementById('idx_mat_filter')?.value||'ALL');
  const rf=encodeURIComponent(document.getElementById('idx_res_filter')?.value||'ALL');
  const ff=encodeURIComponent(document.getElementById('idx_folder_filter')?.value||'ALL');
  const r=await fetch('/admin/api/index/list?page='+IDX_PAGE+'&page_size=50&q='+q+'&qc_status='+qf+'&matiere_id='+mf+'&resource_code='+rf+'&folder_path='+ff);
  if(!r.ok) return;
  const d=await r.json();
  INDEX_ITEMS=d.files||[];
  IDX_PAGE=d.page||1;
  IDX_TOTAL_PAGES=d.total_pages||1;
  const sm=d.summary||{total:0,PASS:0,WARN:0,FAIL:0,NONE:0};
  document.getElementById('idx_count_badge').textContent=(sm.total||0)+' fiches';
  document.getElementById('drive_diag_banner').style.display=(sm.total||0)===0?'block':'none';

  // Peupler les listes déroulantes Matières et Dossiers sans perdre la sélection
  const matSel=document.getElementById('idx_mat_filter');
  const curMat=matSel.value;
  const bySubj=d.by_subject||{};
  matSel.innerHTML='<option value="ALL">Toutes matières</option>'+Object.keys(bySubj).sort().map(k=>`<option value="${esc(k)}">${esc(SUBJECT_LABELS[k]||k)} (${bySubj[k]})</option>`).join('');
  if([...matSel.options].some(o=>o.value===curMat)) matSel.value=curMat;

  const fldSel=document.getElementById('idx_folder_filter');
  const curFld=fldSel.value;
  const folders=d.by_folder||[];
  fldSel.innerHTML='<option value="ALL">Tous les dossiers ('+folders.length+')</option>'+folders.map(f=>`<option value="${esc(f.folder_path)}">${esc(f.folder_path)} (${f.count})</option>`).join('');
  if([...fldSel.options].some(o=>o.value===curFld)) fldSel.value=curFld;

  // Barre par type de ressource (cliquable)
  const byRes=d.by_resource_type||{};
  const resLabels=d.resource_labels||{};
  document.getElementById('res_type_summary_bar').innerHTML=Object.keys(byRes).sort().map(rc=>
    `<button class="btn btn-sec btn-sm" style="padding:3px 9px;font-size:11.5px;${rf===rc?'background:#10b981;color:#052e16':''}" onclick="filterByResCode('${esc(rc)}')">${esc(resLabels[rc]||rc)}: <b>${byRes[rc]}</b></button>`
  ).join('');

  // Tableau synthétique par dossier
  document.getElementById('folders_total_count').textContent=folders.length;
  const ftb=document.getElementById('folders_summary_body');
  ftb.innerHTML=folders.length?folders.map(f=>{
    const rchips=Object.entries(f.by_resource||{}).map(([rc,n])=>`<span class="badge b-blue">${esc(rc)}:${n}</span>`).join(' ');
    return `<tr style="cursor:pointer" onclick="filterByFolder('${esc(f.folder_path).replace(/'/g,"\\'")}')">
      <td><b>${esc(f.folder_path)}</b></td>
      <td>${esc(SUBJECT_LABELS[f.matiere_id]||f.matiere_id)} · <code>${esc(f.level_code||'-')}</code></td>
      <td>${rchips}</td>
      <td><b>${f.count}</b></td>
    </tr>`;
  }).join(''):'<tr><td colspan="4" style="color:#94a3b8">Aucun dossier indexé. Cliquez sur « Indexer Matières Ads Actives » ou « Indexer Tout EduGen v4 ».</td></tr>';

  document.getElementById('qc_summary_bar').innerHTML=
    `<span class="badge b-on">PASS: ${sm.PASS||0}</span>`+
    `<span class="badge b-warn">WARN: ${sm.WARN||0}</span>`+
    `<span class="badge b-off">FAIL: ${sm.FAIL||0}</span>`+
    `<span class="badge b-blue">Non audité: ${sm.NONE||0}</span>`;
  document.getElementById('idx_page_info').textContent='Page '+IDX_PAGE+' / '+IDX_TOTAL_PAGES+' ('+(d.count||0)+' résultats)';
  renderIndexTable();
}

function renderIndexTable(){
  const rows=INDEX_ITEMS;
  const tbody=document.getElementById('index_body');
  if(!rows.length){ tbody.innerHTML='<tr><td colspan="5" style="color:#94a3b8">Aucune fiche correspondante.</td></tr>'; return; }
  tbody.innerHTML=rows.map(f=>{
    const qc=f.qc;
    const badge=!qc?'<span class="badge b-blue">Non audité</span>':(qc.status==='PASS'?`<span class="badge b-on">${qc.score}/100</span>`:(qc.status==='WARN'?`<span class="badge b-warn">${qc.score}/100</span>`:`<span class="badge b-off">${qc.score}/100</span>`));
    const resLabel=f.resource_type_label||f.resource_code||'02';
    const fpath=f.folder_path||[f.macro_unit,f.micro_seq].filter(Boolean).join(' / ')||'-';
    const openLink=f.web_view_link?`<a href="${esc(f.web_view_link)}" target="_blank" style="color:#93c5fd;text-decoration:none">${esc(f.file_name)}</a>`:esc(f.file_name);
    return `<tr>
      <td><b>${esc(f.level_code||'-')}</b><br><span style="color:#94a3b8;font-size:11px">${esc(SUBJECT_LABELS[f.matiere_id]||f.matiere_id)}</span></td>
      <td><span class="badge b-blue">${esc(resLabel)}</span><br><span style="color:#94a3b8;font-size:11px">${esc(fpath)}</span></td>
      <td>${openLink}</td>
      <td>${badge}</td>
      <td style="white-space:nowrap"><button class="btn btn-sec btn-sm"onclick="runSingleQc('${esc(f.file_id)}','${esc(f.file_name)}')">QC</button><a href="/admin/api/index/repair?file_id=${encodeURIComponent(f.file_id)}&file_name=${encodeURIComponent(f.file_name)}"class="btn btn-primary btn-sm"title="Réparer HR03/HR10 sans IA et télécharger">Fix DOCX</a></td>
    </tr>`;
  }).join('');
}

async function runSingleQc(file_id, file_name){
  toast('Audit QC Moudakirats en cours...');
  const r=await fetch('/admin/api/index/qc',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({items:[{file_id, file_name}]})});
  const d=await r.json();
  if(r.ok && d.results && d.results[0]){
    const res=d.results[0];
    toast('QC '+res.status+' ('+res.score+'/100)');
    loadIndex();
  } else { toast(''+(d.detail||'Erreur QC'), true); }
}

async function runBatchQc(){
  const targets=INDEX_ITEMS.filter(f=>!f.qc).slice(0,10);
  const pick=targets.length?targets:INDEX_ITEMS.slice(0,10);
  if(!pick.length){ toast('Aucune fiche indexée à auditer', true); return; }
  toast('Audit QC Batch sur '+pick.length+'fiches...');
  const r=await fetch('/admin/api/index/qc',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({items:pick.map(x=>({file_id:x.file_id, file_name:x.file_name}))})});
  const d=await r.json();
  if(r.ok){ toast('QC terminé sur '+(d.results||[]).length+'fiches'); loadIndex(); } else { toast(''+(d.detail||'Erreur QC Batch'), true); }
}


/* --- AUTO-APPRENTISSAGE & EXTRACTION 1800 CONVOS --- */
async function loadLearning(){
  const st=document.getElementById('lrn_status_filter')?.value||'pending';
  const r=await fetch('/admin/api/learning/list?status='+encodeURIComponent(st));
  if(!r.ok) return;
  const d=await r.json();
  const c=d.counts||{};
  document.getElementById('lrn_pending_cnt').textContent=c.pending||0;
  document.getElementById('lrn_approved_cnt').textContent=c.approved||0;
  document.getElementById('lrn_scanned_badge').textContent=(c.zernio_scanned||0)+' convos scannées';
  const rows=d.items||[];
  const tbody=document.getElementById('lrn_body');
  if(!rows.length){ tbody.innerHTML='<tr><td colspan="5" style="color:#94a3b8">Aucune leçon dans ce filtre. Lancez un lot Zernio ou importez un export WhatsApp.</td></tr>'; return; }
  tbody.innerHTML=rows.map(it=>`<tr data-lid="${esc(it.id)}">
    <td><span class="badge ${it.status==='approved'?'b-on':(it.status==='rejected'?'b-off':'b-warn')}">${esc(it.kind)}</span><br><span style="font-size:11px;color:#94a3b8">${esc(it.error_type||it.source)}</span></td>
    <td dir="auto">${esc(it.question)}</td>
    <td dir="auto" style="color:#fca5a5;font-size:12px">${esc(it.bad_reply||'-')}</td>
    <td><textarea class="lrn-ideal" dir="auto" style="min-height:58px">${esc(it.ideal_reply||'')}</textarea></td>
    <td style="white-space:nowrap">
      ${it.status!=='approved'?`<button class="btn btn-primary btn-sm" onclick="learningAction('${esc(it.id)}','approve',this)">Approuver</button> `:''}
      ${it.status!=='rejected'?`<button class="btn btn-danger btn-sm" onclick="learningAction('${esc(it.id)}','reject',this)">Rejeter</button>`:''}
    </td>
  </tr>`).join('');
}
async function learningAction(id, action, btn){
  const tr=btn.closest('tr');
  const ideal=tr?.querySelector('.lrn-ideal')?.value||'';
  const r=await fetch('/admin/api/learning/action',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({id, action, ideal_reply: ideal})});
  if(r.ok){ toast(action==='approve'?'Leçon approuvée et activée dans le bot !':'Leçon rejetée'); loadLearning(); }
  else { toast('Erreur validation', true); }
}
async function importZernioBatch(resetCursor){
  const out=document.getElementById('lrn_import_out');
  out.textContent='Extraction des conversations Zernio & analyse Groq/OpenRouter en cours...';
  const r=await fetch('/admin/api/learning/import-zernio',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({batch_size:25, reset_cursor: !!resetCursor})});
  const d=await r.json().catch(()=>({}));
  if(r.ok){
    out.textContent='Lot analysé : '+(d.scanned_now||0)+' convos (total: '+(d.total_scanned||0)+') — '+(d.lessons_created||0)+' nouvelles leçons extraites.'+(d.note?' '+d.note:'');
    loadLearning();
  } else { out.textContent='Erreur extraction : '+(d.detail||r.status); }
}
function readLearningFile(input){
  const f=input.files[0]; if(!f) return;
  const rd=new FileReader();
  rd.onload=e=>{ document.getElementById('lrn_export_txt').value=String(e.target.result||'').slice(0,18000); toast('Fichier chargé : '+f.name); };
  rd.readAsText(f);
}
async function importLearningExport(){
  const content=document.getElementById('lrn_export_txt').value.trim();
  if(content.length<20){ toast('Collez ou chargez au moins quelques échanges', true); return; }
  toast('Analyse IA de vos anciennes conversations...');
  const r=await fetch('/admin/api/learning/import-export',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({content})});
  const d=await r.json().catch(()=>({}));
  if(r.ok){ toast((d.lessons_created||0)+' leçons extraites !'); loadLearning(); }
  else { toast('Erreur analyse : '+(d.detail||r.status), true); }
}

/* --- SIMULATEUR CHAT --- */
function appendSim(role, text, buttons){
  const box=document.getElementById('sim_chat');
  const div=document.createElement('div');
  div.className='msg '+role;
  div.dir='auto';
  div.textContent=text;
  if(buttons && buttons.length){
    const bw=document.createElement('div'); bw.className='sim-btns';
    buttons.forEach(b=>{
      const btn=document.createElement('button'); btn.className='btn btn-sec btn-sm'; btn.textContent=b.title;
      btn.onclick=()=>sendSim(b.title, b.id);
      bw.appendChild(btn);
    });
    div.appendChild(bw);
  }
  box.appendChild(div);
  box.scrollTop=box.scrollHeight;
}
async function loadBackendLogs(){
  const pre=document.getElementById('backend_logs_pre');
  const r=await fetch('/admin/api/logs?limit=120');
  const d=await r.json();
  if(!r.ok){ pre.textContent='Erreur chargement logs'; return; }
  const ec=d.email_config||{};
  const hdr='Config: Brevo='+(ec.brevo?'ON':'OFF')+' | Resend='+(ec.resend?'ON':'OFF')+' | SMTP_FROM='+(ec.smtp_from||'-')+' | SocialProof='+(ec.social_proof_folder?'ON':'OFF')+'\n---\n';
  pre.textContent=hdr+((d.lines||[]).join('\n')||'(Aucun log pour le moment)');
  pre.scrollTop=pre.scrollHeight;
}
async function testEmailDelivery(){
  const out=document.getElementById('email_test_out');
  const to=(document.getElementById('test_email_to').value||'').trim();
  out.textContent='Envoi test en cours...';
  const r=await fetch('/admin/api/email/test',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({email:to})});
  const d=await r.json();
  out.textContent=r.ok?(d.ok?'OK -> '+d.to+' ('+d.detail+')':'ECHEC -> '+d.detail):(d.detail||'Erreur test email');
  loadBackendLogs();
}
async function resetSim(){
  SIM_STATE={state:'WELCOME', draft_item:{}};
  try{ await fetch('/admin/api/simulate',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({reset_quota:true})}); }catch(e){}
  document.getElementById('sim_chat').innerHTML='<div class="msg sys">Session & quota échantillons (0/3) réinitialisés.</div>';
}
async function sendSim(forcedText, clickedId){
  const inp=document.getElementById('sim_input');
  const txt=forcedText!==undefined?forcedText:inp.value.trim();
  if(!txt && !clickedId) return;
  if(forcedText===undefined) inp.value='';
  appendSim('user', txt||clickedId);
  const bypassPay=document.getElementById('sim_bypass_payment')?document.getElementById('sim_bypass_payment').checked:true;
  const r=await fetch('/admin/api/simulate',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({text:txt, clicked_id:clickedId||'', state:SIM_STATE.state, draft_item:SIM_STATE.draft_item, bypass_payment:bypassPay})});
  const d=await r.json();
  if(!r.ok){ appendSim('sys','Erreur simulation'); return; }
  SIM_STATE={state:d.next_state||'WELCOME', draft_item:d.draft_item||{}};
  if(d.silent){ appendSim('sys','Bot silencieux ('+(d.reason||'filtré')+')'); }
  else { appendSim('bot', d.reply||'', d.buttons||[]); }
}

/* --- PUSH CODE & DEPLOY --- */
function updateCodeMeta(){
  const v=document.getElementById('code_editor').value||'';
  document.getElementById('code_meta').textContent=v.split('\n').length+' lignes · '+(v.length/1024).toFixed(1)+' Ko';
}
function findInCode(){
  const q=document.getElementById('code_find').value;
  const ta=document.getElementById('code_editor');
  if(!q) return;
  const idx=ta.value.toLowerCase().indexOf(q.toLowerCase(), ta.selectionEnd||0);
  if(idx>=0){ ta.focus(); ta.setSelectionRange(idx, idx+q.length); } else { toast('Non trouvé', true); }
}
function readLocalFile(input){
  const f=input.files[0]; if(!f) return;
  document.getElementById('code_file_path').value=f.name;
  const reader=new FileReader();
  reader.onload=e=>{ document.getElementById('code_editor').value=e.target.result; updateCodeMeta(); toast('Fichier chargé : '+f.name); };
  reader.readAsText(f);
}
async function loadCodeFromGithub(){
  const path=document.getElementById('code_file_path').value.trim();
  toast('Chargement depuis GitHub...');
  const r=await fetch('/admin/api/code/get?path='+encodeURIComponent(path));
  const d=await r.json();
  if(!r.ok){ toast(''+(d.detail||'Erreur GitHub'), true); return; }
  document.getElementById('code_editor').value=d.content||'';
  updateCodeMeta();
  toast('Chargé ('+(d.sha||'').slice(0,7)+')');
}
async function validateCode(){
  const path=document.getElementById('code_file_path').value.trim();
  const content=document.getElementById('code_editor').value;
  const r=await fetch('/admin/api/code/validate',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({path,content})});
  const d=await r.json();
  if(r.ok && d.valid){ toast('Syntaxe valide !'); } else { toast(''+(d.error||d.detail||'Erreur syntaxe'), true); }
}
async function pushCodeToGithub(){
  const path=document.getElementById('code_file_path').value.trim();
  const content=document.getElementById('code_editor').value;
  const message=document.getElementById('commit_message').value.trim()||('Update '+path+' via /admin panel');
  if(!content.trim()){ toast('Éditeur vide', true); return; }
  if(!confirm('Commit & Push '+path+' sur GitHub (déclenche Render Auto-Deploy) ?')) return;
  toast('Validation & Push vers GitHub...');
  const r=await fetch('/admin/api/code/push',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({path,content,message})});
  const d=await r.json();
  if(r.ok){ toast('Push réussi ! Commit '+(d.commit_sha||'').slice(0,7)); loadCommits(); } else { toast(''+(d.detail||'Erreur push'), true); }
}
async function loadCommits(){
  const r=await fetch('/admin/api/code/commits');
  const d=await r.json();
  if(!r.ok){ document.getElementById('commits_box').textContent=''+(d.detail||'Erreur'); return; }
  document.getElementById('commits_box').innerHTML=(d.commits||[]).map(c=>`
    <div class="row"><div><b><code>${c.sha.slice(0,7)}</code></b> — ${esc((c.message||'').slice(0,60))}<br><span style="color:#94a3b8;font-size:11px">${esc(c.date)}</span></div></div>`).join('')||'Aucun commit trouvé.';
}
async function triggerRenderDeploy(){
  const r=await fetch('/admin/api/code/deploy',{method:'POST'});
  const d=await r.json();
  if(r.ok){ toast('Déploiement Render déclenché !'); } else { toast(''+(d.detail||'Erreur deploy hook'), true); }
}


async function loadResources(){
  const r=await fetch('/admin/api/resources/list');
  if(!r.ok) return;
  const d=await r.json();
  RES_ITEMS=d.files||[];
  document.getElementById('res_count_badge').textContent=RES_ITEMS.length+' ressources';
  renderResourcesTable();
}
function renderResourcesTable(){
  const q=(document.getElementById('res_search').value||'').toLowerCase();
  const cf=document.getElementById('res_cat_filter').value;
  const rows=RES_ITEMS.filter(f=>{
    if(cf!=='ALL' && f.category!==cf) return false;
    const hay=(f.file_name+' '+f.folder_path+' '+f.level_code+' '+f.matiere_id).toLowerCase();
    return !q || hay.includes(q);
  }).slice(0,150);
  const tbody=document.getElementById('res_body');
  if(!rows.length){ tbody.innerHTML='<tr><td colspan="4" style="color:#94a3b8">Aucune ressource indexée.</td></tr>'; return; }
  tbody.innerHTML=rows.map(f=>`<tr>
    <td><span class="badge b-blue">${esc(f.category)}</span></td>
    <td><b>${esc(f.level_code)}</b><br><span style="color:#94a3b8;font-size:11px">${esc(f.matiere_id)}</span></td>
    <td><b>${esc(f.file_name)}</b><br><span style="color:#94a3b8;font-size:11px">${esc(f.folder_path)}</span></td>
    <td><a href="${esc(f.web_view_link)}"target="_blank"class="btn btn-sec btn-sm">Ouvrir</a></td>
  </tr>`).join('');
}
async function indexResources(){
  const fid=document.getElementById('ocr_run_folder_id').value.trim();
  toast('Indexation ocr_run en cours (0 appel Gemini)...');
  const r=await fetch('/admin/api/resources/index',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({folder_id:fid})});
  const d=await r.json();
  if(r.ok && d.status==='ok'){ toast(''+d.indexed_resources+'ressources pédagogiques indexées !'); loadResources(); }
  else { toast(''+(d.error||d.detail||'Erreur Drive'), true); }
}
async function runBloomCheck(){
  const lines=document.getElementById('bloom_input').value.split('\n').map(x=>x.trim()).filter(Boolean);
  const lang=document.getElementById('bloom_lang').value;
  const r=await fetch('/admin/api/engine/bloom',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({objectives:lines,lang})});
  const d=await r.json();
  document.getElementById('bloom_out').innerHTML=(d.ok?'<b>Objectifs conformes Bloom</b>':'<b>Points à corriger :</b>'+(d.issues||[]).join('| '))+'· Niveaux: <code>'+JSON.stringify(d.levels||[])+'</code>';
}
async function runMenSplit(){
  const units=document.getElementById('men_units_input').value.split('\n').map(x=>x.trim()).filter(Boolean);
  const r=await fetch('/admin/api/engine/men-split',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({units})});
  const d=await r.json();
  const sp=d.split||{};
  document.getElementById('men_out').innerHTML='<b>T1:</b> '+(sp.T1||[]).join(', ')+'<br><b>T2:</b> '+(sp.T2||[]).join(', ')+'<br><b>T3:</b> '+(sp.T3||[]).join(', ');
}

loadAll();
</script></body></html>"""


@app.get("/admin", response_class=HTMLResponse)
async def admin_panel_page(request: Request, edugen_admin: Optional[str] = Cookie(default=None)):
    if not _is_panel_authenticated(request, edugen_admin):
        return HTMLResponse(ADMIN_LOGIN_HTML.replace("__ERR__", ""))
    return HTMLResponse(ADMIN_DASHBOARD_HTML)


@app.post("/admin/login")
async def admin_panel_login(request: Request):
    from urllib.parse import parse_qs
    raw_form = parse_qs((await request.body()).decode("utf-8", errors="ignore"))
    password = str((raw_form.get("password") or [""])[0]).strip()
    if not hmac.compare_digest(password, _get_panel_password()):
        return HTMLResponse(ADMIN_LOGIN_HTML.replace("__ERR__", '<div class="err">Mot de passe incorrect.</div>'), status_code=401)
    resp = RedirectResponse(url="/admin", status_code=303)
    resp.set_cookie("edugen_admin", _make_panel_cookie_token(), httponly=True, samesite="lax", max_age=86400 * 14)
    return resp


@app.get("/admin/logout")
async def admin_panel_logout():
    resp = RedirectResponse(url="/admin", status_code=303)
    resp.delete_cookie("edugen_admin")
    return resp


@app.get("/admin/api/state")
async def admin_api_state(request: Request, edugen_admin: Optional[str] = Cookie(default=None)):
    if not _is_panel_authenticated(request, edugen_admin):
        raise HTTPException(status_code=401, detail="Non authentifié")
    cfg = db.get_panel_config(force_refresh=False)
    safe_cfg = dict(cfg)
    safe_cfg["github_token"] = ""
    safe_cfg["github_token_configured"] = bool(cfg.get("github_token") or Config.GITHUB_TOKEN)
    safe_cfg["groq_api_key"] = ""
    safe_cfg["openrouter_api_key"] = ""
    safe_cfg["llm_providers"] = ai_assistant.get_providers_status()
    return {
        "config": safe_cfg,
        "db_backend": getattr(db, "backend_name", "firestore"),
        "firestore_quota_paused": db._is_firestore_paused(),
        "uptime_sec": int(time.time() - SERVER_STARTED_AT),
        "last_ping_at": int(LAST_PING_AT),
        "last_cron_at": int(LAST_CRON_AT),
        "subject_labels": {
            **{k: v.get("title", k) for k, v in SUBJECT_METADATA.items()},
            "mat_ap_1ap": "الابتدائي — 1AP (جميع المواد)",
            "mat_ap_2ap": "الابتدائي — 2AP (جميع المواد)",
            "mat_ap_3ap": "الابتدائي — 3AP (جميع المواد)",
            "mat_ap_4ap": "الابتدائي — 4AP (جميع المواد)",
            "mat_ap_5ap": "الابتدائي — 5AP (جميع المواد)",
        },
        "subject_meta": {
            k: {"title": v.get("title", k), "cycles": v.get("cycles", [])}
            for k, v in SUBJECT_METADATA.items()
            if k != "mat_all_ap"
        },
        "index_by_subject": _count_indexed_by_subject(),
        "payment_mode": db.get_payment_mode() if db.client is not None else Config.PAYMENT_MODE,
        "stats": db.get_relance_stats() if db.client is not None else {},
        "sessions": db.list_recent_sessions(limit=80),
    }


def _count_indexed_by_subject() -> Dict[str, int]:
    counts: Dict[str, int] = {}
    for f in db.list_all_indexed_files():
        m = str(f.get("matiere_id") or "")
        if m:
            counts[m] = counts.get(m, 0) + 1
    return counts


@app.post("/admin/api/ads/detect-test")
async def admin_api_ads_detect_test(request: Request, edugen_admin: Optional[str] = Cookie(default=None)):
    if not _is_panel_authenticated(request, edugen_admin):
        raise HTTPException(status_code=401, detail="Non authentifié")
    body = await request.json()
    cfg = db.get_panel_config(force_refresh=True) if db.client is not None else dict(DEFAULT_PANEL_CONFIG)
    return detect_ad_intent(str(body.get("text") or ""), cfg, referral_text=str(body.get("referral_text") or ""))


@app.post("/admin/api/config")
async def admin_api_save_config(request: Request, edugen_admin: Optional[str] = Cookie(default=None)):
    if not _is_panel_authenticated(request, edugen_admin):
        raise HTTPException(status_code=401, detail="Non authentifié")
    body = await request.json()
    if "payment_mode" in body and str(body["payment_mode"]).lower() in ("auto", "hybrid"):
        db.set_payment_mode(str(body["payment_mode"]).lower())
    for secret_k in ("github_token", "groq_api_key", "openrouter_api_key"):
        if secret_k in body and not str(body[secret_k]).strip():
            body.pop(secret_k, None)
    saved = db.save_panel_config(body)
    safe_saved = dict(saved)
    safe_saved["github_token_configured"] = bool(saved.get("github_token") or Config.GITHUB_TOKEN)
    safe_saved["github_token"] = ""
    safe_saved["groq_api_key"] = ""
    safe_saved["openrouter_api_key"] = ""
    safe_saved["llm_providers"] = ai_assistant.get_providers_status()
    return {"status": "ok", "config": safe_saved}



@app.get("/admin/api/learning/list")
async def admin_api_learning_list(
    request: Request,
    status: str = Query("ALL"),
    edugen_admin: Optional[str] = Cookie(default=None),
):
    if not _is_panel_authenticated(request, edugen_admin):
        raise HTTPException(status_code=401, detail="Non authentifié")
    items = db.list_learning_items(status=status, limit=150)
    all_items = db.list_learning_items(status="ALL", limit=500)
    counts = {
        "pending": sum(1 for x in all_items if x.get("status") == "pending"),
        "approved": sum(1 for x in all_items if x.get("status") == "approved"),
        "rejected": sum(1 for x in all_items if x.get("status") == "rejected"),
        "zernio_scanned": int(db.get_setting("learning_zernio_scanned", "0") or "0"),
        "zernio_cursor": db.get_setting("learning_zernio_cursor", ""),
    }
    return {"items": items, "counts": counts}


@app.post("/admin/api/learning/action")
async def admin_api_learning_action(request: Request, edugen_admin: Optional[str] = Cookie(default=None)):
    if not _is_panel_authenticated(request, edugen_admin):
        raise HTTPException(status_code=401, detail="Non authentifié")
    body = await request.json()
    item_id = str(body.get("id") or "").strip()
    action = str(body.get("action") or "").strip().lower()
    ideal_reply = body.get("ideal_reply")
    if action == "add":
        rec = db.save_learning_item({
            "kind": body.get("kind") or "few_shot",
            "status": "approved",
            "source": "admin_manual",
            "question": body.get("question") or "",
            "ideal_reply": body.get("ideal_reply") or "",
            "keywords": body.get("keywords") or [],
            "lang": detect_user_language(str(body.get("question") or ""), "fr"),
        })
        return {"status": "ok", "item": rec}
    if not item_id or action not in ("approve", "reject"):
        raise HTTPException(status_code=400, detail="Paramètres invalides")
    new_st = "approved" if action == "approve" else "rejected"
    rec = db.update_learning_status(item_id, new_st, ideal_reply=str(ideal_reply) if ideal_reply is not None else None)
    if not rec:
        raise HTTPException(status_code=404, detail="Élément introuvable")
    # Si FAQ suggérée approuvée -> l'injecter aussi dans panel_config["faq_rules"]
    if new_st == "approved" and rec.get("kind") == "faq_suggestion" and rec.get("keywords") and rec.get("ideal_reply"):
        cfg = db.get_panel_config(force_refresh=False)
        faqs = list(cfg.get("faq_rules") or [])
        faqs.append({"id": rec["id"], "keywords": rec["keywords"], "reply": rec["ideal_reply"]})
        db.save_panel_config({"faq_rules": faqs})
    return {"status": "ok", "item": rec}


@app.post("/admin/api/orders/revoke-pad")
async def admin_api_revoke_pad(request: Request, edugen_admin: Optional[str] = Cookie(default=None)):
    """Révoque immédiatement l'accès Lecture Seule Drive d'une commande Pay-After-Delivery impayée."""
    if not _is_panel_authenticated(request, edugen_admin):
        raise HTTPException(status_code=401, detail="Non authentifié")
    body = await request.json()
    oid = int(body.get("order_id") or 0)
    ord_obj = db.get_order(oid) if oid else None
    if not ord_obj or not ord_obj.get("cloned_folder_id"):
        raise HTTPException(status_code=404, detail="Commande ou dossier Drive introuvable")
    ok_rev = await asyncio.to_thread(drive_service.revoke_drive_access, ord_obj["cloned_folder_id"], "", ord_obj.get("email", ""))
    if ok_rev:
        db.update_order_status(oid, "PAD_REVOKED")
    return {"status": "ok" if ok_rev else "error", "order_id": oid, "revoked": ok_rev}


@app.post("/admin/api/learning/import-zernio")
async def admin_api_learning_import_zernio(request: Request, edugen_admin: Optional[str] = Cookie(default=None)):
    """Extrait un lot de conversations WhatsApp historiques depuis Zernio Inbox API et extrait les erreurs Meta Business Agent via Groq/OpenRouter."""
    if not _is_panel_authenticated(request, edugen_admin):
        raise HTTPException(status_code=401, detail="Non authentifié")
    body = await request.json() if await request.body() else {}
    batch_size = min(max(5, int(body.get("batch_size") or 25)), 50)
    reset_cursor = bool(body.get("reset_cursor", False))
    cursor = "" if reset_cursor else db.get_setting("learning_zernio_cursor", "")

    convs, next_cursor = await wa.list_inbox_conversations(limit=batch_size, cursor=cursor)
    if not convs:
        return {"status": "ok", "scanned_now": 0, "lessons_created": 0, "next_cursor": "", "note": "Aucune conversation retournée par Zernio (vérifiez ZERNIO_API_KEY / ZERNIO_ACCOUNT_ID ou importez un export WhatsApp .txt)."}

    transcripts: List[str] = []
    for c in convs:
        cid = str(c.get("id") or c.get("_id") or "")
        if not cid:
            continue
        # Rule 01: Exclure du fine-tuning les conversations personnelles (>150 messages sans attribution CTWA)
        msg_count = int(c.get("messageCount") or c.get("messagesCount") or 0)
        has_ctwa = bool(c.get("referral") or (c.get("metadata") or {}).get("referral") or (c.get("metadata") or {}).get("ctwa"))
        if msg_count > 150 and not has_ctwa:
            continue
        msgs = await wa.list_conversation_messages(cid, limit=20)
        lines: List[str] = []
        for m in reversed(msgs):
            txt = str(m.get("text") or m.get("message") or "").strip()
            if not txt:
                continue
            role = "PROF" if m.get("direction") == "inbound" else "AGENT/ILHEM"
            lines.append(f"{role}: {strip_pii_for_training(txt)[:200]}")
        if len(lines) >= 2:
            transcripts.append("\n".join(lines[:14]))

    created: List[Dict[str, Any]] = []
    for i in range(0, len(transcripts), 10):
        created.extend(await ai_assistant.mine_meta_agent_errors_from_transcripts(transcripts[i:i + 10], source_label="zernio_1800"))

    prev_total = int(db.get_setting("learning_zernio_scanned", "0") or "0")
    new_total = len(convs) if reset_cursor else (prev_total + len(convs))
    db.set_setting("learning_zernio_scanned", str(new_total))
    db.set_setting("learning_zernio_cursor", next_cursor)
    return {"status": "ok", "scanned_now": len(convs), "total_scanned": new_total, "lessons_created": len(created), "next_cursor": next_cursor}


@app.post("/admin/api/learning/import-export")
async def admin_api_learning_import_export(request: Request, edugen_admin: Optional[str] = Cookie(default=None)):
    """Analyse un export WhatsApp (.txt collé ou JSON) de vos anciennes conversations Meta Business Agent."""
    if not _is_panel_authenticated(request, edugen_admin):
        raise HTTPException(status_code=401, detail="Non authentifié")
    body = await request.json()
    raw_text = str(body.get("content") or "").strip()
    if len(raw_text) < 20:
        raise HTTPException(status_code=400, detail="Contenu trop court")
    # Découper en blocs de ~1200 caractères pour l'analyse Groq/OpenRouter
    chunks = [raw_text[i:i + 1200] for i in range(0, min(len(raw_text), 18000), 1200)]
    created = await ai_assistant.mine_meta_agent_errors_from_transcripts(chunks[:10], source_label="whatsapp_export")
    return {"status": "ok", "chunks_analyzed": len(chunks[:10]), "lessons_created": len(created)}


@app.get("/admin/api/logs")
async def admin_api_logs(request: Request, limit: int = Query(120), edugen_admin: Optional[str] = Cookie(default=None)):
    if not _is_panel_authenticated(request, edugen_admin):
        raise HTTPException(status_code=401, detail="Non authentifié")
    lines = list(_BACKEND_LOG_RING)[-min(max(10, limit), 300):]
    return {
        "count": len(lines),
        "lines": lines,
        "email_config": {
            "brevo": bool(Config.BREVO_API_KEY),
            "resend": bool(Config.RESEND_API_KEY),
            "smtp_user": bool(Config.SMTP_USER),
            "smtp_from": Config.SMTP_FROM or Config.SMTP_USER or "",
            "social_proof_folder": bool(Config.SOCIAL_PROOF_FOLDER_ID),
        },
    }


@app.post("/admin/api/email/test")
async def admin_api_email_test(request: Request, edugen_admin: Optional[str] = Cookie(default=None)):
    if not _is_panel_authenticated(request, edugen_admin):
        raise HTTPException(status_code=401, detail="Non authentifié")
    body = await request.json() if await request.body() else {}
    to_email = extract_and_fix_email(str(body.get("email") or Config.SMTP_FROM or Config.SMTP_USER or ""))
    if not to_email:
        raise HTTPException(status_code=400, detail="Adresse email invalide")
    ok, detail = await asyncio.to_thread(
        drive_service.send_delivery_email_with_clone_link,
        to_email, 0, "", [{"matiere_label": "Test Email EduGen", "annee_label": "Diagnostic"}], 0,
        None, "", "", "fr",
    )
    return {"ok": ok, "detail": detail, "to": to_email}


@app.post("/admin/api/llm/test")
async def admin_api_llm_test(request: Request, edugen_admin: Optional[str] = Cookie(default=None)):
    if not _is_panel_authenticated(request, edugen_admin):
        raise HTTPException(status_code=401, detail="Non authentifié")
    body = await request.json()
    q = str(body.get("text") or "Bonjour, quels sont vos tarifs pour l'anglais 3AS ?").strip()
    lang = detect_user_language(q, fallback="fr")
    diag: Dict[str, Any] = {}
    sess = {"state": "WELCOME", "lang": lang, "draft_item": {}}
    parsed, provider = await ai_assistant._generate_text_json_chain(
        ai_assistant._build_sales_prompt(sess), f"Message enseignant: {q}", diag_out=diag
    )
    reply = strip_emojis_pro(str((parsed or {}).get("reply_ar") or "")) if parsed else "Aucun fournisseur n'a répondu (voir diagnostic ci-dessous)."
    return {
        "status": "ok",
        "provider": provider,
        "lang": lang,
        "reply": reply,
        "providers": ai_assistant.get_providers_status(),
        "diagnostics": diag,
    }


@app.post("/admin/api/session-action")
async def admin_api_session_action(request: Request, edugen_admin: Optional[str] = Cookie(default=None)):
    if not _is_panel_authenticated(request, edugen_admin):
        raise HTTPException(status_code=401, detail="Non authentifié")
    body = await request.json()
    phone = normalize_dz_phone(body.get("phone", ""))
    action = str(body.get("action", "")).lower()
    if not phone:
        raise HTTPException(status_code=400, detail="Numéro invalide")
    if action == "mute":
        cfg = db.get_panel_config()
        db.mute_phone(phone, hours=float(cfg.get("human_pause_hours", 24)))
    elif action == "unmute":
        db.unmute_phone(phone)
    elif action == "blacklist":
        cfg = db.get_panel_config(force_refresh=True)
        bl = list(cfg.get("blacklist_phones") or [])
        if phone not in bl:
            bl.append(phone)
        db.save_panel_config({"blacklist_phones": bl})
        db.mute_phone(phone, hours=8760)
    return {"status": "ok", "phone": phone, "action": action}


@app.get("/admin/api/crm/export.csv")
async def admin_api_crm_export(request: Request, edugen_admin: Optional[str] = Cookie(default=None)):
    if not _is_panel_authenticated(request, edugen_admin):
        raise HTTPException(status_code=401, detail="Non authentifié")
    sessions = db.list_recent_sessions(limit=500)
    buf = io.StringIO()
    buf.write("\ufeff")
    w = csv.writer(buf)
    w.writerow(["phone", "state", "human_requested", "muted_until", "email", "last_user_text", "updated_at"])
    for s in sessions:
        w.writerow([s.get("phone", ""), s.get("state", ""), s.get("human_requested", False), s.get("muted_until", 0), s.get("email", ""), s.get("last_user_text", ""), s.get("updated_at", 0)])
    return PlainTextResponse(content=buf.getvalue(), media_type="text/csv; charset=utf-8", headers={"Content-Disposition": "attachment; filename=crm_edugen_whatsapp.csv"})


@app.post("/admin/api/crm/relance")
async def admin_api_crm_relance(request: Request, edugen_admin: Optional[str] = Cookie(default=None)):
    if not _is_panel_authenticated(request, edugen_admin):
        raise HTTPException(status_code=401, detail="Non authentifié")
    body = await request.json()
    phones = body.get("phones") or []
    msg = str(body.get("message") or "").strip()
    if not phones or not msg:
        raise HTTPException(status_code=400, detail="Liste vide ou message vide")
    sent = 0
    for p in phones[:50]:
        sess = db.get_session(normalize_dz_phone(p))
        cid = sess.get("conversation_id")
        if cid:
            await wa.send_text(cid, msg)
            sent += 1
    return {"status": "ok", "sent": sent}


@app.post("/admin/api/index-drive")
async def admin_api_index_drive(request: Request, edugen_admin: Optional[str] = Cookie(default=None)):
    if not _is_panel_authenticated(request, edugen_admin):
        raise HTTPException(status_code=401, detail="Non authentifié")
    body: Dict[str, Any] = {}
    try:
        raw = await request.body()
        if raw:
            body = json.loads(raw.decode("utf-8"))
    except Exception:
        body = {}
    cfg = db.get_panel_config(force_refresh=True) if db.client is not None else dict(DEFAULT_PANEL_CONFIG)
    folder_id = extract_drive_folder_id(body.get("folder_id") or cfg.get("edugen_v4_folder_id") or Config.EDUGEN_V4_FOLDER_ID)
    only_active = bool(body.get("only_active_subjects", False))
    reset_index = bool(body.get("reset_index", False))
    only_subjects = get_enabled_subjects(cfg) if only_active else None
    try:
        res = await asyncio.to_thread(drive_service.index_edugen_v4_folder, folder_id, only_subjects, reset_index)
    except Exception as e:
        logger.exception("[/admin/api/index-drive] Exception")
        return JSONResponse(content={"status": "error", "error": str(e)[:260], "folder_id": folder_id}, status_code=500)
    status_code = 200 if res.get("status") == "ok" else 400
    return JSONResponse(content=res, status_code=status_code)


@app.post("/admin/api/index/reset")
async def admin_api_index_reset(request: Request, edugen_admin: Optional[str] = Cookie(default=None)):
    if not _is_panel_authenticated(request, edugen_admin):
        raise HTTPException(status_code=401, detail="Non authentifié")
    if db.client is None:
        raise HTTPException(status_code=500, detail="Firestore non connecté")
    deleted = await asyncio.to_thread(db.clear_all_indexed_files, True, True)
    return {"status": "ok", "deleted": deleted}


@app.get("/admin/api/index/list")
async def admin_api_index_list(
    request: Request,
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=10, le=200),
    q: str = Query(""),
    qc_status: str = Query("ALL"),
    matiere_id: str = Query("ALL"),
    resource_code: str = Query("ALL"),
    folder_path: str = Query("ALL"),
    edugen_admin: Optional[str] = Cookie(default=None),
):
    if not _is_panel_authenticated(request, edugen_admin):
        raise HTTPException(status_code=401, detail="Non authentifié")
    files = db.list_all_indexed_files()
    qc_map = db.get_all_qc_reports()
    ql = q.strip().lower()
    qc_f = qc_status.strip().upper()
    mat_f = matiere_id.strip()
    res_f = resource_code.strip()
    fld_f = folder_path.strip()

    summary = {"total": len(files), "PASS": 0, "WARN": 0, "FAIL": 0, "NONE": 0}
    by_resource_type: Dict[str, int] = {}
    by_subject: Dict[str, int] = {}
    by_folder_map: Dict[str, Dict[str, Any]] = {}
    filtered = []

    for f in files:
        fid = str(f.get("file_id") or "")
        safe_id = re.sub(r"[^A-Za-z0-9_.-]", "_", fid)[:180]
        qc_rep = qc_map.get(safe_id)
        st = (qc_rep or {}).get("status", "NONE")
        summary[st] = summary.get(st, 0) + 1

        rc = str(f.get("resource_code") or "02")
        ms = str(f.get("matiere_id") or "mat_autre")
        fp = str(f.get("folder_path") or "/".join(x for x in (f.get("matiere_id"), f.get("level_code"), f.get("macro_unit"), f.get("micro_seq")) if x) or "EduGen_Catalogue_v4")

        by_resource_type[rc] = by_resource_type.get(rc, 0) + 1
        by_subject[ms] = by_subject.get(ms, 0) + 1
        if fp not in by_folder_map:
            by_folder_map[fp] = {
                "folder_path": fp,
                "folder_id": f.get("folder_id", ""),
                "matiere_id": ms,
                "level_code": f.get("level_code", ""),
                "count": 0,
                "by_resource": {},
            }
        by_folder_map[fp]["count"] += 1
        by_folder_map[fp]["by_resource"][rc] = by_folder_map[fp]["by_resource"].get(rc, 0) + 1

        if qc_f != "ALL" and st != qc_f:
            continue
        if mat_f != "ALL" and ms != mat_f:
            continue
        if res_f != "ALL" and rc != res_f:
            continue
        if fld_f != "ALL" and fp != fld_f:
            continue
        if ql:
            hay = f"{f.get('file_name','')} {f.get('level_code','')} {ms} {f.get('cycle_id','')} {fp} {rc}".lower()
            if ql not in hay:
                continue
        filtered.append({
            **f,
            "folder_path": fp,
            "resource_code": rc,
            "resource_type_label": f.get("resource_type_label") or RESOURCE_TYPE_LABELS.get(rc, rc),
            "web_view_link": f.get("web_view_link") or (f"https://drive.google.com/file/d/{fid}/view" if fid else ""),
            "qc": qc_rep,
        })

    by_folder_list = sorted(by_folder_map.values(), key=lambda x: (-x["count"], x["folder_path"]))
    total_filtered = len(filtered)
    total_pages = max(1, (total_filtered + page_size - 1) // page_size)
    page = min(page, total_pages)
    start = (page - 1) * page_size
    return {
        "count": total_filtered,
        "page": page,
        "page_size": page_size,
        "total_pages": total_pages,
        "summary": summary,
        "by_resource_type": by_resource_type,
        "resource_labels": RESOURCE_TYPE_LABELS,
        "by_subject": by_subject,
        "by_folder": by_folder_list[:150],
        "files": filtered[start:start + page_size],
    }


def _download_drive_raw_bytes(file_id: str) -> bytes:
    svc = drive_service._get_drive_service()
    if svc is None:
        raise RuntimeError("Google Drive API non initialisée")
    req = svc.files().get_media(fileId=file_id)
    buf = io.BytesIO()
    downloader = MediaIoBaseDownload(buf, req)
    done = False
    while not done:
        _, done = downloader.next_chunk()
    return buf.getvalue()


@app.post("/admin/api/index/qc")
async def admin_api_index_qc(request: Request, edugen_admin: Optional[str] = Cookie(default=None)):
    if not _is_panel_authenticated(request, edugen_admin):
        raise HTTPException(status_code=401, detail="Non authentifié")
    body = await request.json()
    items = (body.get("items") or [])[:10]
    if not items:
        raise HTTPException(status_code=400, detail="Aucune fiche sélectionnée")
    results = []
    for it in items:
        fid = str(it.get("file_id") or "")
        fname = str(it.get("file_name") or fid)
        try:
            raw = await asyncio.to_thread(_download_drive_raw_bytes, fid)
            rep = await asyncio.to_thread(run_moudakirats_qc_on_docx_bytes, raw, fname)
            rep["file_id"] = fid
            db.save_qc_report(fid, rep)
            results.append(rep)
        except Exception as e:
            results.append({"file_id": fid, "file_name": fname, "score": 0, "status": "FAIL", "failed_rules": ["DRIVE_ERR"], "summary": str(e)[:150]})
    return {"results": results}


@app.get("/admin/api/index/repair")
async def admin_api_index_repair(
    request: Request,
    file_id: str = Query(...),
    file_name: str = Query("fiche_fixed.docx"),
    edugen_admin: Optional[str] = Cookie(default=None),
):
    """Télécharge une fiche Drive, applique l'auto-réparation Sans-API (HR03 + HR10) et renvoie le .docx corrigé."""
    if not _is_panel_authenticated(request, edugen_admin):
        raise HTTPException(status_code=401, detail="Non authentifié")
    from fastapi.responses import Response
    raw = await asyncio.to_thread(_download_drive_raw_bytes, file_id)
    fixed_bytes, fixes = await asyncio.to_thread(auto_repair_docx_bytes, raw)
    # Re-auditer et sauvegarder le nouveau score si souhaité
    safe_name = re.sub(r"[^A-Za-z0-9_.-]+", "_", file_name)
    if not safe_name.lower().endswith(".docx"):
        safe_name += ".docx"
    out_name = safe_name.replace(".docx", "_QC_FIXED.docx")
    return Response(
        content=fixed_bytes,
        media_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        headers={"Content-Disposition": f'attachment; filename="{out_name}"', "X-QC-Fixes": json.dumps(fixes)},
    )


@app.post("/admin/api/resources/index")
async def admin_api_resources_index(request: Request, edugen_admin: Optional[str] = Cookie(default=None)):
    if not _is_panel_authenticated(request, edugen_admin):
        raise HTTPException(status_code=401, detail="Non authentifié")
    body = await request.json()
    cfg = db.get_panel_config(force_refresh=True)
    fid = str(body.get("folder_id") or cfg.get("ocr_run_folder_id") or Config.OCR_RUN_FOLDER_ID).strip()
    return JSONResponse(content=await asyncio.to_thread(drive_service.index_pedagogical_resources_folder, fid))


@app.get("/admin/api/resources/list")
async def admin_api_resources_list(request: Request, edugen_admin: Optional[str] = Cookie(default=None)):
    if not _is_panel_authenticated(request, edugen_admin):
        raise HTTPException(status_code=401, detail="Non authentifié")
    files = db.list_pedagogical_resources()
    return {"count": len(files), "files": files}


@app.post("/admin/api/engine/bloom")
async def admin_api_engine_bloom(request: Request, edugen_admin: Optional[str] = Cookie(default=None)):
    if not _is_panel_authenticated(request, edugen_admin):
        raise HTTPException(status_code=401, detail="Non authentifié")
    body = await request.json()
    return check_bloom_objectives(body.get("objectives") or [], lang=str(body.get("lang") or "ar"))


@app.post("/admin/api/engine/men-split")
async def admin_api_engine_men_split(request: Request, edugen_admin: Optional[str] = Cookie(default=None)):
    if not _is_panel_authenticated(request, edugen_admin):
        raise HTTPException(status_code=401, detail="Non authentifié")
    body = await request.json()
    return {"calendar": CALENDRIER_MEN_2026_2027, "split": allocate_units_to_trimesters_men(body.get("units") or [])}


@app.post("/admin/api/simulate")
async def admin_api_simulate(request: Request, edugen_admin: Optional[str] = Cookie(default=None)):
    """Exécute le VRAI routeur WhatsApp (process_zernio_incoming_event) en mode capture (zéro duplication, 100% fidèle à la prod)."""
    if not _is_panel_authenticated(request, edugen_admin):
        raise HTTPException(status_code=401, detail="Non authentifié")
    body = await request.json()
    sim_phone = "213599000001"
    sim_conv = "sim_conv_admin"

    if body.get("reset_quota"):
        if hasattr(db, "reset_user_sample_quota"):
            db.reset_user_sample_quota(sim_phone)
        else:
            db._sample_quota_cache.pop(sim_phone, None)
        db._session_mem_cache.pop(sim_phone, None)
        if hasattr(db, "unmute_phone"):
            db.unmute_phone(sim_phone)
        if hasattr(db, "update_session"):
            db.update_session(sim_phone, state="WELCOME", draft_item={}, cart=[], email="", pending_order_id=0, conversation_id=sim_conv, last_welcome_at=0, lang="fr")
        return {"status": "ok"}
    # Toujours lever une éventuelle pause humaine résiduelle sur la session du simulateur
    if hasattr(db, "unmute_phone"):
        db.unmute_phone(sim_phone)

    text_body = str(body.get("text") or "").strip()
    clicked_id = str(body.get("clicked_id") or "").strip()
    referral_text = str(body.get("referral_text") or "").strip()

    sim_payload: Dict[str, Any] = {
        "event": "message.received",
        "id": f"sim_{uuid.uuid4().hex}",
        "data": {
            "conversation": {"id": sim_conv, "participantId": sim_phone},
            "message": {
                "id": f"sim_msg_{uuid.uuid4().hex}",
                "direction": "inbound",
                "text": text_body,
                "sender": {"phoneNumber": sim_phone},
                "metadata": {
                    **({"postbackPayload": clicked_id} if clicked_id else {}),
                    **({"referral": {"headline": referral_text}} if referral_text else {}),
                },
            },
        },
    }

    bypass_payment = bool(body.get("bypass_payment", True))
    captured: List[Dict[str, Any]] = []
    token = _SIM_CAPTURE_VAR.set(captured)
    pay_token = _SIM_BYPASS_PAYMENT_VAR.set(bypass_payment)
    try:
        await process_zernio_incoming_event(sim_payload)
    finally:
        _SIM_CAPTURE_VAR.reset(token)
        _SIM_BYPASS_PAYMENT_VAR.reset(pay_token)

    sess = db.get_session(sim_phone, sim_conv)
    if not captured:
        return {"silent": True, "reason": "Bot silencieux (filtré ou en pause)", "next_state": sess.get("state", "WELCOME"), "draft_item": sess.get("draft_item") or {}}

    replies: List[str] = []
    buttons: List[Dict[str, str]] = []
    for msg in captured:
        txt = str(msg.get("message") or "").strip()
        att_name = str(msg.get("attachmentName") or "").strip()
        if att_name:
            txt = f"[Fichier joint : {att_name}]\n{txt}" if txt else f"[Fichier joint : {att_name}]"
        if txt:
            replies.append(txt)
        for b in (msg.get("buttons") or []):
            buttons.append({"id": str(b.get("payload") or b.get("id") or ""), "title": str(b.get("title") or "")})
        inter = msg.get("interactive") or {}
        if isinstance(inter, dict):
            ibody = str((inter.get("body") or {}).get("text") or "").strip()
            if ibody:
                replies.append(ibody)
            for sec in ((inter.get("action") or {}).get("sections") or []):
                for row in (sec.get("rows") or []):
                    buttons.append({"id": str(row.get("id") or ""), "title": str(row.get("title") or "")})

    return {
        "silent": False,
        "next_state": sess.get("state", "WELCOME"),
        "draft_item": sess.get("draft_item") or {},
        "reply": "\n\n".join(replies),
        "buttons": buttons[:6],
    }


@app.post("/admin/api/code/validate")
async def admin_api_code_validate(request: Request, edugen_admin: Optional[str] = Cookie(default=None)):
    if not _is_panel_authenticated(request, edugen_admin):
        raise HTTPException(status_code=401, detail="Non authentifié")
    body = await request.json()
    path = str(body.get("path") or "code.py")
    content = str(body.get("content") or "")
    if path.endswith(".py"):
        try:
            compile(content, path, "exec")
        except SyntaxError as e:
            return {"valid": False, "error": f"SyntaxError ligne {e.lineno}: {e.msg}"}
    return {"valid": True}


@app.get("/admin/api/code/get")
async def admin_api_code_get(request: Request, path: str = Query("whatsapp_edugen_bot_zernio.py"), edugen_admin: Optional[str] = Cookie(default=None)):
    if not _is_panel_authenticated(request, edugen_admin):
        raise HTTPException(status_code=401, detail="Non authentifié")
    cfg = db.get_panel_config(force_refresh=False)
    token, repo, branch = _get_github_creds(cfg)
    headers = {"Accept": "application/vnd.github+json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    async with httpx.AsyncClient(timeout=20.0) as client:
        r = await client.get(f"https://api.github.com/repos/{repo}/contents/{path}?ref={branch}", headers=headers)
    if r.status_code != 200:
        raise HTTPException(status_code=r.status_code, detail=f"GitHub HTTP {r.status_code}: {r.text[:180]}")
    d = r.json()
    raw_b64 = str(d.get("content") or "").replace("\n", "")
    text = base64.b64decode(raw_b64).decode("utf-8", errors="replace") if raw_b64 else ""
    return {"path": path, "sha": d.get("sha", ""), "content": text}


@app.post("/admin/api/code/push")
async def admin_api_code_push(request: Request, edugen_admin: Optional[str] = Cookie(default=None)):
    if not _is_panel_authenticated(request, edugen_admin):
        raise HTTPException(status_code=401, detail="Non authentifié")
    body = await request.json()
    path = str(body.get("path") or "whatsapp_edugen_bot_zernio.py").strip().lstrip("/")
    content = str(body.get("content") or "")
    message = str(body.get("message") or f"Update {path} via /admin panel").strip()
    if not content:
        raise HTTPException(status_code=400, detail="Contenu vide")
    if path.endswith(".py"):
        try:
            compile(content, path, "exec")
        except SyntaxError as e:
            raise HTTPException(status_code=400, detail=f"SyntaxError ligne {e.lineno}: {e.msg}")

    cfg = db.get_panel_config(force_refresh=False)
    token, repo, branch = _get_github_creds(cfg)
    if not token:
        raise HTTPException(status_code=400, detail="GITHUB_TOKEN manquant (ajoutez-le dans le panel ou dans Render)")

    headers = {"Accept": "application/vnd.github+json", "Authorization": f"Bearer {token}"}
    url = f"https://api.github.com/repos/{repo}/contents/{path}"
    async with httpx.AsyncClient(timeout=30.0) as client:
        cur = await client.get(f"{url}?ref={branch}", headers=headers)
        sha = cur.json().get("sha") if cur.status_code == 200 else None
        payload: Dict[str, Any] = {
            "message": message,
            "content": base64.b64encode(content.encode("utf-8")).decode("ascii"),
            "branch": branch,
        }
        if sha:
            payload["sha"] = sha
        put_r = await client.put(url, headers=headers, json=payload)
    if put_r.status_code not in (200, 201):
        raise HTTPException(status_code=put_r.status_code, detail=f"GitHub Push échoué ({put_r.status_code}): {put_r.text[:220]}")
    res_json = put_r.json()
    commit_sha = (res_json.get("commit") or {}).get("sha", "")
    return {"status": "ok", "commit_sha": commit_sha, "path": path}


@app.get("/admin/api/code/commits")
async def admin_api_code_commits(request: Request, edugen_admin: Optional[str] = Cookie(default=None)):
    if not _is_panel_authenticated(request, edugen_admin):
        raise HTTPException(status_code=401, detail="Non authentifié")
    cfg = db.get_panel_config(force_refresh=False)
    token, repo, branch = _get_github_creds(cfg)
    headers = {"Accept": "application/vnd.github+json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    async with httpx.AsyncClient(timeout=20.0) as client:
        r = await client.get(f"https://api.github.com/repos/{repo}/commits?sha={branch}&per_page=8", headers=headers)
    if r.status_code != 200:
        raise HTTPException(status_code=r.status_code, detail=f"GitHub HTTP {r.status_code}")
    commits = [
        {"sha": c.get("sha", ""), "message": (c.get("commit") or {}).get("message", ""), "date": ((c.get("commit") or {}).get("committer") or {}).get("date", "")}
        for c in (r.json() if isinstance(r.json(), list) else [])
    ]
    return {"commits": commits}


@app.post("/admin/api/code/deploy")
async def admin_api_code_deploy(request: Request, edugen_admin: Optional[str] = Cookie(default=None)):
    if not _is_panel_authenticated(request, edugen_admin):
        raise HTTPException(status_code=401, detail="Non authentifié")
    cfg = db.get_panel_config(force_refresh=False)
    hook = (cfg.get("render_deploy_hook_url") or Config.RENDER_DEPLOY_HOOK_URL or "").strip()
    if not hook:
        raise HTTPException(status_code=400, detail="Render Deploy Hook URL non configurée (Render -> Settings -> Deploy Hook)")
    async with httpx.AsyncClient(timeout=20.0) as client:
        r = await client.post(hook)
    if r.status_code >= 400:
        raise HTTPException(status_code=r.status_code, detail=f"Render Deploy Hook HTTP {r.status_code}")
    return {"status": "triggered"}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("whatsapp_edugen_bot_zernio:app", host="0.0.0.0", port=int(os.getenv("PORT", "8080")), workers=1, reload=False)