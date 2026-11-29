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
import hashlib
import logging
import smtplib
import asyncio
import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from email.message import EmailMessage
from typing import Dict, Any, List, Optional, Tuple
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, Request, HTTPException, BackgroundTasks, Header, Query, Cookie
from fastapi.responses import JSONResponse, HTMLResponse, RedirectResponse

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


class Config:
    # --- Zernio API v1 ---
    ZERNIO_API_KEY: str = os.getenv("ZERNIO_API_KEY", "")
    ZERNIO_ACCOUNT_ID: str = os.getenv("ZERNIO_ACCOUNT_ID", "")
    ZERNIO_WEBHOOK_SECRET: str = os.getenv("ZERNIO_WEBHOOK_SECRET", "")
    ZERNIO_API_BASE_URL: str = os.getenv("ZERNIO_API_BASE_URL", "https://zernio.com/api/v1").rstrip("/")
    ZERNIO_DIRECT_UPLOAD_MAX_BYTES: int = 4 * 1024 * 1024
    ZERNIO_MEDIA_TTL_DAYS: int = int(os.getenv("ZERNIO_MEDIA_TTL_DAYS", "6"))

    # --- Sécurité Cloud Scheduler & Cloud Run ---
    CRON_SECRET: str = os.getenv("CRON_SECRET", "")
    # False par défaut sur Cloud Run (CPU throttled après réponse) ; True si --no-cpu-throttling
    USE_BACKGROUND_TASKS: bool = os.getenv("USE_BACKGROUND_TASKS", "true").lower() == "true"
    ADMIN_PANEL_PASSWORD: str = os.getenv("ADMIN_PANEL_PASSWORD", "")
    GITHUB_TOKEN: str = os.getenv("GITHUB_TOKEN", "")
    GITHUB_REPO: str = os.getenv("GITHUB_REPO", "shems28/moudakirat")
    GITHUB_BRANCH: str = os.getenv("GITHUB_BRANCH", "main")
    RENDER_DEPLOY_HOOK_URL: str = os.getenv("RENDER_DEPLOY_HOOK_URL", "")
    FIRESTORE_PROJECT_ID: str = os.getenv("FIRESTORE_PROJECT_ID", os.getenv("GOOGLE_CLOUD_PROJECT", ""))
    FIRESTORE_DATABASE: str = os.getenv("FIRESTORE_DATABASE", "(default)")

    # --- Paiement BaridiMob & CCP ---
    PAYMENT_MODE: str = os.getenv("PAYMENT_MODE", "auto").lower()
    ADMIN_WHATSAPP: str = os.getenv("ADMIN_WHATSAPP", "213550000000")
    ADMIN_CONVERSATION_ID: str = os.getenv("ADMIN_CONVERSATION_ID", "")
    ADMIN_NOTIFY_AUTO: bool = os.getenv("ADMIN_NOTIFY_AUTO", "false").lower() == "true"
    CCP_RIP: str = os.getenv("CCP_RIP", "00799999002692739218")
    CCP_COMPTE: str = os.getenv("CCP_COMPTE", "0026927392 Clé 18")
    CCP_TITULAIRE: str = os.getenv("CCP_TITULAIRE", "Ilhem BOUCHERIT")
    AI_CONFIDENCE_THRESHOLD: float = float(os.getenv("AI_CONFIDENCE_THRESHOLD", "0.85"))

    # --- Google Drive Source & Dossier Destination des Clones Clients ---
    FICHES_FINALES_FOLDER_ID: str = os.getenv(
        "FICHES_FINALES_FOLDER_ID", "145tsrw_0s3z8QoYcWTcnXH6EH0Eyv-Uo"
    )
    CLIENT_CLONES_PARENT_FOLDER_ID: str = os.getenv("CLIENT_CLONES_PARENT_FOLDER_ID", "")
    INDEX_WORKERS: int = int(os.getenv("INDEX_WORKERS", "3"))
    CLONE_WORKERS: int = int(os.getenv("CLONE_WORKERS", "5"))
    TRUNCATE_PREVIEW_TO_PAGE_1: bool = True

    # --- Grille Tarifaire par Cycle (DZD) ---
    LYCEE_YEAR_DZD: int = int(os.getenv("LYCEE_YEAR_DZD", "2000"))
    LYCEE_UNIT_DZD: int = int(os.getenv("LYCEE_UNIT_DZD", "1000"))
    LYCEE_SEQ_DZD: int = int(os.getenv("LYCEE_SEQ_DZD", "500"))
    LYCEE_MEGAPACK_DZD: int = int(os.getenv("LYCEE_MEGAPACK_DZD", "4800"))
    LYCEE_MEGAPACK_VIP_DZD: int = int(os.getenv("LYCEE_MEGAPACK_VIP_DZD", "6800"))

    COLLEGE_YEAR_DZD: int = int(os.getenv("COLLEGE_YEAR_DZD", "1700"))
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
    ADDON_UNIT_SEQ_DZD: int = int(os.getenv("ADDON_UNIT_SEQ_DZD", "250"))
    ADDON_ALL_MATIERES_DZD: int = int(os.getenv("ADDON_ALL_MATIERES_DZD", "800"))
    ADDON_STANDALONE_DZD: int = int(os.getenv("ADDON_STANDALONE_DZD", "800"))

    # --- Relance 2 étapes & Remises ---
    MULTI_PACK_DISCOUNT_PCT: int = int(os.getenv("MULTI_PACK_DISCOUNT_PCT", "15"))
    RELANCE_STAGE_1_MINUTES: int = int(os.getenv("RELANCE_STAGE_1_MINUTES", "30"))
    RELANCE_STAGE_2_MINUTES: int = int(os.getenv("RELANCE_STAGE_2_MINUTES", "1080"))
    RELANCE_FLASH_DISCOUNT_PCT: int = int(os.getenv("RELANCE_FLASH_DISCOUNT_PCT", "10"))

    # --- Google Credentials & IA ---
    GOOGLE_SERVICE_ACCOUNT_JSON: str = os.getenv("GOOGLE_SERVICE_ACCOUNT_JSON", "")
    GEMINI_API_KEY: str = os.getenv("GEMINI_API_KEY", "")
    GEMINI_MODEL: str = os.getenv("GEMINI_MODEL", "gemini-2.5-flash")
    GEMINI_FALLBACK_MODELS: List[str] = [
        os.getenv("GEMINI_MODEL", "gemini-2.5-flash"),
        "gemini-2.5-flash-lite",
        "gemini-2.0-flash",
    ]

    # --- Email SMTP (Optionnel) ---
    SMTP_HOST: str = os.getenv("SMTP_HOST", "smtp.gmail.com")
    SMTP_PORT: int = int(os.getenv("SMTP_PORT", "465"))
    SMTP_USER: str = os.getenv("SMTP_USER", "")
    SMTP_PASSWORD: str = os.getenv("SMTP_PASSWORD", "")
    SENDER_NAME: str = os.getenv("SENDER_NAME", "حقيبة الأستاذ الجزائرية - مذكرات بيداغوجية")


# ==============================================================================
# 2. CATALOGUE PÉDAGOGIQUE, PÔLES & TARIFICATION
# ==============================================================================
CYCLES = {
    "cycle_primaire": "🏫 الطور الابتدائي",
    "cycle_moyen": "📘 الطور المتوسط",
    "cycle_lycee": "🎓 الطور الثانوي",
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
        "title": "📝 الفروض والاختبارات + التدرجات السنوية",
        "short_btn": "📝 اختبارات وتدرجات",
        "resource_codes": ["00", "01"],
        "desc": "التدرجات السنوية الرسمية + الفروض والاختبارات الفصلية (T1-T2-T3) مع التصحيح",
    },
    "supp_td_tp_integration": {
        "id": "supp_td_tp_integration",
        "title": "🔬 الأعمال الموجهة (TD/TP) + وضعيات الإدماج والمعالجة",
        "short_btn": "🔬 TD/TP + إدماج",
        "resource_codes": ["03", "04"],
        "desc": "حصص TD/TP + وضعيات الإدماج + حصص المعالجة البيداغوجية وشبكات التشخيص",
    },
    "supp_videos_pptx": {
        "id": "supp_videos_pptx",
        "title": "🎬 العروض التقديمية (PowerPoint) + الفيديوهات والصوتيات",
        "short_btn": "🎬 PowerPoint وفيديو",
        "resource_codes": ["05", "06"],
        "desc": "عروض PPTX جاهزة للعرض في القسم + Flashcards + الصوتيات والفيديوهات",
    },
}

SUBJECT_METADATA: Dict[str, Dict[str, Any]] = {
    "mat_all_ap": {"title": "🌟 جميع مواد القسم", "drive_names": [], "cycles": ["cycle_primaire"], "primaire_levels": 5},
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
    ] + [{"id": "an_megapack_ap", "level_code": "ALL_AP", "title": "🔥 الحقيبة الشاملة للابتدائي", "description": "جميع المستويات بتخفيض خاص"}],
    "cycle_moyen": [
        {"id": f"an_{i}am", "level_code": f"{i}AM", "title": f"السنة {i} متوسط ({i}AM)", "description": f"السنة {Config.COLLEGE_YEAR_DZD} دج | الوحدة {Config.COLLEGE_UNIT_DZD} دج"}
        for i in range(1, 5)
    ] + [{"id": "an_megapack_am", "level_code": "ALL_AM", "title": f"🔥 شامل 1AM-4AM ({Config.COLLEGE_MEGAPACK_DZD} دج)", "description": "السنوات الأربع كاملة"}],
    "cycle_lycee": [
        {"id": f"an_{i}as", "level_code": f"{i}AS", "title": f"السنة {i} ثانوي ({i}AS)", "description": f"السنة {Config.LYCEE_YEAR_DZD} دج (كل الشعب) | الوحدة {Config.LYCEE_UNIT_DZD} دج"}
        for i in range(1, 4)
    ] + [{"id": "an_megapack_as", "level_code": "ALL_AS", "title": f"🔥 شامل 1AS-3AS ({Config.LYCEE_MEGAPACK_DZD} دج)", "description": "السنوات الثلاث كاملة لجميع الشعب"}],
}


def get_annees_for_primaire_specialiste(matiere_id: str) -> List[Dict[str, str]]:
    if matiere_id in ("mat_francais", "mat_amazigh"):
        p_mp = Config.PRIMAIRE_SPEC_FR_4AP_5AP_DZD if matiere_id == "mat_francais" else Config.PRIMAIRE_SPEC_BER_4AP_5AP_DZD
        return [
            {"id": "an_4ap", "level_code": "4AP", "title": "السنة 4 ابتدائي (4AP)", "description": f"السنة {Config.PRIMAIRE_YEAR_DZD} دج | الوحدة {Config.PRIMAIRE_UNIT_DZD} دج"},
            {"id": "an_5ap", "level_code": "5AP", "title": "السنة 5 ابتدائي (5AP)", "description": f"السنة {Config.PRIMAIRE_YEAR_DZD} دج | الوحدة {Config.PRIMAIRE_UNIT_DZD} دج"},
            {"id": "an_megapack_ap", "level_code": "ALL_AP", "title": f"🔥 باقة 4AP+5AP ({p_mp} دج)", "description": "المستويان 4AP + 5AP كاملان"},
        ]
    if matiere_id == "mat_anglais":
        return [
            {"id": f"an_{i}ap", "level_code": f"{i}AP", "title": f"السنة {i} ابتدائي ({i}AP)", "description": f"السنة {Config.PRIMAIRE_YEAR_DZD} دج | الوحدة {Config.PRIMAIRE_UNIT_DZD} دج"}
            for i in (3, 4, 5)
        ] + [{"id": "an_megapack_ap", "level_code": "ALL_AP", "title": f"🔥 باقة 3AP-5AP ({Config.PRIMAIRE_SPEC_EN_3AP_5AP_DZD} دج)", "description": "المستويات الثلاثة كاملة"}]
    return list(ANNEES_PAR_CYCLE["cycle_primaire"][:5]) + [
        {"id": "an_megapack_ap", "level_code": "ALL_AP", "title": f"🔥 باقة 1AP-5AP ({Config.PRIMAIRE_SPEC_EPS_1AP_5AP_DZD} دج)", "description": "المستويات الخمسة كاملة"}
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
    "مرحباً بك 👋 معك *Madame Ilhem BOUCHERIT (الأستاذة إلهام بوشريط)*.\n"
    "كل مادة في حقائبنا أعدّها *أستاذ(ة) مختصّ يتعاون معنا* وفق المنهاج الجزائري الرسمي "
    "(اللغات بإشراف أستاذات مختصّات، والعلوم والتكنولوجيا بإشراف أساتذة مختصّين).\n\n"
    "لقد فعّلتُ رداً آلياً سريعاً لمساعدتك فوراً في تصفح المذكرات ومعاينة *عيّنة PDF مجانية* قبل الدفع.\n"
    "💬 *إذا أردت التحدث معي مباشرة*، فقط أخبرني هنا (اكتب مثلاً « مباشر » أو « parler directement ») "
    "وسأرد عليك شخصياً.\n\n"
    "👇 *أو اختر الطور التعليمي للبدء فوراً :*"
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
    "github_repo": "",
    "github_branch": "main",
    "github_token": "",
    "render_deploy_hook_url": "",
}


def get_teacher_credit_line(matiere_id: str, cfg: Optional[Dict[str, Any]] = None, annee_id: str = "") -> str:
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
    icon = "👩‍🏫" if str(t.get("gender", "F")).upper() == "F" else "👨‍🏫"
    return f"{icon} *إعداد :* {t.get('name_ar', '')} ({t.get('role', '')})"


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

    def __init__(self):
        self.client = None
        self._catalog_mem_cache: Dict[str, Tuple[float, List[Dict[str, Any]]]] = {}
        self._panel_config_cache: Tuple[float, Dict[str, Any]] = (0.0, {})
        self._init_client()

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
        if not event_id:
            return True
        fs = self._require()
        safe_id = re.sub(r"[^A-Za-z0-9_.-]", "_", event_id)[:180]
        try:
            fs.collection("processed_webhook_events").document(safe_id).create({"processed_at": int(time.time())})
            return True
        except AlreadyExists:
            return False
        except Exception as e:
            logger.warning(f"Erreur dedupe Firestore: {e}")
            return True

    def get_setting(self, key: str, default: str = "") -> str:
        doc = self._require().collection("bot_settings").document(key).get()
        return str(doc.to_dict().get("value", default)) if doc.exists else default

    def set_setting(self, key: str, value: str) -> None:
        self._require().collection("bot_settings").document(key).set({"value": value, "updated_at": int(time.time())}, merge=True)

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
        if not force_refresh and self._panel_config_cache[1] and (now - self._panel_config_cache[0]) < 5.0:
            return dict(self._panel_config_cache[1])
        cfg = dict(DEFAULT_PANEL_CONFIG)
        cfg["admin_whatsapp"] = normalize_dz_phone(Config.ADMIN_WHATSAPP)
        if self.client is not None:
            try:
                doc = self.client.collection("bot_settings").document("panel_config").get()
                if doc.exists:
                    stored = doc.to_dict() or {}
                    for k, v in stored.items():
                        if k in cfg:
                            cfg[k] = v
            except Exception as e:
                logger.warning(f"Erreur lecture panel_config Firestore: {e}")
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
        self._panel_config_cache = (now, dict(cfg))
        return cfg

    def save_panel_config(self, updates: Dict[str, Any]) -> Dict[str, Any]:
        cfg = self.get_panel_config(force_refresh=True)
        for k, v in updates.items():
            if k in DEFAULT_PANEL_CONFIG:
                cfg[k] = v
        cfg["blacklist_phones"] = sorted({normalize_dz_phone(p) for p in (cfg.get("blacklist_phones") or []) if normalize_dz_phone(p)})
        cfg["admin_whatsapp"] = normalize_dz_phone(cfg.get("admin_whatsapp") or Config.ADMIN_WHATSAPP)
        cfg["updated_at"] = int(time.time())
        self._require().collection("bot_settings").document("panel_config").set(cfg, merge=True)
        self._panel_config_cache = (time.time(), dict(cfg))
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
        self._require().collection("user_sessions").document(norm).set(payload, merge=True)

    def unmute_phone(self, phone: str) -> None:
        norm = normalize_dz_phone(phone)
        self._require().collection("user_sessions").document(norm).set(
            {"muted_until": 0, "human_requested": False, "updated_at": int(time.time())}, merge=True
        )

    def list_recent_sessions(self, limit: int = 40) -> List[Dict[str, Any]]:
        if self.client is None:
            return []
        try:
            docs = (
                self.client.collection("user_sessions")
                .order_by("updated_at", direction=firestore.Query.DESCENDING)
                .limit(limit)
                .stream()
            )
            out = []
            for d in docs:
                item = d.to_dict() or {}
                item["phone"] = item.get("phone") or d.id
                out.append(item)
            return out
        except Exception as e:
            logger.warning(f"Erreur list_recent_sessions: {e}")
            return []

    # ---------- Catalogue Drive en Buckets (ultra économe en lectures Firestore) ----------
    def upsert_indexed_files(self, records: List[Dict[str, Any]]) -> int:
        if not records:
            return 0
        fs = self._require()
        buckets: Dict[str, List[Dict[str, Any]]] = {}
        for r in records:
            key = f"{r['cycle_id']}__{r['matiere_id']}"
            buckets.setdefault(key, []).append(r)

        now = int(time.time())
        batch = fs.batch()
        for bkey, flist in buckets.items():
            # Stockage compact (< 1 Mo par bucket)
            ref = fs.collection("drive_catalog_buckets").document(bkey)
            batch.set(ref, {"files": flist, "count": len(flist), "indexed_at": now})
            self._catalog_mem_cache[bkey] = (time.time(), flist)
        batch.commit()
        self.set_setting("indexed_files_total", str(self.count_indexed_files(force_recount=True)))
        return len(records)

    def count_indexed_files(self, force_recount: bool = False) -> int:
        if not force_recount:
            cached = self.get_setting("indexed_files_total", "")
            if cached.isdigit():
                return int(cached)
        total = 0
        for doc in self._require().collection("drive_catalog_buckets").stream():
            total += int((doc.to_dict() or {}).get("count", 0))
        return total

    def _get_bucket_files(self, cycle_id: str, matiere_id: str) -> List[Dict[str, Any]]:
        bkey = f"{cycle_id}__{matiere_id}"
        cached = self._catalog_mem_cache.get(bkey)
        if cached and (time.time() - cached[0]) < 900:  # Cache RAM 15 min
            return cached[1]
        doc = self._require().collection("drive_catalog_buckets").document(bkey).get()
        files = (doc.to_dict() or {}).get("files", []) if doc.exists else []
        self._catalog_mem_cache[bkey] = (time.time(), files)
        return files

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
        doc = self._require().collection("drive_zernio_preview_cache").document(drive_file_id).get()
        if not doc.exists:
            return None
        d = doc.to_dict() or {}
        if int(d.get("uploaded_at", 0)) > int(time.time()) - (max_age_days * 86400):
            return d.get("public_url", ""), d.get("filename", "")
        return None

    def set_cached_preview_url(self, drive_file_id: str, public_url: str, filename: str) -> None:
        self._require().collection("drive_zernio_preview_cache").document(drive_file_id).set(
            {"public_url": public_url, "filename": filename, "uploaded_at": int(time.time())}
        )

    def get_or_lock_preview_file(self, phone: str, lock_scope: str, candidate_files: List[Dict[str, Any]]) -> Tuple[Optional[Dict[str, Any]], int]:
        ref = self._require().collection("user_locked_previews").document(f"{phone}__{lock_scope}")
        doc = ref.get()
        if doc.exists:
            d = doc.to_dict() or {}
            new_cnt = int(d.get("request_count", 1)) + 1
            ref.update({"request_count": new_cnt})
            return {"file_id": d["file_id"], "file_name": d["file_name"]}, new_cnt
        if not candidate_files:
            return None, 1
        pool = [c for c in candidate_files if not str(c.get("file_id", "")).startswith(("DEMO_", "CURR_"))] or candidate_files
        chosen = random.choice(pool)
        ref.set({"phone": phone, "lock_scope": lock_scope, "file_id": chosen["file_id"], "file_name": chosen["file_name"], "request_count": 1, "created_at": int(time.time())})
        return {"file_id": chosen["file_id"], "file_name": chosen["file_name"]}, 1

    # ---------- Sessions ----------
    def get_session(self, phone: str, conversation_id: str = "") -> Dict[str, Any]:
        ref = self._require().collection("user_sessions").document(phone)
        doc = ref.get()
        now = int(time.time())
        if not doc.exists:
            sess = {
                "phone": phone, "conversation_id": conversation_id, "state": "WELCOME",
                "draft_item": {}, "cart": [], "email": "", "pending_order_id": 0,
                "reminder_stage": 0, "flash_discount_active": 0, "last_user_msg_at": now,
                "last_welcome_at": 0, "muted_until": 0, "human_requested": False,
                "human_requested_at": 0, "last_user_text": "", "updated_at": now,
            }
            ref.set(sess)
            sess["is_new_session"] = True
            return sess
        d = doc.to_dict() or {}
        conv_id = conversation_id or d.get("conversation_id", "")
        if conversation_id and conversation_id != d.get("conversation_id"):
            ref.update({"conversation_id": conversation_id})
        return {
            "phone": phone, "conversation_id": conv_id, "state": d.get("state", "WELCOME"),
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

    def update_session(
        self, phone: str, state: Optional[str] = None, draft_item: Optional[Dict[str, Any]] = None,
        cart: Optional[List[Dict[str, Any]]] = None, email: Optional[str] = None,
        conversation_id: Optional[str] = None, pending_order_id: Optional[int] = None,
        reset_reminder: bool = True, flash_discount_active: Optional[int] = None,
        last_welcome_at: Optional[int] = None, last_user_text: Optional[str] = None,
    ) -> None:
        cur = self.get_session(phone)
        now = int(time.time())
        updates: Dict[str, Any] = {
            "conversation_id": conversation_id or cur["conversation_id"],
            "state": state if state is not None else cur["state"],
            "draft_item": draft_item if draft_item is not None else cur["draft_item"],
            "cart": cart if cart is not None else cur["cart"],
            "email": email if email is not None else cur["email"],
            "pending_order_id": pending_order_id if pending_order_id is not None else cur["pending_order_id"],
            "reminder_stage": 0 if reset_reminder else cur["reminder_stage"],
            "flash_discount_active": flash_discount_active if flash_discount_active is not None else cur["flash_discount_active"],
            "last_user_msg_at": now if reset_reminder else cur["last_user_msg_at"],
            "last_welcome_at": last_welcome_at if last_welcome_at is not None else cur.get("last_welcome_at", 0),
            "last_user_text": last_user_text[:200] if last_user_text is not None else cur.get("last_user_text", ""),
            "updated_at": now,
        }
        self._require().collection("user_sessions").document(phone).set(updates, merge=True)

    # ---------- Relances (appelées par Cloud Scheduler -> POST /cron/relances) ----------
    def get_sessions_due_for_relance(self, force_all: bool = False) -> List[Tuple[Dict[str, Any], int]]:
        now = int(time.time())
        s1_sec, s2_sec = Config.RELANCE_STAGE_1_MINUTES * 60, Config.RELANCE_STAGE_2_MINUTES * 60
        window_24h = 23 * 3600 + 30 * 60
        due: List[Tuple[Dict[str, Any], int]] = []

        # Requête filtrée sur l'état (évite de lire toute la collection)
        q = self._require().collection("user_sessions").where("state", "in", ["PREVIEW_SHOWN", "SELECT_SUPPLEMENTS", "CART_MENU", "WAIT_RECEIPT"])
        for doc in q.stream():
            r = doc.to_dict() or {}
            stage = int(r.get("reminder_stage", 0))
            if stage >= 2 or not r.get("conversation_id"):
                continue
            elapsed = now - int(r.get("last_user_msg_at") or r.get("updated_at") or now)
            if elapsed > window_24h and not force_all:
                continue
            target = min(2, stage + 1) if force_all else (1 if stage == 0 and elapsed >= s1_sec else (2 if stage == 1 and elapsed >= s2_sec else 0))
            if target > 0:
                due.append((r, target))
        return due

    def mark_relance_stage_sent(self, phone: str, stage: int) -> None:
        now = int(time.time())
        fs = self._require()
        fs.collection("user_sessions").document(phone).update({"reminder_stage": stage, "updated_at": now})
        fs.collection("bot_settings").document("stats_counters").set({f"relance_stage_{stage}_sent": firestore.Increment(1)}, merge=True)

    def get_relance_stats(self) -> Dict[str, int]:
        fs = self._require()
        counters_doc = fs.collection("bot_settings").document("stats_counters").get()
        c = counters_doc.to_dict() if counters_doc.exists else {}
        return {
            "relance_stage_1_sent": int(c.get("relance_stage_1_sent", 0)),
            "relance_stage_2_sent": int(c.get("relance_stage_2_sent", 0)),
            "orders_delivered": int(c.get("orders_delivered", 0)),
            "support_actions_completed": int(c.get("support_actions_completed", 0)),
            "indexed_files": self.count_indexed_files(),
        }

    # ---------- Anti-fraude reçus ----------
    def is_receipt_already_used(self, receipt_hash: str, transaction_id: str) -> bool:
        fs = self._require()
        if fs.collection("used_receipts").document(receipt_hash).get().exists:
            return True
        if transaction_id and transaction_id != "UNKNOWN":
            safe_tx = re.sub(r"[^A-Za-z0-9_.-]", "_", transaction_id)[:120]
            if fs.collection("used_tx_ids").document(safe_tx).get().exists:
                return True
        return False

    def register_used_receipt(self, receipt_hash: str, transaction_id: str, order_id: int, phone: str) -> None:
        fs = self._require()
        now = int(time.time())
        fs.collection("used_receipts").document(receipt_hash).set({"order_id": order_id, "phone": phone, "tx": transaction_id, "created_at": now})
        if transaction_id and transaction_id != "UNKNOWN":
            safe_tx = re.sub(r"[^A-Za-z0-9_.-]", "_", transaction_id)[:120]
            fs.collection("used_tx_ids").document(safe_tx).set({"order_id": order_id, "phone": phone, "hash": receipt_hash, "created_at": now})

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
        order_id = self._next_order_id()
        self._require().collection("orders").document(str(order_id)).set(
            {
                "order_id": order_id, "phone": phone, "conversation_id": conversation_id, "email": email,
                "cart": cart, "total_dzd": total_dzd, "status": status, "receipt_url": receipt_url,
                "receipt_hash": receipt_hash, "transaction_id": transaction_id, "ai_report": ai_report,
                "cloned_folder_id": "", "cloned_folder_url": "", "cloned_files": [],
                "created_at": int(time.time()), "delivered_at": 0,
            }
        )
        return order_id

    def get_order(self, order_id: int) -> Optional[Dict[str, Any]]:
        doc = self._require().collection("orders").document(str(order_id)).get()
        return doc.to_dict() if doc.exists else None

    def get_latest_delivered_order(self, phone: str) -> Optional[Dict[str, Any]]:
        # Lit l'ID de la dernière commande livrée stocké sur la session (1 lecture, aucun index composite requis)
        sess_doc = self._require().collection("user_sessions").document(phone).get()
        if not sess_doc.exists:
            return None
        last_oid = int((sess_doc.to_dict() or {}).get("last_delivered_order_id", 0))
        return self.get_order(last_oid) if last_oid else None

    def update_order_email(self, order_id: int, email: str) -> None:
        self._require().collection("orders").document(str(order_id)).update({"email": email})

    def update_order_status(
        self, order_id: int, status: str, cloned_folder_id: str = "", cloned_folder_url: str = "",
        cloned_files: Optional[List[Dict[str, str]]] = None, phone: str = "",
    ) -> None:
        fs = self._require()
        updates: Dict[str, Any] = {"status": status}
        if status == "DELIVERED":
            updates["delivered_at"] = int(time.time())
        if cloned_folder_id:
            updates["cloned_folder_id"] = cloned_folder_id
            updates["cloned_folder_url"] = cloned_folder_url
        if cloned_files is not None:
            updates["cloned_files"] = cloned_files[:300]
        fs.collection("orders").document(str(order_id)).update(updates)
        if status == "DELIVERED":
            fs.collection("bot_settings").document("stats_counters").set({"orders_delivered": firestore.Increment(1)}, merge=True)
            if phone:
                fs.collection("user_sessions").document(phone).set({"last_delivered_order_id": order_id}, merge=True)

    def log_support_ticket(self, phone: str, order_id: int, request_text: str, action_taken: str, files_modified: int) -> None:
        fs = self._require()
        fs.collection("support_tickets").add(
            {"phone": phone, "order_id": order_id, "request_text": request_text[:500], "action_taken": action_taken, "files_modified": files_modified, "created_at": int(time.time())}
        )
        fs.collection("bot_settings").document("stats_counters").set({"support_actions_completed": firestore.Increment(1)}, merge=True)


db = FirestoreDatabase()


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
                fields="nextPageToken, files(id, name, mimeType)",
                pageSize=100, pageToken=page_token,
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

    def index_fiches_finales_folder(self) -> Dict[str, Any]:
        if not self.drive_service:
            return {"status": "skipped_no_drive_credentials", "indexed_files": db.count_indexed_files()}
        subject_folders = [
            s for s in self._list_children(Config.FICHES_FINALES_FOLDER_ID)
            if s.get("mimeType") == "application/vnd.google-apps.folder"
            and "corbeille" not in s["name"].lower() and "doublon" not in s["name"].lower()
        ]
        all_records: List[Dict[str, Any]] = []
        with ThreadPoolExecutor(max_workers=Config.INDEX_WORKERS) as pool:
            futures = {pool.submit(self._index_single_subject_folder, sf): sf["name"] for sf in subject_folders}
            for fut in as_completed(futures):
                try:
                    all_records.extend(fut.result())
                except Exception as e:
                    logger.error(f"[Erreur Index] {futures[fut]}: {e}")
        count = db.upsert_indexed_files(all_records)
        del all_records
        gc.collect()
        return {"status": "ok", "indexed_files": count}

    def _walk_year_subtree(
        self, folder_id: str, cycle_id: str, matiere_id: str, level_code: str,
        macro_unit: str, micro_seq: str, current_res_code: str,
        out_records: List[Dict[str, Any]], client=None,
    ) -> None:
        for child in self._list_children(folder_id, client=client):
            cname, cmime = child["name"].strip(), child.get("mimeType", "")
            if cmime == "application/vnd.google-apps.folder":
                m_res = re.match(r"^(0[0-7])\s*-", cname)
                if m_res:
                    self._walk_year_subtree(child["id"], cycle_id, matiere_id, level_code, macro_unit, micro_seq, m_res.group(1), out_records, client)
                elif not macro_unit:
                    self._walk_year_subtree(child["id"], cycle_id, matiere_id, level_code, cname, "", current_res_code, out_records, client)
                else:
                    self._walk_year_subtree(child["id"], cycle_id, matiere_id, level_code, macro_unit, cname, current_res_code, out_records, client)
            else:
                out_records.append(
                    {
                        "file_id": child["id"], "file_name": cname, "mime_type": cmime,
                        "cycle_id": cycle_id, "matiere_id": matiere_id, "level_code": level_code,
                        "macro_unit": macro_unit, "micro_seq": micro_seq,
                        "resource_code": self._detect_resource_code(cname, cmime, current_res_code),
                    }
                )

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

    def clone_pack_folder_for_client(
        self, order_id: int, phone: str, client_email: str, cart_items: List[Dict[str, Any]]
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

        def _copy_one(fmeta: Dict[str, Any], path_parts: Tuple[str, ...]) -> Optional[Dict[str, str]]:
            dest_folder_id = ensure_subfolder(path_parts)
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
                logger.warning(f"[Drive Clone] Échec copie {fmeta['file_id']}: {e}")
                return None

        with ThreadPoolExecutor(max_workers=Config.CLONE_WORKERS) as pool:
            for fut in as_completed([pool.submit(_copy_one, fm, pp) for fm, pp in tasks]):
                res = fut.result()
                if res:
                    cloned_files.append(res)

        if client_email:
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

    def send_delivery_email_with_clone_link(
        self, recipient_email: str, order_id: int, folder_url: str, cart_items: List[Dict[str, Any]], file_count: int
    ) -> bool:
        if not recipient_email or not Config.SMTP_USER:
            return True
        try:
            msg = EmailMessage()
            msg["Subject"] = f"✅ مجلدك الخاص جاهز للتعديل (الطلب #{order_id})"
            msg["From"] = f"{Config.SENDER_NAME} <{Config.SMTP_USER}>"
            msg["To"] = recipient_email
            items_html = "".join(f"<li><strong>{i['matiere_label']} ({i['annee_label']})</strong></li>" for i in cart_items)
            msg.set_content(f"تم تأكيد طلبك #{order_id}. رابط مجلدك (وضع محرر): {folder_url}")
            msg.add_alternative(
                f"<html lang='ar' dir='rtl'><body style='font-family:Tahoma,Arial;direction:rtl;'>"
                f"<h3>نسختك الخاصة جاهزة ({file_count} ملف)</h3><ul>{items_html}</ul>"
                f"<p><a href='{folder_url}' style='background:#0b8043;color:#fff;padding:10px 18px;border-radius:6px;text-decoration:none;'>📂 فتح مجلدك على Google Drive</a></p>"
                f"</body></html>",
                subtype="html",
            )
            with smtplib.SMTP_SSL(Config.SMTP_HOST, Config.SMTP_PORT) as server:
                server.login(Config.SMTP_USER, Config.SMTP_PASSWORD)
                server.send_message(msg)
            return True
        except Exception as e:
            logger.error(f"Erreur email SMTP: {e}")
            return False


drive_service = GoogleWorkspaceDeliveryAndSupportService()


# ==============================================================================
# 5. CATALOGUE HELPERS
# ==============================================================================
FORMULES_LABELS = {
    "type_gen_all_matieres_year": "🌟 حقيبة القسم الشاملة — كل المواد (Drive خاص)",
    "type_gen_all_matieres_unit": "📂 حقيبة القسم — فصل/وحدة كل المواد",
    "type_annee": "🌟 السنة كاملة (Word + Google Docs — كل الشعب)",
    "type_unite": "📂 وحدة / مشروع كامل",
    "type_sequence": "📄 مقطع تعلمي محدد",
    "type_megapack": "🔥 Mega-Pack كل مستويات الطور",
    "type_megapack_vip": "👑 Mega-Pack VIP شامل كل الإضافات",
    "type_standalone_supp": "📦 باقة الإضافات المستقلة",
}


def build_catalog_item(
    cycle_id: str, matiere_id: str, annee_id: str, type_id: str,
    selected_supplements: Optional[List[str]] = None, custom_note: str = "",
) -> Dict[str, Any]:
    if type_id in ("type_gen_all_matieres_year", "type_gen_all_matieres_unit"):
        matiere_id = "mat_all_ap"
    annee_obj = next((a for a in ANNEES_PAR_CYCLE.get(cycle_id, []) if a["id"] == annee_id), {"id": annee_id, "level_code": "4AP", "title": annee_id})
    supps = list(SUPPLEMENTS_CATALOG.keys()) if type_id == "type_megapack_vip" else list(selected_supplements or [])
    base_price = get_base_price_for_selection(cycle_id, matiere_id, annee_id, type_id)
    addon_unit = get_addon_unit_price(cycle_id, matiere_id, type_id)
    if type_id == "type_standalone_supp":
        total_item_price, base_price = max(1, len(supps)) * addon_unit, 0
    elif type_id == "type_megapack_vip":
        total_item_price = base_price
    else:
        total_item_price = base_price + (len(supps) * addon_unit)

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
        "price_dzd": total_item_price, "custom_note": custom_note,
        "requires_custom_text": type_id in ("type_unite", "type_sequence", "type_gen_all_matieres_unit") and not custom_note,
        "custom_prompt_type": "UNITE" if type_id in ("type_unite", "type_gen_all_matieres_unit") else ("SEQUENCE" if type_id == "type_sequence" else None),
    }


def get_exact_titles_and_locked_preview(phone: str, item: Dict[str, Any]) -> Tuple[List[str], Optional[Dict[str, Any]], int]:
    indexed_files = db.query_indexed_files(
        item["cycle_id"], item["matiere_id"], item["level_code"],
        item.get("allowed_resource_codes") or ["02"], item.get("custom_note", ""),
    )
    titles = [f["file_name"] for f in indexed_files] if indexed_files else [f"[{item['level_code']}] مذكرات الدروس والأنشطة قابلة للتعديل"]
    locked_file, req_count = db.get_or_lock_preview_file(phone, f"{item['cycle_id']}__{item['matiere_id']}", indexed_files)
    return titles, locked_file, req_count


# ==============================================================================
# 6. ASSISTANT IA (VENTE + VISION IMAGE/PDF + SAV API)
# ==============================================================================
class SmartTeacherAIAssistant:
    def __init__(self):
        self.gemini_client = genai.Client(api_key=Config.GEMINI_API_KEY) if (GEMINI_AVAILABLE and Config.GEMINI_API_KEY) else None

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

    def _build_sales_prompt(self, session: Dict[str, Any]) -> str:
        cfg_t = db.get_panel_config() if db.client is not None else DEFAULT_PANEL_CONFIG
        t_roster = ", ".join(f"{SUBJECT_METADATA.get(k, {}).get('title', k)}: {v.get('name_ar', '')}" for k, v in (cfg_t.get("subject_teachers") or DEFAULT_SUBJECT_TEACHERS).items())
        return f"""أنت المساعد الآلي الخاص بـ Madame Ilhem BOUCHERIT (الأستاذة إلهام بوشريط). كل مادة أعدّها أستاذ(ة) مختصّ يتعاون معنا: {t_roster}.

        أنت مساعد مبيعات بيداغوجي ذكي للأساتذة في الجزائر. أجب في سطرين فقط (< 220 حرفاً) بالعربية.
        التسليم يتم بنسخة مجلد Google Drive خاصة بالأستاذ بصلاحية محرر + خدمة عملاء ذكية تعدّل ملفاته تلقائياً.
        الأسعار: ثانوي {Config.LYCEE_YEAR_DZD} دج | متوسط {Config.COLLEGE_YEAR_DZD} دج | ابتدائي كل المواد {Config.PRIMAIRE_GEN_ALL_MATIERES_YEAR_DZD} دج (مادة {Config.PRIMAIRE_YEAR_DZD} دج).
        الدفع: BaridiMob RIP {Config.CCP_RIP} | CCP {Config.CCP_COMPTE} | {Config.CCP_TITULAIRE}.
        الحالة: {session.get('state')} | الاختيار: {json.dumps(session.get('draft_item', {}), ensure_ascii=False)}.
        أرجع JSON فقط: {{"reply_ar": "...", "detected_cycle_id": null, "detected_matiere_id": null, "detected_annee_id": null, "detected_type_id": null, "wants_support": false, "needs_human_admin": false}}
        """

    async def answer_teacher_question_or_intent(self, user_text: str, session: Dict[str, Any]) -> Dict[str, Any]:
        raw = await self._generate_with_gemini_fallback([self._build_sales_prompt(session), f"رسالة الأستاذ: {user_text}"])
        if raw:
            try:
                return json.loads(raw)
            except Exception:
                pass
        return {"reply_ar": "مرحباً أستاذ(ة)! اختر من الأزرار أسفله لمعاينة العينة المجانية أو خدمة العملاء.", "needs_human_admin": False}

    async def understand_voice_note(self, audio_bytes: bytes, mime_type: str, session: Dict[str, Any]) -> Dict[str, Any]:
        raw = await self._generate_with_gemini_fallback([genai_types.Part.from_bytes(data=audio_bytes, mime_type=mime_type), self._build_sales_prompt(session) + "\nاستمع للرسالة الصوتية وأرجع JSON."])
        if raw:
            try:
                return json.loads(raw)
            except Exception:
                pass
        return {"reply_ar": "🎤 استلمنا رسالتك الصوتية! اضغط على الأزرار أسفله 👇", "needs_human_admin": False}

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
        raw = await self._generate_with_gemini_fallback([prompt])
        if raw:
            try:
                return json.loads(raw)
            except Exception:
                pass
        return {"action": "escalate_admin", "replacements": [], "reply_ar": "تم تحويل طلبك للمشرف البيداغوجي."}


ai_assistant = SmartTeacherAIAssistant()


# ==============================================================================
# 7. CLIENT ZERNIO WHATSAPP API v1
# ==============================================================================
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
        self._mark_bot_outbound(conversation_id)
        if not conversation_id:
            return None
        payload["accountId"] = self.account_id
        headers = {**self.headers, "Idempotency-Key": str(uuid.uuid4())}
        try:
            resp = await self.http.post(f"{self.base_url}/inbox/conversations/{conversation_id}/messages", headers=headers, json=payload)
            if resp.status_code >= 400:
                logger.error(f"Erreur Zernio ({resp.status_code}): {resp.text[:400]}")
                return None
            return resp.json()
        except Exception as e:
            logger.error(f"Exception Zernio: {e}")
            return None

    async def send_text(self, conversation_id: str, body: str) -> None:
        await self._post_message(conversation_id, {"message": body[:4096], "linkPreview": False})

    async def send_reply_buttons(
        self, conversation_id: str, body_text: str, buttons: List[Tuple[str, str]],
        attachment_url: Optional[str] = None, attachment_type: Optional[str] = None, attachment_name: Optional[str] = None,
    ) -> None:
        payload: Dict[str, Any] = {
            "message": body_text[:1024], "linkPreview": False,
            "buttons": [{"type": "postback", "title": t[:20], "payload": bid} for bid, t in buttons[:3]],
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
        formatted_rows = [{k: v for k, v in {"id": r["id"], "title": r["title"][:24], "description": r.get("description", "")[:72]}.items() if v} for r in rows[:10]]
        interactive: Dict[str, Any] = {
            "type": "list", "body": {"text": body_text[:1024]},
            "action": {"button": button_label[:20], "sections": [{"title": section_title[:24], "rows": formatted_rows}]},
        }
        if header_text:
            interactive["header"] = {"type": "text", "text": header_text[:60]}
        if footer_text:
            interactive["footer"] = {"text": footer_text[:60]}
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
COMMON_DOMAIN_TYPOS = {"@gamil.com": "@gmail.com", "@gmial.com": "@gmail.com", "@gmai.com": "@gmail.com"}


def extract_and_fix_email(raw_text: str) -> Optional[str]:
    cleaned = re.sub(r"\s*@\s*", "@", raw_text.strip().lower())
    cleaned = re.sub(r"\s*\.\s*", ".", cleaned)
    match = EMAIL_EXTRACT_REGEX.search(cleaned)
    if not match:
        return None
    email = match.group(0)
    for wrong, right in COMMON_DOMAIN_TYPOS.items():
        if email.endswith(wrong):
            email = email[: -len(wrong)] + right
            break
    return email


def compute_cart_pricing(cart: List[Dict[str, Any]], flash_discount_active: int = 0) -> Tuple[int, int, int]:
    subtotal = sum(int(item.get("price_dzd", 0)) for item in cart)
    discount = 0
    if len(cart) >= 2 and Config.MULTI_PACK_DISCOUNT_PCT > 0:
        discount += int(round(subtotal * (Config.MULTI_PACK_DISCOUNT_PCT / 100.0), -1))
    if flash_discount_active and Config.RELANCE_FLASH_DISCOUNT_PCT > 0:
        discount += int(round((subtotal - discount) * (Config.RELANCE_FLASH_DISCOUNT_PCT / 100.0), -1))
    return subtotal, discount, max(0, subtotal - discount)


def format_payment_box_ar(total_net: int, discount: int = 0) -> str:
    disc = f" *(بعد خصم -{discount} دج 🎁)*" if discount > 0 else ""
    return f"💳 *المبلغ المطلوب : {total_net} دج*{disc}\n• *BaridiMob RIP :*\n`{Config.CCP_RIP}`\n• *CCP :* `{Config.CCP_COMPTE}` — *{Config.CCP_TITULAIRE}*"


def format_cart_summary_ar(cart: List[Dict[str, Any]], flash_discount_active: int = 0) -> str:
    if not cart:
        return "🛒 سلة المشتريات فارغة."
    lines = ["🛍️ *سلة طلباتك (نسخة Google Drive خاصة — وضع محرر) :*"]
    for idx, item in enumerate(cart, 1):
        supps = item.get("selected_supplements", [])
        lines.append(f"*{idx}.* {item['matiere_label']} ({item['annee_label']}){f' (+{len(supps)} إضافات)' if supps else ''} — *{item['price_dzd']} دج*")
    _, discount, total_net = compute_cart_pricing(cart, flash_discount_active)
    lines.append("\n" + format_payment_box_ar(total_net, discount))
    return "\n".join(lines)


def _prepend_ai(prefix: str, body: str) -> str:
    return f"🤖 {prefix.strip()}\n\n{body}" if prefix else body


async def send_welcome_menu(phone: str, conv_id: str, ai_prefix: str = "") -> None:
    now = int(time.time())
    db.update_session(phone, state="SELECT_CYCLE", draft_item={}, conversation_id=conv_id, last_welcome_at=now)
    cfg = db.get_panel_config()
    welcome_txt = str(cfg.get("welcome_message") or DEFAULT_WELCOME_MESSAGE).strip()
    has_order = db.get_latest_delivered_order(phone) is not None
    extra = "\n🛠️ _للتعديل على ملفاتك المسلمة سابقاً، اكتب « خدمة العملاء »._" if has_order else ""
    await wa.send_reply_buttons(
        conv_id,
        _prepend_ai(ai_prefix, f"{welcome_txt}{extra}"),
        [("cycle_primaire", "🏫 الطور الابتدائي"), ("cycle_moyen", "📘 الطور المتوسط"), ("cycle_lycee", "🎓 الطور الثانوي")],
    )


async def send_support_menu(phone: str, conv_id: str, ai_prefix: str = "") -> None:
    order = db.get_latest_delivered_order(phone)
    db.update_session(phone, state="SUPPORT_MODE", conversation_id=conv_id)
    if not order:
        await wa.send_reply_buttons(
            conv_id, _prepend_ai(ai_prefix, "🛠️ *خدمة العملاء*\nلم نجد مجلداً مسلّماً بعد على هذا الرقم. اكتب سؤالك أو تصفح المذكرات :"),
            [("act_new_search", "🛍️ تصفح المذكرات"), ("act_help_human", "👨🏫 المشرف البشري")],
        )
        return
    await wa.send_reply_buttons(
        conv_id,
        _prepend_ai(
            ai_prefix,
            f"🛠️ *خدمة العملاء الذكية — الطلب #{order['order_id']}*\n📂 مجلدك الخاص : {order['cloned_folder_url']}\n\n"
            f"✍️ *اكتب التعديل الذي تريده وسأطبّقه تلقائياً على ملفاتك* (تغيير اسم الأستاذ/المؤسسة، إضافة نص، أو إضافة بريد محرر آخر) :",
        ),
        [("sav_resend_link", "📂 رابط مجلدي"), ("act_help_human", "👨🏫 المشرف البشري"), ("act_new_search", "🏠 القائمة الرئيسية")],
    )


async def send_primaire_profile_menu(conv_id: str, ai_prefix: str = "") -> None:
    await wa.send_reply_buttons(
        conv_id,
        _prepend_ai(ai_prefix, f"🏫 *الطور الابتدائي — اختر تخصصك :*\n• *أستاذ قسم:* كل المواد بـ *{Config.PRIMAIRE_GEN_ALL_MATIERES_YEAR_DZD} دج* (أو مادة {Config.PRIMAIRE_YEAR_DZD} دج).\n• *متخصص:* فرنسية/أمازيغية {Config.PRIMAIRE_SPEC_FR_4AP_5AP_DZD} دج | إنجليزية {Config.PRIMAIRE_SPEC_EN_3AP_5AP_DZD} دج."),
        [("ap_prof_generaliste", "👨🏫 أستاذ قسم (عربية)"), ("ap_prof_specialiste", "🧑🏫 أستاذ متخصص"), ("act_new_search", "🔙 رجوع")],
    )


async def send_primaire_generaliste_annee_menu(conv_id: str, ai_prefix: str = "") -> None:
    await wa.send_list_menu(conv_id, _prepend_ai(ai_prefix, "📅 *اختر القسم (1AP إلى 5AP) :*"), "اختر القسم", "أقسام الابتدائي", ANNEES_PAR_CYCLE["cycle_primaire"][:5])


async def send_primaire_generaliste_scope_menu(conv_id: str, annee_id: str, ai_prefix: str = "") -> None:
    lvl = annee_id.replace("an_", "").upper()
    t_credit = get_teacher_credit_line("mat_all_ap", db.get_panel_config(), annee_id=annee_id)
    t_line = f"\n{t_credit}" if t_credit else ""
    await wa.send_reply_buttons(
        conv_id, _prepend_ai(ai_prefix, f"🎒 *قسم {lvl} — اختر الباقة :*{t_line}\n• 🌟 كل المواد: *{Config.PRIMAIRE_GEN_ALL_MATIERES_YEAR_DZD} دج* | 📂 فصل: *{Config.PRIMAIRE_GEN_ALL_MATIERES_UNIT_DZD} دج* | 📚 مادة: *{Config.PRIMAIRE_YEAR_DZD} دج*"),
        [("ap_gen_all_year", f"🌟 كل المواد {Config.PRIMAIRE_GEN_ALL_MATIERES_YEAR_DZD}دج"[:20]), ("ap_gen_all_unit", f"📂 فصل {Config.PRIMAIRE_GEN_ALL_MATIERES_UNIT_DZD}دج"[:20]), ("ap_gen_single_mat", f"📚 مادة {Config.PRIMAIRE_YEAR_DZD}دج"[:20])],
    )


async def send_primaire_generaliste_single_matiere_menu(conv_id: str, level_code: str) -> None:
    mat_ids = PRIMAIRE_GENERALISTE_MATIERES_BY_LEVEL.get(level_code.upper(), PRIMAIRE_GENERALISTE_MATIERES_BY_LEVEL["4AP"])
    rows = [{"id": mid, "title": SUBJECT_METADATA[mid]["title"][:24], "description": f"السنة {Config.PRIMAIRE_YEAR_DZD} دج"} for mid in mat_ids if mid in SUBJECT_METADATA]
    await wa.send_list_menu(conv_id, f"اختر المادة لقسم *{level_code}* :", "اختر المادة", f"مواد {level_code}", rows)


async def send_primaire_specialiste_matiere_menu(conv_id: str) -> None:
    rows = [
        {"id": "mat_francais", "title": "اللغة الفرنسية (4AP+5AP)", "description": f"{Config.PRIMAIRE_SPEC_FR_4AP_5AP_DZD} دج"},
        {"id": "mat_anglais", "title": "اللغة الإنجليزية (3AP-5AP)", "description": f"{Config.PRIMAIRE_SPEC_EN_3AP_5AP_DZD} دج"},
        {"id": "mat_eps", "title": "التربية البدنية EPS", "description": f"{Config.PRIMAIRE_SPEC_EPS_1AP_5AP_DZD} دج"},
        {"id": "mat_amazigh", "title": "اللغة الأمازيغية (4AP+5AP)", "description": f"{Config.PRIMAIRE_SPEC_BER_4AP_5AP_DZD} دج"},
    ]
    await wa.send_list_menu(conv_id, "📚 *اختر مادتك المتخصصة :*", "اختر المادة", "المواد المتخصصة", rows)


async def send_pole_matiere_list(conv_id: str, pole_id: str) -> None:
    mat_ids = LYCEE_POLES.get(pole_id) or MOYEN_POLES.get(pole_id) or []
    rows = [{"id": mid, "title": SUBJECT_METADATA[mid]["title"][:24], "description": "نسخة Drive قابلة للتعديل"} for mid in mat_ids if mid in SUBJECT_METADATA]
    await wa.send_list_menu(conv_id, "👇 *اختر مادتك التدريسية :*", "اختر المادة", "المواد المتوفرة", rows)


async def send_matiere_menu(conv_id: str, cycle_id: str, ai_prefix: str = "") -> None:
    if cycle_id == "cycle_primaire":
        await send_primaire_profile_menu(conv_id, ai_prefix)
    elif cycle_id == "cycle_lycee":
        await wa.send_reply_buttons(conv_id, _prepend_ai(ai_prefix, "🎓 *الطور الثانوي — اختر ميدان مادتك :*"), [("pole_lycee_sc", "🔬 علوم وتكنولوجيا"), ("pole_lycee_lit", "📚 آداب/فلسفة/تسيير"), ("pole_lycee_lang", "🌍 اللغات الأجنبية")])
    else:
        await wa.send_reply_buttons(conv_id, _prepend_ai(ai_prefix, "📘 *الطور المتوسط — اختر ميدان مادتك :*"), [("pole_moyen_fond", "📘 عربية/علوم/اجتماعيات"), ("pole_moyen_lang_spe", "🌍 لغات/إعلام/بدنية"), ("act_new_search", "🔙 رجوع")])


async def send_annee_menu(conv_id: str, cycle_id: str, matiere_id: str = "", ai_prefix: str = "") -> None:
    annees = get_annees_for_primaire_specialiste(matiere_id) if (cycle_id == "cycle_primaire" and matiere_id in PRIMAIRE_SPECIALISTE_MATIERES) else ANNEES_PAR_CYCLE.get(cycle_id, [])
    await wa.send_list_menu(conv_id, _prepend_ai(ai_prefix, "📅 *اختر المستوى الدراسي أو الحقيبة الشاملة :*"), "اختر المستوى", "المستويات", annees)


async def send_formule_pricing_menu(conv_id: str, cycle_id: str, matiere_id: str, annee_id: str, ai_prefix: str = "") -> None:
    matiere_label = SUBJECT_METADATA.get(matiere_id, {}).get("title", "")
    annee_obj = next((a for a in ANNEES_PAR_CYCLE.get(cycle_id, []) if a["id"] == annee_id), {"title": annee_id})
    if annee_id.startswith("an_megapack"):
        mp, vip = get_base_price_for_selection(cycle_id, matiere_id, annee_id, "type_megapack"), get_base_price_for_selection(cycle_id, matiere_id, annee_id, "type_megapack_vip")
        await wa.send_reply_buttons(conv_id, _prepend_ai(ai_prefix, f"🔥 *Mega-Pack {matiere_label}* — الشامل: *{mp} دج* | 👑 VIP: *{vip} دج*"), [("type_megapack", f"🔥 الشامل {mp}دج"[:20]), ("type_megapack_vip", f"👑 VIP {vip}دج"[:20]), ("act_new_search", "🔄 تغيير")])
        return
    rows = [
        {"id": "type_annee", "title": f"🌟 السنة كاملة ({get_base_price_for_selection(cycle_id, matiere_id, annee_id, 'type_annee')} دج)"[:24], "description": "نسخة Drive خاصة قابلة للتعديل"},
        {"id": "type_unite", "title": f"📂 وحدة / مشروع ({get_base_price_for_selection(cycle_id, matiere_id, annee_id, 'type_unite')} دج)"[:24], "description": "وحدة كاملة من اختيارك"},
        {"id": "type_sequence", "title": f"📄 مقطع محدد ({get_base_price_for_selection(cycle_id, matiere_id, annee_id, 'type_sequence')} دج)"[:24], "description": "مقطع تعلمي محدد"},
        {"id": "type_megapack", "title": f"🔥 كل المستويات ({get_base_price_for_selection(cycle_id, matiere_id, annee_id, 'type_megapack')} دج)"[:24], "description": "Mega-Pack كل مستويات الطور"},
        {"id": "type_standalone_supp", "title": f"📦 إضافات فقط ({Config.ADDON_STANDALONE_DZD} دج)"[:24], "description": "اختبارات / TD-TP / PowerPoint"},
    ]
    t_credit = get_teacher_credit_line(matiere_id, db.get_panel_config(), annee_id=annee_id)
    t_line = f"\n{t_credit}" if t_credit else ""
    await wa.send_list_menu(conv_id, _prepend_ai(ai_prefix, f"🎯 *{matiere_label} — {annee_obj['title']}*{t_line}\n👇 اختر الصيغة لعرض الفهرس + عينة PDF مجانية :"), "اختر الصيغة", "الصيغ", rows)


async def send_custom_unit_or_sequence_prompt(conv_id: str, item: Dict[str, Any]) -> None:
    if item.get("custom_prompt_type", "UNITE") == "UNITE":
        await wa.send_reply_buttons(conv_id, f"📂 *اختر رقم الوحدة / الفصل ({item['price_dzd']} دج) أو اكتبه :*", [("qunit_1", "📂 الوحدة 1"), ("qunit_2", "📂 الوحدة 2"), ("qunit_3", "📂 الوحدة 3")])
    else:
        await wa.send_reply_buttons(conv_id, f"📄 *اختر رقم المقطع ({item['price_dzd']} دج) أو اكتبه :*", [("qseq_1", "📄 المقطع 1"), ("qseq_2", "📄 المقطع 2"), ("qseq_3", "📄 المقطع 3")])


async def send_supplements_upsell_menu(phone: str, conv_id: str, item: Dict[str, Any]) -> None:
    db.update_session(phone, state="SELECT_SUPPLEMENTS", draft_item=item, conversation_id=conv_id)
    addon_price, selected = item["addon_unit_price_dzd"], item.get("selected_supplements", [])
    rows = [{"id": f"toggle_{sid}", "title": f"{'✅ ' if sid in selected else '➕ '}{smeta['short_btn']} (+{addon_price}دج)"[:24], "description": smeta["desc"][:72]} for sid, smeta in SUPPLEMENTS_CATALOG.items()]
    if len(selected) < 3 and item["type_id"] != "type_standalone_supp":
        rows.append({"id": "supp_add_all_3", "title": f"🔥 الثلاثة معاً (+{addon_price * 3}دج)"[:24], "description": "الاختبارات + TD/TP + PowerPoint"})
    rows.append({"id": "supp_done_continue", "title": f"⚡ تأكيد والدفع ({item['price_dzd']}دج)"[:24], "description": "المتابعة الفورية للدفع"})
    await wa.send_list_menu(conv_id, f"🧩 *الإضافات الاختيارية* — *{item['matiere_label']}*\n💰 الإجمالي: *{item['price_dzd']} دج*", "إضافة / دفع", f"كل إضافة +{addon_price} دج", rows)


async def send_preview_and_confirm_buttons(phone: str, conv_id: str, item: Dict[str, Any], ai_prefix: str = "") -> None:
    db.update_session(phone, state="PREVIEW_SHOWN", draft_item=item, conversation_id=conv_id)
    titles, locked_file, req_count = get_exact_titles_and_locked_preview(phone, item)
    total_files_count = len(titles)
    shown_titles = titles[:7]
    titles_block = "\n".join(f"• `{t[:52]}`" for t in shown_titles)
    more_line = f"\n_... و +{total_files_count - len(shown_titles)} ملفاً آخر داخل مجلدك الخاص!_" if total_files_count > len(shown_titles) else ""
    lock_note = "\n🔒 _عينة مجانية واحدة لكل أستاذ._" if req_count > 1 else ""
    body_text = _prepend_ai(
        ai_prefix,
        f"📂 *حقيبتك جاهزة ({total_files_count} ملف في نسخة Drive خاصة بك)*\n🎯 {item['matiere_label']} — {item['annee_label']}\n{get_teacher_credit_line(item.get('matiere_id', ''), db.get_panel_config(), annee_id=item.get('annee_id', ''))}\n💰 *السعر : {item['price_dzd']} دج*\n\n📋 *عينة من الفهرس :*\n{titles_block}{more_line}{lock_note}\n\n👆 *أعلاه عينة PDF مجانية (الصفحة 1).* اضغط « ⚡ شراء الآن » :",
    )
    preview_url, preview_name = (None, "")
    if locked_file:
        preview_url, preview_name = await wa.get_or_upload_preview_pdf_url(locked_file["file_id"], locked_file["file_name"])
    await wa.send_reply_buttons(
        conv_id, body_text,
        [("act_buy_now", f"⚡ شراء الآن {item['price_dzd']}دج"[:20]), ("act_edit_supps", "➕ اختبارات/PPTX"), ("act_add_cart", "🛒 أضف للسلة")],
        attachment_url=preview_url, attachment_type="file" if preview_url else None, attachment_name=preview_name if preview_url else None,
    )


async def send_cart_menu(phone: str, conv_id: str, cart: List[Dict[str, Any]], ai_prefix: str = "") -> None:
    sess = db.get_session(phone, conv_id)
    summary = _prepend_ai(ai_prefix, format_cart_summary_ar(cart, sess.get("flash_discount_active", 0)))
    if not cart:
        await wa.send_reply_buttons(conv_id, summary, [("act_add_more", "➕ اختيار مذكرات")])
        return
    await wa.send_reply_buttons(conv_id, f"{summary}\n\n👇 *أكمل طلبك الآن :*", [("act_checkout", "⚡ تأكيد والدفع"), ("act_add_more", "➕ إضافة باقة"), ("act_clear_cart", "🗑️ إفراغ السلة")])


async def send_payment_instructions(phone: str, conv_id: str, cart: List[Dict[str, Any]], banner: str = "") -> None:
    sess = db.get_session(phone, conv_id)
    _, discount, total_dzd = compute_cart_pricing(cart, sess.get("flash_discount_active", 0))
    db.update_session(phone, state="WAIT_RECEIPT", cart=cart, draft_item={}, conversation_id=conv_id)
    prefix = f"{banner}\n\n" if banner else ""
    email_note = f"✅ بريدك المحفوظ للمجلد : `{sess['email']}`" if sess.get("email") else "📧 *اكتب بريدك Gmail* لتفعيل صلاحية التعديل على نسختك الخاصة من المجلد."
    await wa.send_reply_buttons(
        conv_id,
        f"{prefix}💳 *الخطوة الأخيرة — الدفع وإنشاء مجلدك الخاص ({total_dzd} دج)*\n\n{format_payment_box_ar(total_dzd, discount)}\n\n📸 *أرسل صورة أو ملف PDF لوصل الدفع هنا مباشرة.*\n{email_note}",
        [("act_view_cart", "🛍️ تعديل السلة"), ("act_help_human", "🆘 مساعدة")],
    )


async def re_prompt_current_step_buttons(phone: str, conv_id: str, session: Dict[str, Any], ai_prefix: str = "") -> None:
    state, draft, cart = session.get("state", "WELCOME"), session.get("draft_item", {}), session.get("cart", [])
    if state == "SUPPORT_MODE":
        await send_support_menu(phone, conv_id, ai_prefix)
    elif state == "PAID_WAIT_EMAIL":
        await wa.send_text(conv_id, _prepend_ai(ai_prefix, "📧 أرسل بريدك Gmail لإنشاء نسختك الخاصة من المجلد وتفعيل وضع المحرر فوراً."))
    elif state == "SELECT_MATIERE" and draft.get("cycle_id"):
        await send_matiere_menu(conv_id, draft["cycle_id"], ai_prefix)
    elif state == "SELECT_ANNEE" and draft.get("cycle_id"):
        await send_annee_menu(conv_id, draft["cycle_id"], draft.get("matiere_id", ""), ai_prefix)
    elif state == "SELECT_AP_GEN_SCOPE" and draft.get("annee_id"):
        await send_primaire_generaliste_scope_menu(conv_id, draft["annee_id"], ai_prefix)
    elif state == "SELECT_TYPE" and draft.get("cycle_id") and draft.get("matiere_id") and draft.get("annee_id"):
        await send_formule_pricing_menu(conv_id, draft["cycle_id"], draft["matiere_id"], draft["annee_id"], ai_prefix)
    elif state == "WAIT_CUSTOM_TEXT" and draft:
        await send_custom_unit_or_sequence_prompt(conv_id, draft)
    elif state == "SELECT_SUPPLEMENTS" and draft.get("sku"):
        await send_supplements_upsell_menu(phone, conv_id, draft)
    elif state == "PREVIEW_SHOWN" and draft.get("sku"):
        await wa.send_reply_buttons(conv_id, _prepend_ai(ai_prefix, f"👇 لإتمام طلب *{draft.get('matiere_label')}* ({draft.get('price_dzd')} دج) :"), [("act_buy_now", f"⚡ شراء الآن {draft.get('price_dzd')}دج"[:20]), ("act_edit_supps", "➕ إضافات"), ("act_add_cart", "🛒 أضف للسلة")])
    elif state == "CART_MENU" and cart:
        await send_cart_menu(phone, conv_id, cart, ai_prefix)
    elif state == "WAIT_RECEIPT" and cart:
        await send_payment_instructions(phone, conv_id, cart, banner=f"🤖 {ai_prefix}" if ai_prefix else "")
    else:
        await send_welcome_menu(phone, conv_id, ai_prefix)


# ==============================================================================
# 9. LIVRAISON CLONAGE DRIVE + VISION REÇU + SAV IA
# ==============================================================================
async def finalize_clone_delivery_for_order(order_id: int, client_email: str) -> None:
    order = db.get_order(order_id)
    if not order or order["status"] == "DELIVERED":
        return
    phone = order["phone"]
    conv_id = order["conversation_id"] or db.get_session(phone).get("conversation_id", "")
    cart = order["cart"]
    db.update_order_email(order_id, client_email)

    folder_id, folder_url, cloned_files = await asyncio.to_thread(
        drive_service.clone_pack_folder_for_client, order_id, phone, client_email, cart
    )
    if not folder_id:
        await wa.send_text(conv_id, f"✅ تم تأكيد الدفع #{order_id} وحفظ بريدك `{client_email}`. سيقوم المشرف بتفعيل رابط مجلدك خلال لحظات.")
        admin_conv = db.get_admin_conversation_id()
        if admin_conv:
            await wa.send_text(admin_conv, f"⚠️ فشل النسخ الآلي للطلب #{order_id} ({client_email} / +{phone}).")
        return

    db.update_order_status(order_id, "DELIVERED", cloned_folder_id=folder_id, cloned_folder_url=folder_url, cloned_files=cloned_files, phone=phone)
    db.update_session(phone, state="WELCOME", draft_item={}, cart=[], email=client_email, pending_order_id=0, flash_discount_active=0, conversation_id=conv_id)

    await asyncio.to_thread(drive_service.send_delivery_email_with_clone_link, client_email, order_id, folder_url, cart, len(cloned_files))
    await wa.send_reply_buttons(
        conv_id,
        f"🎉 *تم تأكيد الدفع وإنشاء نسختك الخاصة (الطلب #{order_id}) !*\n\n"
        f"📂 *رابط مجلدك الخاص ({len(cloned_files)} ملف) :*\n{folder_url}\n\n"
        f"✍️ تم تفعيل صلاحية *التعديل (Éditeur)* على بريدك : `{client_email}`.\n"
        f"🛠️ لتعديل أي اسم أو مؤسسة أو نص داخل ملفاتك تلقائياً، اضغط *خدمة العملاء* :",
        [("act_open_support", "🛠️ خدمة العملاء/تعديل"), ("act_add_more", "🏠 القائمة الرئيسية")],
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
        await wa.send_text(conv_id, f"🎉 *تم تأكيد وصل الدفع بنجاح (الطلب #{order_id}) !*\n\n📧 *أرسل بريدك الإلكتروني (Gmail) الآن* لإنشاء نسختك الخاصة وتفعيل صلاحية التعديل (Éditeur) فوراً 👇")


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
        await wa.send_text(conv_id, "⚠️ تعذر قراءة الوصل (صورة أو PDF). يرجى إعادة إرساله بوضوح.")
        return

    receipt_hash = hashlib.sha256(media_bytes).hexdigest()
    ai_report = await ai_assistant.verify_receipt_media(media_bytes, mime_type, total_dzd)
    is_pdf = mime_type == "application/pdf" or media_bytes[:4] == b"%PDF"
    del media_bytes
    gc.collect()
    tx_id = str(ai_report.get("transaction_id", "UNKNOWN")).strip()

    if db.is_receipt_already_used(receipt_hash, tx_id):
        await wa.send_text(conv_id, "❌ هذا الوصل مستخدم مسبقاً. يرجى إرسال وصل الدفع الجديد الخاص بطلبك.")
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
            await wa.send_text(admin_conv, f"🤖 تحقق آلي ({ai_report.get('document_format')}) #{order_id} | +{phone} | {total_dzd} دج")
        return

    db.update_session(phone, state="WAITING_ADMIN_APPROVAL", pending_order_id=order_id, conversation_id=conv_id)
    await wa.send_text(conv_id, "⏳ تم استلام الوصل! جاري التأكيد اليدوي السريع لتفعيل مجلدك الخاص هنا.")
    admin_conv = db.get_admin_conversation_id()
    cfg_notif = db.get_panel_config()
    if admin_conv and cfg_notif.get("notify_receipt_hybrid", True):
        badge = "✅ مقبول IA" if is_valid_ai else "⚠️ مراجعة يدوية"
        caption = f"🔔 *طلب #{order_id}* ({badge} — {ai_report.get('document_format', 'MEDIA')})\n👤 +{phone} | 💰 {total_dzd} دج (المقروء: {ai_report.get('detected_amount_dzd', 0)} دج)\n🏦 RIP: {'نعم' if ai_report.get('receiver_rip_match') else 'لا'} | TX: `{tx_id}`"
        await wa.send_media_with_buttons(
            admin_conv, attachment_url, "file" if is_pdf else "image", caption,
            buttons=[(f"admin_ok_{order_id}", "✅ تأكيد وإنشاء المجلد"), (f"admin_ko_{order_id}", "❌ رفض الوصل")],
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
        await wa.send_reply_buttons(conv_id, f"📂 *رابط مجلدك (#{order['order_id']}) :*\n{order['cloned_folder_url']}\n📧 المحرر : `{order['email']}`", [("act_open_support", "🛠️ تعديل آخر"), ("act_new_search", "🏠 القائمة الرئيسية")])
        return

    if action == "escalate_admin":
        db.log_support_ticket(phone, order["order_id"], client_text, action, 0)
        admin_conv = db.get_admin_conversation_id()
        if admin_conv:
            await wa.send_text(admin_conv, f"🛠️ *طلب SAV #{order['order_id']}*\n👤 +{phone} ({order['email']})\n📂 {order['cloned_folder_url']}\n💬 {client_text}")
        await wa.send_reply_buttons(conv_id, f"✅ {reply_ar or 'تم تحويل طلبك للمشرف وسيتواصل معك قريباً.'}", [("act_new_search", "🏠 القائمة الرئيسية")])
        return

    if action in ("replace_text_all", "replace_text_file", "append_text_file", "rename_file", "grant_editor_email"):
        mod_count, mod_names = await asyncio.to_thread(drive_service.execute_client_modification, order, plan)
        db.log_support_ticket(phone, order["order_id"], client_text, action, mod_count)
        if mod_count > 0:
            preview = "\n".join(f"• `{n[:50]}`" for n in mod_names[:6])
            extra = f"\n_... و +{mod_count - 6} ملفات أخرى._" if mod_count > 6 else ""
            await wa.send_reply_buttons(conv_id, f"✅ *تم التعديل تلقائياً ({mod_count} عنصر) !*\n{reply_ar}\n\n{preview}{extra}\n\n📂 {order['cloned_folder_url']}", [("act_open_support", "🛠️ تعديل آخر"), ("act_new_search", "🏠 القائمة الرئيسية")])
        else:
            await wa.send_reply_buttons(conv_id, f"⚠️ لم أجد النص أو الملف المطلوب بدقة.\n{reply_ar}\nمثال: غيّر « الاسم القديم » إلى « أ. أحمد »", [("act_help_human", "👨🏫 المشرف"), ("act_new_search", "🏠 القائمة الرئيسية")])
        return

    db.log_support_ticket(phone, order["order_id"], client_text, "answer_only", 0)
    await send_support_menu(phone, conv_id, ai_prefix=reply_ar)


async def execute_relance_for_session(sess: Dict[str, Any], stage: int) -> None:
    phone, conv_id = sess["phone"], sess.get("conversation_id", "")
    if not conv_id:
        return
    draft, cart = sess.get("draft_item", {}), sess.get("cart", [])
    db.mark_relance_stage_sent(phone, stage)
    active = cart if cart else ([draft] if draft.get("sku") else [])
    if not active:
        return
    pack_desc = f"*{active[0].get('matiere_label', '')} ({active[0].get('annee_label', '')})*"
    _, discount, total_net = compute_cart_pricing(active, sess.get("flash_discount_active", 0))
    if stage == 1:
        await wa.send_reply_buttons(conv_id, f"👋 مجلدك الخاص لـ {pack_desc} جاهز للتفعيل الفوري!\n\n{format_payment_box_ar(total_net, discount)}\n\n📸 أرسل الوصل (صورة أو PDF) + بريدك Gmail هنا :", [("act_buy_now", f"⚡ الدفع ({total_net}دج)"[:20]), ("act_edit_supps", "➕ إضافات"), ("act_help_human", "🆘 مساعدة")])
    elif stage == 2:
        disc_total = int(round(total_net * (1.0 - Config.RELANCE_FLASH_DISCOUNT_PCT / 100.0), -1))
        await wa.send_reply_buttons(conv_id, f"🎁 *تخفيض فوري -{Config.RELANCE_FLASH_DISCOUNT_PCT}% قبل انتهاء الحجز!*\nاحصل على مجلد {pack_desc} بـ *{disc_total} دج فقط* بدلاً من ~{total_net} دج~ :", [("act_claim_flash_discount", f"🎁 تفعيل ({disc_total}دج)"[:20]), ("act_help_human", "🆘 سؤال")])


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


def _resolve_deterministic_action(text_body: str, state: str) -> str:
    """Résout sans latence ni IA les réponses texte ou libellés de boutons (corrige la boucle cycle secondaire)."""
    t = re.sub(r"\s+", " ", (text_body or "").strip().lower())
    if not t:
        return ""
    # 1. Demande explicite de parler directement à Madame Ilhem
    if _is_human_handoff_request(t):
        return "act_help_human"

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
    for pid, pinfo in {**LYCEE_POLES, **MOYEN_POLES}.items():
        title_clean = re.sub(r"[^\w\u0600-\u06FF ]+", "", pinfo.get("title", "")).strip().lower()
        if title_clean and title_clean in t:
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


async def _trigger_human_handoff(phone: str, conv_id: str, state: str, text_body: str, cfg: Dict[str, Any]) -> None:
    pause_h = float(cfg.get("human_pause_hours", 24))
    db.mute_phone(phone, hours=pause_h, human_requested=True, note=text_body)
    await wa.send_text(
        conv_id,
        "👩‍🏫 تم تحويل رسالتك مباشرة إلى *Madame Ilhem BOUCHERIT (الأستاذة إلهام بوشريط)*، "
        "وتم إيقاف الرد الآلي مؤقتاً في هذه المحادثة حتى ترد عليك شخصياً في أقرب وقت إن شاء الله.\n\n"
        "_Merci, votre demande a bien été transmise à Madame Ilhem BOUCHERIT qui vous répondra personnellement._",
    )
    if cfg.get("notify_human_requests", True):
        admin_conv = db.get_admin_conversation_id()
        if admin_conv:
            snippet = (text_body or "Bouton contact direct")[:180]
            await wa.send_text(
                admin_conv,
                f"🙋‍♀️ *طلب تواصل مباشر مع Madame Ilhem*\n👤 الرقم: +{phone}\n📍 المرحلة: `{state}`\n💬 الرسالة: {snippet}",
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

    # Auto-pause si réponse manuelle (outbound non généré par le bot)
    if message.get("direction") == "outbound" or metadata.get("standby") is True:
        if (
            message.get("direction") == "outbound"
            and cfg.get("auto_pause_on_manual_reply", True)
            and conv_id
            and not wa.is_recent_bot_outbound(conv_id)
        ):
            target_phone = _normalize_phone(conversation.get("participantId") or "")
            if target_phone:
                db.mute_phone(target_phone, hours=float(cfg.get("human_pause_hours", 24)), note="Réponse manuelle")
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
                await wa.send_text(conv_id, f"⚙️ Mode paiement : *{parts[1].upper()}*")
                return
        if text_body.lower().startswith("/bot"):
            parts = text_body.lower().split()
            if len(parts) >= 2 and parts[1] in ("on", "off"):
                db.save_panel_config({"bot_enabled": parts[1] == "on"})
                await wa.send_text(conv_id, f"🤖 Bot : *{parts[1].upper()}*")
                return
        if text_body.lower().startswith("/index"):
            res = await asyncio.to_thread(drive_service.index_fiches_finales_folder)
            await wa.send_text(conv_id, f"✅ Indexation Firestore: `{res['status']}` — *{res['indexed_files']} fichiers*")
            return
        if text_body.lower().startswith("/relance"):
            due_list = db.get_sessions_due_for_relance(force_all=True)
            for sess, stg in due_list:
                await execute_relance_for_session(sess, stg)
            await wa.send_text(conv_id, f"🚀 Relance envoyée à *{len(due_list)}* prospects.")
            return
        if text_body.lower().startswith("/stats"):
            st = db.get_relance_stats()
            await wa.send_text(conv_id, f"📊 *Stats v4.8 (Panel + Firestore) :*\n• Bot actif: *{'OUI' if cfg.get('bot_enabled') else 'NON'}*\n• Mode: `{cfg.get('trigger_mode')}`\n• Relances (30m / 18h): *{st['relance_stage_1_sent']}* / *{st['relance_stage_2_sent']}*\n• Commandes livrées: *{st['orders_delivered']}*\n• Actions SAV IA: *{st['support_actions_completed']}*\n• Fichiers Drive indexés: *{st['indexed_files']}*")
            return
        if clicked_id.startswith("admin_ok_"):
            order_id = int(clicked_id.replace("admin_ok_", ""))
            order = db.get_order(order_id)
            if order:
                db.register_used_receipt(order["receipt_hash"], order["transaction_id"], order_id, order["phone"])
                await trigger_post_payment_flow(order_id)
                await wa.send_text(conv_id, f"✅ الطلب #{order_id} مؤكد وتم تفعيل التسليم.")
            return
        if clicked_id.startswith("admin_ko_"):
            order_id = int(clicked_id.replace("admin_ko_", ""))
            order = db.get_order(order_id)
            if order:
                db.update_order_status(order_id, "REJECTED")
                db.update_session(order["phone"], state="WAIT_RECEIPT")
                if order.get("conversation_id"):
                    await wa.send_text(order["conversation_id"], "❌ تعذر تأكيد الوصل. يرجى إعادة إرساله بوضوح.")
                await wa.send_text(conv_id, f"❌ تم رفض الوصل #{order_id}.")
            return
        return

    # ---------- A2. GARDE-FOUS PANEL (ON/OFF, BLACKLIST, PAUSE HUMAINE, MODE MOTS-CLÉS) ----------
    if not cfg.get("bot_enabled", True):
        return
    if phone in set(cfg.get("blacklist_phones") or []):
        return

    session = db.get_session(phone, conv_id)
    now = int(time.time())
    if text_body:
        db.update_session(phone, conversation_id=conv_id, reset_reminder=False, last_user_text=text_body)

    # Si conversation en pause humaine (Madame Ilhem a pris la main), silence total sauf commande explicite "menu"
    if int(session.get("muted_until", 0)) > now:
        if text_body.lower() not in {"menu", "القائمة", "/menu"} and clicked_id != "act_new_search":
            return
        db.unmute_phone(phone)

    state, draft, cart = session["state"], session["draft_item"], session["cart"]

    # Résolution déterministe avant tout appel IA (corrige la boucle "cycle secondaire" & détecte demande humain)
    if not clicked_id and text_body:
        inferred_id = _resolve_deterministic_action(text_body, state)
        if inferred_id:
            clicked_id = inferred_id

    # Demande explicite de parler directement à Madame Ilhem BOUCHERIT (prioritaire à toute étape)
    if clicked_id == "act_help_human":
        await _trigger_human_handoff(phone, conv_id, state, text_body, cfg)
        return

    # Filtre anti-contacts personnels (mode keywords_only)
    is_in_active_funnel = state not in ("WELCOME",) and (now - int(session.get("last_user_msg_at", 0))) < 48 * 3600
    if cfg.get("trigger_mode", "keywords_only") == "keywords_only" and not is_in_active_funnel and not clicked_id:
        if not _matches_trigger_keywords(text_body, cfg.get("trigger_keywords") or DEFAULT_TRIGGER_KEYWORDS):
            # Silence complet pour les contacts personnels hors sujet
            return

    # ---------- B. PARCOURS ENSEIGNANT & SAV ----------
    if state == "PAID_WAIT_EMAIL" and text_body and not clicked_id:
        extracted_email = extract_and_fix_email(text_body)
        if extracted_email and session.get("pending_order_id"):
            await finalize_clone_delivery_for_order(session["pending_order_id"], extracted_email)
            return
        await wa.send_text(conv_id, "📧 أرسل بريدك Gmail بشكل صحيح (مثال: `nom@gmail.com`) لإنشاء مجلدك فوراً.")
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
        await send_payment_instructions(phone, conv_id, cart, banner=f"🎉 *تم تفعيل تخفيض -{Config.RELANCE_FLASH_DISCOUNT_PCT}% بنجاح!*")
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
        elif att_url and (cart or draft.get("sku")):
            await handle_receipt_submission(phone, conv_id, att_url, platform_msg_id, session, caption_text=text_body)
            return

    if state == "WAIT_RECEIPT" and text_body and not clicked_id:
        extracted_email = extract_and_fix_email(text_body)
        if extracted_email:
            db.update_session(phone, email=extracted_email, conversation_id=conv_id)
            await wa.send_text(conv_id, f"✅ تم حفظ بريدك `{extracted_email}` (لوضع المحرر). أرسل الآن صورة أو PDF وصل الدفع لإنشاء مجلدك فوراً 📸")
            return

    # Menu d'accueil explicite OU première salutation avec cooldown anti-répétition
    explicit_menu_cmd = text_body.lower() in {"menu", "start", "القائمة", "بداية", "/menu"} or clicked_id in ("act_new_search", "act_add_more")
    greeting_words = {"bonjour", "salut", "salam", "السلام", "سلام", "مرحبا", "السلام عليكم"}
    cooldown_sec = float(cfg.get("menu_cooldown_hours", 12)) * 3600
    last_welcome_at = int(session.get("last_welcome_at", 0))
    can_send_welcome = (now - last_welcome_at) >= cooldown_sec

    if explicit_menu_cmd:
        await send_welcome_menu(phone, conv_id)
        return
    if text_body.lower() in greeting_words:
        if can_send_welcome:
            await send_welcome_menu(phone, conv_id)
        return

    if clicked_id in CYCLES:
        db.update_session(phone, state="SELECT_MATIERE", draft_item={"cycle_id": clicked_id}, conversation_id=conv_id)
        await send_matiere_menu(conv_id, clicked_id)
        return
    if clicked_id in LYCEE_POLES or clicked_id in MOYEN_POLES:
        await send_pole_matiere_list(conv_id, clicked_id)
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
        if cycle_id == "cycle_primaire" and draft.get("ap_profile") == "generaliste" and draft.get("annee_id"):
            db.update_session(phone, state="SELECT_TYPE", draft_item=draft, conversation_id=conv_id)
            await send_formule_pricing_menu(conv_id, cycle_id, clicked_id, draft["annee_id"])
            return
        db.update_session(phone, state="SELECT_ANNEE", draft_item=draft, conversation_id=conv_id)
        await send_annee_menu(conv_id, cycle_id, clicked_id)
        return
    if clicked_id.startswith("an_"):
        cycle_id = draft.get("cycle_id", "cycle_moyen")
        draft["annee_id"] = clicked_id
        if cycle_id == "cycle_primaire" and draft.get("ap_profile") == "generaliste" and not draft.get("matiere_id"):
            db.update_session(phone, state="SELECT_AP_GEN_SCOPE", draft_item=draft, conversation_id=conv_id)
            await send_primaire_generaliste_scope_menu(conv_id, clicked_id)
            return
        db.update_session(phone, state="SELECT_TYPE", draft_item=draft, conversation_id=conv_id)
        await send_formule_pricing_menu(conv_id, cycle_id, draft.get("matiere_id", "mat_arabe"), clicked_id)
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
        await send_welcome_menu(phone, conv_id, ai_prefix="🗑️ تم إفراغ السلة.")
        return
    if clicked_id == "act_checkout":
        if not cart:
            await send_welcome_menu(phone, conv_id)
            return
        await send_payment_instructions(phone, conv_id, cart)
        return

    if text_body and not clicked_id:
        ai_res = await ai_assistant.answer_teacher_question_or_intent(text_body, session)
        if ai_res.get("wants_support"):
            await handle_support_message(phone, conv_id, text_body)
            return
        await _handle_ai_response_and_route(phone, conv_id, session, ai_res, cfg)
        return

    # Anti-boucle : si message non reconnu (sticker, réaction...) et menu déjà envoyé récemment, silence !
    if state in ("WELCOME", "SELECT_CYCLE") and (not can_send_welcome or cfg.get("silent_on_off_topic", True)):
        return
    await re_prompt_current_step_buttons(phone, conv_id, session)


async def _handle_ai_response_and_route(
    phone: str, conv_id: str, session: Dict[str, Any], ai_res: Dict[str, Any], cfg: Dict[str, Any]
) -> None:
    ai_reply = str(ai_res.get("reply_ar") or "")[:260]
    # Zéro spam notifications pour les prospects Ads : on ne notifie l'admin QUE si le contact demande explicitement un humain.
    draft = session.get("draft_item", {})
    if ai_res.get("detected_cycle_id") in CYCLES:
        draft["cycle_id"] = ai_res["detected_cycle_id"]
    if ai_res.get("detected_matiere_id") in SUBJECT_METADATA:
        draft["matiere_id"] = ai_res["detected_matiere_id"]
    if ai_res.get("detected_annee_id"):
        draft["annee_id"] = ai_res["detected_annee_id"]

    det_type = ai_res.get("detected_type_id")
    if draft.get("cycle_id") and draft.get("matiere_id") and draft.get("annee_id") and det_type in FORMULES_LABELS:
        item = build_catalog_item(draft["cycle_id"], draft["matiere_id"], draft["annee_id"], det_type)
        if item["requires_custom_text"]:
            db.update_session(phone, state="WAIT_CUSTOM_TEXT", draft_item=item, conversation_id=conv_id)
            await send_custom_unit_or_sequence_prompt(conv_id, item)
        else:
            await send_preview_and_confirm_buttons(phone, conv_id, item, ai_prefix=ai_reply)
        return
    if draft.get("cycle_id") and draft.get("matiere_id") and draft.get("annee_id"):
        db.update_session(phone, state="SELECT_TYPE", draft_item=draft, conversation_id=conv_id)
        await send_formule_pricing_menu(conv_id, draft["cycle_id"], draft["matiere_id"], draft["annee_id"], ai_prefix=ai_reply)
        return
    if draft.get("cycle_id") and draft.get("matiere_id"):
        db.update_session(phone, state="SELECT_ANNEE", draft_item=draft, conversation_id=conv_id)
        await send_annee_menu(conv_id, draft["cycle_id"], draft["matiere_id"], ai_prefix=ai_reply)
        return
    if ai_res.get("detected_cycle_id") in CYCLES and session.get("state") in ("WELCOME", "SELECT_CYCLE"):
        db.update_session(phone, state="SELECT_MATIERE", draft_item=draft, conversation_id=conv_id)
        await send_matiere_menu(conv_id, ai_res["detected_cycle_id"], ai_prefix=ai_reply)
        return

    # Anti-boucle : éviter de renvoyer le 1er menu en boucle si déjà envoyé récemment
    now = int(time.time())
    cooldown_sec = float(cfg.get("menu_cooldown_hours", 12)) * 3600
    last_welcome_at = int(session.get("last_welcome_at", 0))
    if session.get("state") in ("WELCOME", "SELECT_CYCLE") and (now - last_welcome_at) < cooldown_sec:
        if cfg.get("silent_on_off_topic", True):
            return
        if ai_reply:
            await wa.send_text(conv_id, ai_reply)
        return
    await re_prompt_current_step_buttons(phone, conv_id, session, ai_prefix=ai_reply)


# ==============================================================================
# 11. APPLICATION FASTAPI (CLOUD RUN + CLOUD SCHEDULER)
# ==============================================================================
@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Démarrage Bot WhatsApp v4.6 (Firebase Cloud Run + Firestore)")
    yield
    await wa.close()


app = FastAPI(title="WhatsApp EduGen Bot v4.6 (Cloud Run + Firestore)", version="4.8.0", lifespan=lifespan)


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
    _verify_cron_secret(x_cron_secret, secret)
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


@app.get("/health")
async def health_check():
    return {
        "status": "healthy",
        "version": "4.8.0-panel-deploy-firestore",
        "firestore_connected": db.client is not None,
        "zernio_configured": bool(Config.ZERNIO_API_KEY and Config.ZERNIO_ACCOUNT_ID),
        "clone_parent_folder_configured": bool(Config.CLIENT_CLONES_PARENT_FOLDER_ID),
        "stats": db.get_relance_stats() if db.client is not None else {},
    }



# ==============================================================================
# 12. PANEL D'ADMINISTRATION WEB INTÉGRÉ (/admin) — RÉGLAGES, ÉQUIPE & PUSH CODE
# ==============================================================================
def _get_panel_password() -> str:
    return (Config.ADMIN_PANEL_PASSWORD or Config.CRON_SECRET or "edugen-admin").strip()


def _make_panel_cookie_token() -> str:
    pw = _get_panel_password()
    return hmac.new(pw.encode("utf-8"), b"edugen-admin-session-v48", hashlib.sha256).hexdigest()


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
    branch = (cfg.get("github_branch") or Config.GITHUB_BRANCH or "main").strip()
    return token, repo, branch


ADMIN_LOGIN_HTML = """<!DOCTYPE html>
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
  <h1>🎛️ Panel EduGen Bot v4.8</h1>
  <p>Madame Ilhem BOUCHERIT — Contrôle & Déploiement</p>
  __ERR__
  <input type="password" name="password" placeholder="Mot de passe du panel" required autofocus>
  <button type="submit">Se connecter</button>
</form></body></html>"""


ADMIN_DASHBOARD_HTML = r"""<!DOCTYPE html>
<html lang="fr"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Panel Bot WhatsApp v4.8 — Madame Ilhem BOUCHERIT</title>
<style>
  :root{--bg:#0f172a;--card:#1e293b;--border:#334155;--text:#e2e8f0;--muted:#94a3b8;--accent:#10b981;--danger:#ef4444;--warn:#f59e0b;--blue:#3b82f6}
  *{box-sizing:border-box} body{font-family:system-ui,-apple-system,sans-serif;background:var(--bg);color:var(--text);margin:0;padding:16px}
  .wrap{max-width:1060px;margin:0 auto}
  header{display:flex;flex-wrap:wrap;justify-content:space-between;align-items:center;gap:12px;margin-bottom:14px}
  h1{font-size:21px;margin:0} .sub{color:var(--muted);font-size:13px}
  .tabs{display:flex;gap:8px;margin-bottom:16px;flex-wrap:wrap}
  .tab{padding:9px 16px;border-radius:10px;border:1px solid var(--border);background:var(--card);color:var(--text);cursor:pointer;font-weight:600;font-size:14px}
  .tab.active{background:var(--accent);color:#052e16;border-color:var(--accent)}
  .panel{display:none} .panel.active{display:block}
  .grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(310px,1fr));gap:16px}
  .card{background:var(--card);border:1px solid var(--border);border-radius:14px;padding:18px;margin-bottom:16px}
  .card h2{font-size:15px;margin:0 0 12px;color:#fff;display:flex;align-items:center;gap:8px}
  label{display:block;font-size:13px;color:#cbd5e1;margin:10px 0 5px}
  input[type=text],input[type=password],input[type=number],select,textarea{width:100%;padding:10px;border-radius:8px;border:1px solid #475569;background:#0f172a;color:#fff;font-size:14px;font-family:inherit}
  textarea{min-height:90px;resize:vertical}
  textarea.code{font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:12.5px;min-height:360px;line-height:1.45}
  .row{display:flex;align-items:center;justify-content:space-between;gap:10px;padding:8px 0;border-bottom:1px solid #263449}
  .row:last-child{border-bottom:0}
  .switch{display:flex;align-items:center;gap:8px;cursor:pointer;font-size:14px}
  .switch input{width:18px;height:18px;accent-color:var(--accent)}
  .btn{padding:10px 16px;border:0;border-radius:10px;font-weight:700;cursor:pointer;font-size:14px}
  .btn-primary{background:var(--accent);color:#052e16}
  .btn-blue{background:var(--blue);color:#fff}
  .btn-sec{background:#334155;color:#fff}
  .btn-danger{background:var(--danger);color:#fff}
  .btn-sm{padding:5px 10px;font-size:12px;border-radius:7px}
  .badge{display:inline-block;padding:3px 9px;border-radius:999px;font-size:12px;font-weight:700}
  .b-on{background:#064e3b;color:#6ee7b7} .b-off{background:#7f1d1d;color:#fca5a5} .b-warn{background:#78350f;color:#fde68a}
  table{width:100%;border-collapse:collapse;font-size:13px}
  th,td{text-align:left;padding:8px;border-bottom:1px solid #263449;vertical-align:middle}
  th{color:var(--muted);font-weight:600}
  #toast{position:fixed;bottom:18px;right:18px;background:#10b981;color:#052e16;padding:12px 18px;border-radius:10px;font-weight:700;display:none;box-shadow:0 10px 25px rgba(0,0,0,.4);z-index:999}
</style></head><body>
<div class="wrap">
  <header>
    <div>
      <h1>🎛️ Panel WhatsApp Bot EduGen v4.8</h1>
      <div class="sub">Madame Ilhem BOUCHERIT — Contrôle, Équipe Pédagogique & Déploiement Code</div>
    </div>
    <div style="display:flex;gap:8px;flex-wrap:wrap">
      <button class="btn btn-sec" onclick="indexDrive()">📂 Indexer Drive</button>
      <button class="btn btn-primary" onclick="saveConfig()">💾 Enregistrer</button>
      <a href="/admin/logout" class="btn btn-sec" style="text-decoration:none">Déconnexion</a>
    </div>
  </header>

  <div class="tabs">
    <button class="tab active" onclick="showTab('tab_main', this)">⚙️ Contrôle & Discussions</button>
    <button class="tab" onclick="showTab('tab_teachers', this)">👩‍🏫 Équipe Pédagogique & Features</button>
    <button class="tab" onclick="showTab('tab_code', this)">🚀 Push Code & Déploiement</button>
  </div>

  <!-- TAB 1: CONTRÔLE & DISCUSSIONS -->
  <div id="tab_main" class="panel active">
    <div class="grid">
      <div class="card">
        <h2>⚡ Contrôle Global & Anti-Contacts Persos</h2>
        <div class="row">
          <label class="switch"><input type="checkbox" id="bot_enabled"> <b>Bot actif (ON / OFF)</b></label>
          <span id="status_badge" class="badge b-on">ACTIF</span>
        </div>
        <label>Mode de déclenchement</label>
        <select id="trigger_mode">
          <option value="keywords_only">🔒 Mots-clés / Pubs uniquement (protège vos contacts)</option>
          <option value="all_except_blacklist">🌍 Tous les nouveaux contacts (sauf Blacklist)</option>
        </select>
        <label>Mode paiement</label>
        <select id="payment_mode">
          <option value="auto">🤖 AUTO (validation IA + livraison directe)</option>
          <option value="hybrid">✋ HYBRID (validation manuelle admin)</option>
        </select>
        <div class="row"><label class="switch"><input type="checkbox" id="relances_enabled"> Relances automatiques (30 min / 18 h)</label></div>
        <div class="row"><label class="switch"><input type="checkbox" id="silent_on_off_topic"> Silence si message hors-tunnel (anti-boucle)</label></div>
        <div class="row"><label class="switch"><input type="checkbox" id="auto_pause_on_manual_reply"> Auto-pause si je réponds manuellement</label></div>
      </div>

      <div class="card">
        <h2>🔔 Notifications & Cooldown Anti-Répétition</h2>
        <div class="row"><label class="switch"><input type="checkbox" id="notify_human_requests"> 🙋‍♀️ Notifier quand un contact demande Madame Ilhem directement</label></div>
        <div class="row"><label class="switch"><input type="checkbox" id="notify_ads_prospects"> 📣 Notifier pour chaque nouveau prospect Ads (OFF recommandé)</label></div>
        <div class="row"><label class="switch"><input type="checkbox" id="notify_receipt_hybrid"> 💳 Notifier les reçus à valider (mode HYBRID)</label></div>
        <label>Numéro WhatsApp Admin (ex: 213556622244)</label>
        <input type="text" id="admin_whatsapp" placeholder="213556622244">
        <div style="display:grid;grid-template-columns:1fr 1fr;gap:10px">
          <div><label>Cooldown menu (heures)</label><input type="number" id="menu_cooldown_hours" min="0" max="168"></div>
          <div><label>Pause humaine (heures)</label><input type="number" id="human_pause_hours" min="1" max="720"></div>
        </div>
      </div>

      <div class="card">
        <h2>👋 Salutation Personnelle (Madame Ilhem BOUCHERIT)</h2>
        <label>Message d'accueil (éditable en direct)</label>
        <textarea id="welcome_message" dir="auto" style="min-height:160px"></textarea>
      </div>

      <div class="card">
        <h2>🚫 Blacklist & Mots-Clés</h2>
        <label>Blacklist — Un numéro par ligne (ex: 0555123456)</label>
        <textarea id="blacklist_phones" placeholder="0555123456&#10;213661000000"></textarea>
        <label>Mots-clés déclencheurs (séparés par des virgules)</label>
        <textarea id="trigger_keywords" dir="auto"></textarea>
      </div>
    </div>

    <div class="card">
      <h2>💬 Discussions Récentes & Demandes Humain <button class="btn btn-sec btn-sm" style="margin-left:auto" onclick="loadAll()">🔄 Actualiser</button></h2>
      <div style="overflow-x:auto">
        <table>
          <thead><tr><th>Numéro</th><th>Étape</th><th>Dernier message</th><th>Statut Bot</th><th>Actions</th></tr></thead>
          <tbody id="sessions_body"><tr><td colspan="5" style="color:#94a3b8">Chargement...</td></tr></tbody>
        </table>
      </div>
    </div>
  </div>

  <!-- TAB 2: ÉQUIPE PÉDAGOGIQUE & FEATURE FLAGS -->
  <div id="tab_teachers" class="panel">
    <div class="card">
      <h2>🧩 Feature Flags (Effet immédiat, sans redéploiement)</h2>
      <div class="row"><label class="switch"><input type="checkbox" id="show_teacher_credits"> 👩‍🏫 Afficher le nom de l'enseignant(e) collaborateur(trice) sur chaque matière</label></div>
      <div class="row"><label class="switch"><input type="checkbox" id="ai_assistant_enabled"> 🤖 Assistant IA Gemini actif pour questions libres</label></div>
    </div>
    <div class="card">
      <h2>👩‍🏫 Équipe Pédagogique Collaboratrice (Femmes en langues, Hommes en sciences, Amazigh berbère)</h2>
      <div style="overflow-x:auto">
        <table>
          <thead><tr><th>Matière</th><th>Genre</th><th>Nom (Arabe)</th><th>Nom (Français)</th><th>Spécialité affichée</th></tr></thead>
          <tbody id="teachers_body"></tbody>
        </table>
      </div>
    </div>
  </div>

  <!-- TAB 3: PUSH CODE & DÉPLOIEMENT GITHUB -> RENDER -->
  <div id="tab_code" class="panel">
    <div class="grid">
      <div class="card">
        <h2>🔗 Connexion GitHub & Render Deploy Hook</h2>
        <label>Dépôt GitHub (owner/repo)</label>
        <input type="text" id="github_repo" placeholder="shems28/moudakirat">
        <label>Branche</label>
        <input type="text" id="github_branch" placeholder="main">
        <label>GitHub Personal Access Token (scope repo) — laisser vide si déjà configuré dans Render</label>
        <input type="password" id="github_token" placeholder="ghp_... (masqué après sauvegarde)">
        <label>Render Deploy Hook URL (optionnel — pour forcer un redéploiement en 1 clic)</label>
        <input type="text" id="render_deploy_hook_url" placeholder="https://api.render.com/deploy/srv-...">
        <div style="display:flex;gap:8px;margin-top:12px;flex-wrap:wrap">
          <button class="btn btn-primary" onclick="saveConfig()">💾 Sauvegarder Config GitHub</button>
          <button class="btn btn-blue" onclick="triggerRenderDeploy()">🔄 Forcer Redeploy Render</button>
        </div>
      </div>

      <div class="card">
        <h2>📜 Derniers Commits GitHub (Rollback 1 clic)</h2>
        <button class="btn btn-sec btn-sm" onclick="loadCommits()" style="margin-bottom:10px">🔄 Charger l'historique</button>
        <div id="commits_box" style="font-size:13px;color:#94a3b8">Cliquez sur « Charger l'historique » pour voir les commits récents.</div>
      </div>
    </div>

    <div class="card">
      <h2>📝 Éditeur & Push Direct vers GitHub (Validation syntaxe Python automatique)</h2>
      <div style="display:flex;gap:10px;flex-wrap:wrap;align-items:end;margin-bottom:10px">
        <div style="flex:1;min-width:220px">
          <label>Fichier cible dans le dépôt</label>
          <input type="text" id="code_file_path" value="whatsapp_edugen_bot_zernio.py">
        </div>
        <button class="btn btn-sec" onclick="loadCodeFromGithub()">📥 Charger depuis GitHub</button>
        <label class="btn btn-sec" style="margin:0;cursor:pointer">📤 Importer fichier local <input type="file" id="code_file_upload" style="display:none" onchange="readLocalFile(this)"></label>
      </div>
      <textarea id="code_editor" class="code" placeholder="Chargez le fichier depuis GitHub ou importez un fichier .py local..."></textarea>
      <div style="display:flex;gap:10px;margin-top:10px;flex-wrap:wrap;align-items:center">
        <input type="text" id="commit_message" style="flex:1;min-width:220px" placeholder="Message de commit (ex: Update v4.8 features via webpanel)">
        <button class="btn btn-sec" onclick="validateCode()">🧪 Tester Syntaxe</button>
        <button class="btn btn-primary" onclick="pushCodeToGithub()">🚀 Commit & Push (Auto-Deploy Render)</button>
      </div>
    </div>
  </div>
</div>
<div id="toast"></div>

<script>
let CURRENT_TEACHERS = {};
let SUBJECT_LABELS = {};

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

function renderTeachers(){
  const tbody=document.getElementById('teachers_body');
  const keys=Object.keys(CURRENT_TEACHERS);
  tbody.innerHTML=keys.map(k=>{
    const t=CURRENT_TEACHERS[k]||{};
    const label=SUBJECT_LABELS[k]||k;
    return `<tr data-mat="${k}">
      <td><b>${label}</b><br><code style="color:#94a3b8;font-size:11px">${k}</code></td>
      <td><select class="t-gender" style="width:72px"><option value="F" ${t.gender==='F'?'selected':''}>👩‍🏫 F</option><option value="M" ${t.gender==='M'?'selected':''}>👨‍🏫 M</option></select></td>
      <td><input type="text" class="t-ar" dir="rtl" value="${(t.name_ar||'').replace(/"/g,'&quot;')}"></td>
      <td><input type="text" class="t-fr" value="${(t.name_fr||'').replace(/"/g,'&quot;')}"></td>
      <td><input type="text" class="t-role" dir="rtl" value="${(t.role||'').replace(/"/g,'&quot;')}"></td>
    </tr>`;
  }).join('');
}

function collectTeachers(){
  const res={};
  document.querySelectorAll('#teachers_body tr').forEach(tr=>{
    const k=tr.dataset.mat;
    res[k]={
      gender: tr.querySelector('.t-gender').value,
      name_ar: tr.querySelector('.t-ar').value.trim(),
      name_fr: tr.querySelector('.t-fr').value.trim(),
      role: tr.querySelector('.t-role').value.trim(),
    };
  });
  return res;
}

async function loadAll(){
  const r=await fetch('/admin/api/state');
  if(!r.ok){ toast('Erreur chargement', true); return; }
  const d=await r.json();
  const c=d.config||{};
  SUBJECT_LABELS=d.subject_labels||{};
  CURRENT_TEACHERS=c.subject_teachers||{};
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
  updateBadge();
  renderTeachers();

  const tbody=document.getElementById('sessions_body');
  const rows=d.sessions||[];
  const now=Math.floor(Date.now()/1000);
  if(!rows.length){ tbody.innerHTML='<tr><td colspan="5" style="color:#94a3b8">Aucune conversation enregistrée.</td></tr>'; return; }
  tbody.innerHTML=rows.map(s=>{
    const muted=(s.muted_until||0)>now;
    const badge=s.human_requested?'<span class="badge b-warn">🙋‍♀️ Demande Madame Ilhem</span>':(muted?'<span class="badge b-off">⏸️ En pause</span>':'<span class="badge b-on">🤖 Actif</span>');
    const txt=(s.last_user_text||'').replace(/</g,'&lt;').slice(0,80);
    return `<tr>
      <td><b>+${s.phone}</b></td>
      <td><code>${s.state||'WELCOME'}</code></td>
      <td dir="auto">${txt||'-'}</td>
      <td>${badge}</td>
      <td style="white-space:nowrap">
        ${muted
          ? `<button class="btn btn-primary btn-sm" onclick="sessionAction('${s.phone}','unmute')">▶️ Réactiver</button>`
          : `<button class="btn btn-sec btn-sm" onclick="sessionAction('${s.phone}','mute')">⏸️ Pause 24h</button>`}
        <button class="btn btn-danger btn-sm" onclick="sessionAction('${s.phone}','blacklist')">🚫 Blacklist</button>
      </td></tr>`;
  }).join('');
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
    github_repo: document.getElementById('github_repo').value.trim(),
    github_branch: document.getElementById('github_branch').value.trim()||'main',
    render_deploy_hook_url: document.getElementById('render_deploy_hook_url').value.trim(),
  };
  const ghTok=document.getElementById('github_token').value.trim();
  if(ghTok) payload.github_token=ghTok;
  const r=await fetch('/admin/api/config',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(payload)});
  if(r.ok){ document.getElementById('github_token').value=''; toast('✅ Réglages enregistrés en direct !'); loadAll(); } else { toast('❌ Erreur sauvegarde', true); }
}

async function sessionAction(phone, action){
  const r=await fetch('/admin/api/session-action',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({phone,action})});
  if(r.ok){ toast('✅ Action appliquée sur +'+phone); loadAll(); } else { toast('❌ Erreur', true); }
}

async function indexDrive(){
  toast('⏳ Indexation Drive en cours...');
  const r=await fetch('/admin/api/index-drive',{method:'POST'});
  if(r.ok){ const d=await r.json(); toast('✅ Indexé : '+(d.indexed_files||0)+' fichiers'); } else { toast('❌ Erreur indexation', true); }
}

function readLocalFile(input){
  const f=input.files[0]; if(!f) return;
  document.getElementById('code_file_path').value=f.name;
  const reader=new FileReader();
  reader.onload=e=>{ document.getElementById('code_editor').value=e.target.result; toast('📄 Fichier chargé : '+f.name); };
  reader.readAsText(f);
}

async function loadCodeFromGithub(){
  const path=document.getElementById('code_file_path').value.trim();
  toast('⏳ Chargement depuis GitHub...');
  const r=await fetch('/admin/api/code/get?path='+encodeURIComponent(path));
  const d=await r.json();
  if(!r.ok){ toast('❌ '+(d.detail||'Erreur GitHub'), true); return; }
  document.getElementById('code_editor').value=d.content||'';
  toast('✅ Chargé ('+(d.sha||'').slice(0,7)+')');
}

async function validateCode(){
  const path=document.getElementById('code_file_path').value.trim();
  const content=document.getElementById('code_editor').value;
  const r=await fetch('/admin/api/code/validate',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({path,content})});
  const d=await r.json();
  if(r.ok && d.valid){ toast('✅ Syntaxe valide !'); } else { toast('❌ '+(d.error||d.detail||'Erreur syntaxe'), true); }
}

async function pushCodeToGithub(){
  const path=document.getElementById('code_file_path').value.trim();
  const content=document.getElementById('code_editor').value;
  const message=document.getElementById('commit_message').value.trim()||('Update '+path+' via /admin panel');
  if(!content.trim()){ toast('⚠️ Éditeur vide', true); return; }
  if(!confirm('Commit & Push '+path+' sur GitHub (déclenche Render Auto-Deploy) ?')) return;
  toast('🚀 Validation & Push vers GitHub...');
  const r=await fetch('/admin/api/code/push',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({path,content,message})});
  const d=await r.json();
  if(r.ok){ toast('✅ Push réussi ! Commit '+(d.commit_sha||'').slice(0,7)); loadCommits(); } else { toast('❌ '+(d.detail||'Erreur push'), true); }
}

async function loadCommits(){
  const r=await fetch('/admin/api/code/commits');
  const d=await r.json();
  if(!r.ok){ document.getElementById('commits_box').textContent='❌ '+(d.detail||'Erreur'); return; }
  document.getElementById('commits_box').innerHTML=(d.commits||[]).map(c=>`
    <div class="row">
      <div><b><code>${c.sha.slice(0,7)}</code></b> — ${(c.message||'').slice(0,60)}<br><span style="color:#94a3b8;font-size:11px">${c.date}</span></div>
    </div>`).join('')||'Aucun commit trouvé.';
}

async function triggerRenderDeploy(){
  const r=await fetch('/admin/api/code/deploy',{method:'POST'});
  const d=await r.json();
  if(r.ok){ toast('🚀 Déploiement Render déclenché !'); } else { toast('❌ '+(d.detail||'Erreur deploy hook'), true); }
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
    cfg = db.get_panel_config(force_refresh=True)
    safe_cfg = dict(cfg)
    safe_cfg["github_token"] = ""  # Ne jamais renvoyer le token en clair au navigateur
    safe_cfg["github_token_configured"] = bool(cfg.get("github_token") or Config.GITHUB_TOKEN)
    return {
        "config": safe_cfg,
        "subject_labels": {
            **{k: v.get("title", k) for k, v in SUBJECT_METADATA.items()},
            "mat_ap_1ap": "🏫 الابتدائي — 1AP (جميع المواد)",
            "mat_ap_2ap": "🏫 الابتدائي — 2AP (جميع المواد)",
            "mat_ap_3ap": "🏫 الابتدائي — 3AP (جميع المواد)",
            "mat_ap_4ap": "🏫 الابتدائي — 4AP (جميع المواد)",
            "mat_ap_5ap": "🏫 الابتدائي — 5AP (جميع المواد)",
        },
        "payment_mode": db.get_payment_mode() if db.client is not None else Config.PAYMENT_MODE,
        "stats": db.get_relance_stats() if db.client is not None else {},
        "sessions": db.list_recent_sessions(limit=40),
    }


@app.post("/admin/api/config")
async def admin_api_save_config(request: Request, edugen_admin: Optional[str] = Cookie(default=None)):
    if not _is_panel_authenticated(request, edugen_admin):
        raise HTTPException(status_code=401, detail="Non authentifié")
    body = await request.json()
    if "payment_mode" in body and str(body["payment_mode"]).lower() in ("auto", "hybrid"):
        db.set_payment_mode(str(body["payment_mode"]).lower())
    # Ne pas écraser le github_token existant si champ laissé vide
    if "github_token" in body and not str(body["github_token"]).strip():
        body.pop("github_token", None)
    saved = db.save_panel_config(body)
    safe_saved = dict(saved)
    safe_saved["github_token"] = ""
    return {"status": "ok", "config": safe_saved}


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


@app.post("/admin/api/index-drive")
async def admin_api_index_drive(request: Request, edugen_admin: Optional[str] = Cookie(default=None)):
    if not _is_panel_authenticated(request, edugen_admin):
        raise HTTPException(status_code=401, detail="Non authentifié")
    return JSONResponse(content=await asyncio.to_thread(drive_service.index_fiches_finales_folder))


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
    cfg = db.get_panel_config(force_refresh=True)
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

    cfg = db.get_panel_config(force_refresh=True)
    token, repo, branch = _get_github_creds(cfg)
    if not token:
        raise HTTPException(status_code=400, detail="GITHUB_TOKEN manquant (ajoutez-le dans le panel ou dans Render)")

    headers = {"Accept": "application/vnd.github+json", "Authorization": f"Bearer {token}"}
    url = f"https://api.github.com/repos/{repo}/contents/{path}"
    async with httpx.AsyncClient(timeout=30.0) as client:
        # 1. Récupérer le SHA actuel si le fichier existe déjà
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
    cfg = db.get_panel_config(force_refresh=True)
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
    cfg = db.get_panel_config(force_refresh=True)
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