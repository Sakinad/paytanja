"""Tableau de bord temps réel des alertes PayTanja (bonus).

Lit le topic Kafka « alertes » et se rafraîchit toutes les 2 secondes.
Lancement : make dashboard   (puis http://localhost:8501)
Les alertes sont dédupliquées sur (tx_id, règle) : le topic est en at-least-once
et la règle rafale (mode update) peut republier une alerte.
"""
import json
import time
from datetime import datetime, timedelta, timezone

import pandas as pd
import streamlit as st
from confluent_kafka import Consumer, TopicPartition

from config import BOOTSTRAP

TOPIC = "alertes"
HISTORIQUE_MIN = 15          # alertes affichées : les 15 dernières minutes
REGLES = ["montant_anormal", "rafale", "commercant_risque"]

st.set_page_config(page_title="PayTanja : alertes en temps réel", layout="wide")


def nouveau_consommateur():
    """Consommateur positionné HISTORIQUE_MIN minutes en arrière sur chaque partition."""
    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"dashboard-{time.time()}",
                  "enable.auto.commit": False, "auto.offset.reset": "latest"})
    depuis = int((time.time() - HISTORIQUE_MIN * 60) * 1000)
    parts = c.list_topics(TOPIC, timeout=10).topics[TOPIC].partitions
    positions = c.offsets_for_times([TopicPartition(TOPIC, p, depuis) for p in parts], timeout=10)
    c.assign(positions)
    return c


if "consommateur" not in st.session_state:
    st.session_state.consommateur = nouveau_consommateur()
    st.session_state.alertes = pd.DataFrame(
        columns=["tx_id", "carte_id", "ville", "regle", "event_time", "detecte_a"])


def lire_nouvelles_alertes():
    lignes = []
    for msg in st.session_state.consommateur.consume(num_messages=5000, timeout=0.5):
        if msg.error():
            continue
        try:
            a = json.loads(msg.value())
        except ValueError:
            continue
        if a.get("detecte_a"):           # anciennes alertes : pas d'horodatage de détection
            lignes.append({k: a.get(k) for k in st.session_state.alertes.columns})
    if lignes:
        df = pd.concat([st.session_state.alertes, pd.DataFrame(lignes)], ignore_index=True)
        df = df.drop_duplicates(subset=["tx_id", "regle"], keep="first")
        limite = datetime.now(timezone.utc) - timedelta(minutes=HISTORIQUE_MIN)
        df["detecte_a"] = pd.to_datetime(df["detecte_a"], utc=True, format="ISO8601")
        df["event_time"] = pd.to_datetime(df["event_time"], utc=True, format="ISO8601")
        st.session_state.alertes = df[df["detecte_a"] >= limite]


st.title("PayTanja : alertes de fraude en temps réel")
st.caption(f"Topic Kafka « {TOPIC} », {HISTORIQUE_MIN} dernières minutes, rafraîchi toutes les 2 s.")


@st.fragment(run_every=2)
def tableau_de_bord():
    lire_nouvelles_alertes()
    df = st.session_state.alertes
    if df.empty:
        st.info("En attente d'alertes… (générateur et alertes.py lancés ?)")
        return

    maintenant = pd.Timestamp.now(tz="UTC")
    derniere_minute = df[df["detecte_a"] >= maintenant - pd.Timedelta(minutes=1)]
    latence = (df["detecte_a"] - df["event_time"]).dt.total_seconds()

    k = st.columns(5)
    k[0].metric("Alertes (dernière minute)", len(derniere_minute))
    for i, regle in enumerate(REGLES, start=1):
        k[i].metric(regle, int((derniere_minute["regle"] == regle).sum()))
    k[4].metric("Latence médiane (s)", f"{latence.median():.2f}")

    g, d = st.columns(2)
    with g:
        st.subheader("Alertes par minute et par règle")
        par_minute = (df.assign(minute=df["detecte_a"].dt.floor("min"))
                        .pivot_table(index="minute", columns="regle", values="tx_id",
                                     aggfunc="count", fill_value=0))
        st.line_chart(par_minute)
    with d:
        st.subheader("Alertes par ville et par règle")
        par_ville = df.pivot_table(index="ville", columns="regle", values="tx_id",
                                   aggfunc="count", fill_value=0)
        st.bar_chart(par_ville)

    st.subheader("Dernières alertes")
    st.dataframe(df.sort_values("detecte_a", ascending=False).head(20)
                   [["detecte_a", "regle", "carte_id", "ville", "tx_id"]],
                 hide_index=True, width="stretch")


tableau_de_bord()
