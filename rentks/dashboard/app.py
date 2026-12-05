"""Dashboard (Streamlit) - shtresa e prezantimit. Komunikon VETËM me API-në.

Ekzekutimi:  streamlit run rentks/dashboard/app.py
"""

from __future__ import annotations

import os
from datetime import date

import pandas as pd
import plotly.express as px
import requests
import streamlit as st

API = os.getenv("API_BASE_URL", "http://localhost:8000").rstrip("/")

# Ngjyrat: një ngjyrë fikse për çdo qytet (ngjyra ndjek entitetin, jo renditjen)
SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]
CITY_ORDER = ["Prishtinë", "Prizren", "Pejë", "Gjakovë", "Ferizaj", "Gjilan", "Mitrovicë"]
CITY_COLORS = dict(zip(CITY_ORDER, SERIES, strict=False))
PRIMARY = SERIES[0]

st.set_page_config(page_title="Kosova Rent Analytics", page_icon="🏠", layout="wide")


# ------------------------------------------------------------- API helpers
def api(method: str, path: str, **kwargs):
    headers = kwargs.pop("headers", {})
    if token := st.session_state.get("token"):
        headers["Authorization"] = f"Bearer {token}"
    try:
        r = requests.request(method, f"{API}{path}", headers=headers, timeout=60, **kwargs)
    except requests.ConnectionError:
        st.error(f"API-ja nuk përgjigjet në {API}. A është nisur uvicorn?")
        st.stop()
    if r.status_code == 401 and path != "/auth/login":
        st.session_state.clear()
        st.warning("Sesioni skadoi. Hyr përsëri.")
        st.stop()
    return r


def error_text(r) -> str:
    try:
        body = r.json()
    except ValueError:
        return r.text
    detail = body.get("detail")
    if isinstance(detail, list):
        return "; ".join(f"{d['field']}: {d['message']}" for d in detail)
    return str(body.get("error", body))


def style(fig, height=380):
    fig.update_layout(
        height=height, margin=dict(l=10, r=10, t=40, b=10), plot_bgcolor="rgba(0,0,0,0)",
        legend=dict(orientation="h", yanchor="bottom", y=1.02, x=0, title=None),
        hoverlabel=dict(bgcolor="white"),
    )
    fig.update_xaxes(showgrid=False)
    fig.update_yaxes(gridcolor="rgba(128,128,128,0.18)", zeroline=False)
    return fig


# ------------------------------------------------------------------ login
def login_view():
    st.title("🏠 Kosova Rent Analytics")
    st.caption("Analiza e tregut të qirave në Kosovë · të dhëna SINTETIKE për demonstrim")
    with st.form("login"):
        username = st.text_input("Përdoruesi")
        password = st.text_input("Fjalëkalimi", type="password")
        if st.form_submit_button("Hyr", type="primary"):
            r = api("POST", "/auth/login", data={"username": username, "password": password})
            if r.ok:
                st.session_state.update(token=r.json()["access_token"], role=r.json()["role"], user=username)
                st.rerun()
            else:
                st.error(error_text(r))


if "token" not in st.session_state:
    login_view()
    st.stop()

role = st.session_state["role"]
with st.sidebar:
    st.markdown(f"**{st.session_state['user']}** · roli: `{role}`")
    if st.button("Dil"):
        st.session_state.clear()
        st.rerun()
    st.divider()
    st.caption(f"API: {API}")

cities_map: dict[str, list[str]] = api("GET", "/cities").json()

tabs = ["📊 Përmbledhje", "🏘️ Lagjet", "📋 Shpalljet", "🤖 Parashikimi"]
if role in ("admin", "analyst"):
    tabs += ["✏️ Menaxhimi (CRUD)", "🧪 Cilësia e të dhënave"]
t = st.tabs(tabs)

# ------------------------------------------------------------ përmbledhje
with t[0]:
    s = api("GET", "/stats/summary").json()
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Shpallje në sistem", f"{s['listings']:,}")
    c2.metric("Qiraja mesatare", f"{s['avg_price_eur']:,.0f} €")
    c3.metric("Mesatarja €/m²", f"{s['avg_price_m2']:.2f} €")
    c4.metric("Rekorde të refuzuara", f"{s['rejected_records']:,}")
    st.caption(f"Periudha e të dhënave: {s['first_date']} → {s['last_date']}")

    left, right = st.columns(2)
    cities = pd.DataFrame(api("GET", "/stats/cities").json())
    if not cities.empty:
        fig = px.bar(cities, x="city", y="avg_price_m2", text="avg_price_m2",
                     title="Çmimi mesatar për m² sipas qytetit (€)",
                     labels={"city": "", "avg_price_m2": "€/m²"},
                     hover_data={"listings": True, "avg_price_eur": ":.0f"})
        fig.update_traces(marker_color=PRIMARY, texttemplate="%{text:.2f}", textposition="outside",
                          marker_line_width=0)
        left.plotly_chart(style(fig), width="stretch")
    monthly = pd.DataFrame(api("GET", "/stats/monthly").json())
    if not monthly.empty:
        fig = px.line(monthly, x="month", y="median_price_eur", color="city",
                      color_discrete_map=CITY_COLORS, category_orders={"city": CITY_ORDER},
                      title="Qiraja mediane mujore sipas qytetit (€) · agregim Spark",
                      labels={"month": "", "median_price_eur": "€", "city": "Qyteti"})
        fig.update_traces(line_width=2)
        fig.update_layout(hovermode="x unified")
        right.plotly_chart(style(fig), width="stretch")
    else:
        right.info("Ende nuk ka statistika mujore. Ekzekuto Spark ETL-në.")
    st.caption("Kujdes: të dhënat janë sintetike; trendet ilustrojnë metodën, jo tregun real.")

# ----------------------------------------------------------------- lagjet
with t[1]:
    c1, c2 = st.columns([2, 1])
    city = c1.selectbox("Qyteti", CITY_ORDER, key="nb_city")
    rooms = c2.selectbox("Dhoma", ["Të gjitha", 1, 2, 3, 4, 5], key="nb_rooms")
    params = {"city": city} | ({} if rooms == "Të gjitha" else {"rooms": rooms})
    nb = pd.DataFrame(api("GET", "/stats/neighborhoods", params=params).json())
    if nb.empty:
        st.info("Nuk ka të dhëna për këtë zgjedhje.")
    else:
        fig = px.bar(nb.sort_values("avg_price_m2"), x="avg_price_m2", y="neighborhood", orientation="h",
                     title=f"€/m² sipas lagjes · {city}", text="avg_price_m2",
                     labels={"avg_price_m2": "€/m²", "neighborhood": ""}, hover_data=["listings", "avg_area_m2"])
        fig.update_traces(marker_color=PRIMARY, texttemplate="%{text:.2f}", textposition="outside")
        st.plotly_chart(style(fig, 60 + 34 * len(nb)), width="stretch")
        st.dataframe(nb, width="stretch", hide_index=True)

    metrics = api("GET", "/ml/metrics").json()
    if metrics.get("segments"):
        st.subheader("Segmentet e tregut (KMeans)")
        seg = pd.DataFrame(metrics["segments"])
        fig = px.scatter(seg, x="avg_area", y="avg_ppm2", color="segment", hover_name="neighborhood",
                         hover_data=["city", "listings"], size="listings",
                         category_orders={"segment": ["Ekonomik", "Mesatar", "I lartë", "Premium"]},
                         color_discrete_sequence=SERIES,
                         labels={"avg_area": "Sipërfaqja mesatare (m²)", "avg_ppm2": "€/m²", "segment": "Segmenti"},
                         title="Lagjet të grupuara sipas €/m², sipërfaqes dhe mobilimit")
        fig.update_traces(marker_line_width=2, marker_line_color="white")
        st.plotly_chart(style(fig), width="stretch")

# -------------------------------------------------------------- shpalljet
with t[2]:
    f1, f2, f3, f4 = st.columns(4)
    city_f = f1.selectbox("Qyteti", ["Të gjitha"] + CITY_ORDER, key="l_city")
    nb_opts = ["Të gjitha"] + (cities_map.get(city_f, []) if city_f != "Të gjitha" else [])
    nb_f = f2.selectbox("Lagjja", nb_opts, key="l_nb")
    price_rng = f3.slider("Çmimi (€)", 0, 3000, (0, 3000), step=50)
    rooms_f = f4.selectbox("Dhoma", ["Të gjitha", 1, 2, 3, 4, 5], key="l_rooms")
    g1, g2, g3 = st.columns(3)
    furn_f = g1.selectbox("Mobiluar", ["Të gjitha", "Po", "Jo"])
    d_from = g2.date_input("Nga data", value=date(2024, 1, 1))
    sort = g3.selectbox("Renditja", ["-published_date", "price_eur", "-price_eur", "area_m2", "-area_m2"])
    params = {"min_price": price_rng[0], "max_price": price_rng[1], "date_from": d_from.isoformat(),
              "sort": sort, "limit": 500}
    if city_f != "Të gjitha":
        params["city"] = city_f
    if nb_f != "Të gjitha":
        params["neighborhood"] = nb_f
    if rooms_f != "Të gjitha":
        params["rooms"] = rooms_f
    if furn_f != "Të gjitha":
        params["furnished"] = furn_f == "Po"
    r = api("GET", "/listings", params=params)
    if r.ok:
        page = r.json()
        st.caption(f"{page['total']:,} shpallje përputhen (shfaqen deri në 500)")
        df = pd.DataFrame(page["items"])
        st.dataframe(df, width="stretch", hide_index=True)
        if not df.empty:
            st.download_button("⬇️ Shkarko CSV", df.to_csv(index=False).encode("utf-8"), "shpalljet.csv")
    else:
        st.error(error_text(r))

# ------------------------------------------------------------ parashikimi
with t[3]:
    st.write("Vlerëso qiranë e pritshme për një banesë me Random Forest.")
    with st.form("predict"):
        c1, c2, c3 = st.columns(3)
        p_city = c1.selectbox("Qyteti", CITY_ORDER)
        p_nb = c2.text_input("Lagjja", "Qendër")
        p_area = c3.number_input("Sipërfaqja (m²)", 15.0, 500.0, 65.0)
        c4, c5, c6, c7 = st.columns(4)
        p_rooms = c4.number_input("Dhoma", 1, 10, 2)
        p_floor = c5.number_input("Kati", -1, 40, 3)
        p_furn = c6.checkbox("E mobiluar", True)
        p_ask = c7.number_input("Çmimi i kërkuar (opsional, €)", 0.0, 10000.0, 0.0, step=10.0)
        go = st.form_submit_button("Parashiko", type="primary")
    if go:
        body = {"city": p_city, "neighborhood": p_nb, "area_m2": p_area, "rooms": int(p_rooms),
                "floor": int(p_floor), "furnished": p_furn}
        if p_ask > 0:
            body["asking_price_eur"] = p_ask
        r = api("POST", "/predict", json=body)
        if r.ok:
            res = r.json()
            a, b, c = st.columns(3)
            a.metric("Qiraja e parashikuar", f"{res['predicted_price_eur']:.0f} €")
            b.metric("€/m²", f"{res['predicted_price_m2']:.2f}")
            c.metric("Kategoria", res["price_class"])
            if "assessment" in res:
                st.info(f"Çmimi i kërkuar është **{res['asking_vs_predicted_pct']:+.1f}%** krahasuar me "
                        f"parashikimin → **{res['assessment']}**.")
            st.caption(f"Segmenti i lagjes: {res['neighborhood_segment'] or 'i panjohur'} · "
                       f"modeli i trajnuar më {res['model_trained_at']}")
        else:
            st.error(error_text(r))
    m = api("GET", "/ml/metrics").json()
    if "rf_regressor" in m:
        reg, clf = m["rf_regressor"]["metrics"], m["rf_classifier"]["metrics"]
        st.subheader("Saktësia e modeleve (set testimi 20%)")
        a, b, c, d = st.columns(4)
        a.metric("MAE", f"{reg['mae_eur']:.0f} €", help="Gabimi mesatar absolut")
        b.metric("R²", f"{reg['r2']:.3f}")
        c.metric("MAE modeli bazë", f"{reg['baseline_mae_eur']:.0f} €", help="mesatarja €/m² e qytetit × m²")
        d.metric("Saktësia e klasifikimit", f"{clf['accuracy'] * 100:.1f}%")
        cm = pd.DataFrame(clf["confusion_matrix"], index=clf["labels"], columns=clf["labels"])
        fig = px.imshow(cm, text_auto=True, color_continuous_scale=["#ffffff", PRIMARY],
                        labels={"x": "E parashikuar", "y": "E vërtetë", "color": "Numri"},
                        title="Matrica e konfuzionit · klasifikimi i çmimit")
        st.plotly_chart(style(fig, 360), width="stretch")

# ------------------------------------------------------------------- CRUD
if role in ("admin", "analyst"):
    with t[4]:
        st.subheader("Krijo shpallje")
        with st.form("create"):
            c1, c2, c3 = st.columns(3)
            n_src = c1.text_input("Burimi", "Manual")
            n_ext = c2.text_input("ID e jashtme", f"M{int(pd.Timestamp.now().timestamp())}")
            n_city = c3.selectbox("Qyteti", CITY_ORDER, key="n_city")
            c4, c5, c6 = st.columns(3)
            n_nb = c4.text_input("Lagjja", "Qendër", key="n_nb")
            n_area = c5.number_input("m²", 15.0, 500.0, 60.0, key="n_area")
            n_rooms = c6.number_input("Dhoma", 1, 10, 2, key="n_rooms")
            c7, c8, c9 = st.columns(3)
            n_price = c7.number_input("Çmimi (€)", 50.0, 10000.0, 350.0, key="n_price")
            n_floor = c8.number_input("Kati", -1, 40, 2, key="n_floor")
            n_date = c9.date_input("Data e publikimit", date.today(), key="n_date")
            n_furn = st.checkbox("E mobiluar", True, key="n_furn")
            if st.form_submit_button("Ruaj", type="primary"):
                r = api("POST", "/listings", json={
                    "source": n_src, "external_id": n_ext, "city": n_city, "neighborhood": n_nb,
                    "area_m2": n_area, "rooms": int(n_rooms), "floor": int(n_floor), "furnished": n_furn,
                    "price_eur": n_price, "published_date": n_date.isoformat()})
                if r.ok:
                    st.success(f"U krijua shpallja #{r.json()['id']}")
                else:
                    st.error(error_text(r))

        st.subheader("Ndrysho / fshi shpallje")
        lid = st.number_input("ID e shpalljes", min_value=1, step=1)
        r = api("GET", f"/listings/{int(lid)}")
        if r.ok:
            cur = r.json()
            st.json(cur)
            c1, c2 = st.columns(2)
            new_price = c1.number_input("Çmimi i ri (€)", 50.0, 10000.0, float(cur["price_eur"]))
            if c1.button("Përditëso çmimin"):
                u = api("PATCH", f"/listings/{int(lid)}", json={"price_eur": new_price})
                if u.ok:
                    st.success("U përditësua")
                else:
                    st.error(error_text(u))
            if role == "admin" and c2.button("🗑️ Fshi shpalljen", type="secondary"):
                d = api("DELETE", f"/listings/{int(lid)}")
                if d.status_code == 204:
                    st.success("U fshi")
                else:
                    st.error(error_text(d))
            elif role != "admin":
                c2.caption("Fshirja lejohet vetëm për rolin admin.")
        else:
            st.caption(error_text(r))

    with t[5]:
        q = api("GET", "/stats/quality").json()
        st.subheader("Ekzekutimet e procesimit (Spark batch dhe Kafka stream)")
        st.dataframe(pd.DataFrame(q["runs"]), width="stretch", hide_index=True)
        reasons = pd.DataFrame(q["rejected_by_reason"])
        if not reasons.empty:
            st.subheader("Arsyet e refuzimit të rekordeve")
            fig = px.bar(reasons.sort_values("count"), x="count", y="reason", color="origin", orientation="h",
                         color_discrete_map={"batch": SERIES[0], "stream": SERIES[1], "api": SERIES[2]},
                         labels={"count": "Rekorde", "reason": "", "origin": "Burimi"})
            st.plotly_chart(style(fig, 80 + 30 * len(reasons)), width="stretch")
