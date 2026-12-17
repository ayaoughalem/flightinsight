"""Vols en direct : client OpenSky Network + simulateur de secours.

- OpenSky Network (https://opensky-network.org) fournit gratuitement les positions ADS-B des avions en vol,
  sans cle API (acces anonyme limite). Optionnel : OPENSKY_CLIENT_ID / OPENSKY_CLIENT_SECRET pour un quota plus eleve.
- Si l'API est injoignable (pas d'internet, quota depasse, pare-feu), `get_states` bascule automatiquement sur un
  SIMULATEUR realiste (avions sur de vraies routes entre de vrais aeroports) et l'indique clairement a l'ecran.
"""
from __future__ import annotations

import math
import os
import time

import pandas as pd

OPENSKY_URL = "https://opensky-network.org/api/states/all"
TOKEN_URL = "https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token"

# (lat_min, lon_min, lat_max, lon_max)
PRESETS = {
    "Maroc & Méditerranée occidentale": (27.0, -17.0, 46.0, 10.0),
    "Europe": (35.0, -12.0, 60.0, 30.0),
    "États-Unis": (24.0, -125.0, 50.0, -66.0),
    "Moyen-Orient & Golfe": (12.0, 30.0, 42.0, 65.0),
    "Monde entier": (-60.0, -180.0, 75.0, 180.0),
}
PRESET_CENTER = {
    "Maroc & Méditerranée occidentale": (36.0, -3.0, 4.2),
    "Europe": (48.0, 9.0, 3.8),
    "États-Unis": (39.0, -97.0, 3.4),
    "Moyen-Orient & Golfe": (27.0, 47.0, 4.0),
    "Monde entier": (25.0, 10.0, 1.2),
}

# code IATA -> (nom, lat, lon, pays)
AIRPORTS = {
    "CMN": ("Casablanca Mohammed V", 33.3675, -7.5898, "Morocco"), "RAK": ("Marrakech Menara", 31.6069, -8.0363, "Morocco"),
    "AGA": ("Agadir Al Massira", 30.3250, -9.4131, "Morocco"), "TNG": ("Tanger Ibn Battouta", 35.7269, -5.9169, "Morocco"),
    "FEZ": ("Fès Saïss", 33.9273, -4.9779, "Morocco"), "RBA": ("Rabat-Salé", 34.0515, -6.7515, "Morocco"),
    "OUD": ("Oujda Angads", 34.7872, -1.9240, "Morocco"), "ESU": ("Essaouira Mogador", 31.3975, -9.6817, "Morocco"),
    "ORY": ("Paris Orly", 48.7233, 2.3794, "France"), "CDG": ("Paris Charles de Gaulle", 49.0097, 2.5479, "France"),
    "MAD": ("Madrid Barajas", 40.4719, -3.5626, "Spain"), "BCN": ("Barcelone El Prat", 41.2974, 2.0833, "Spain"),
    "AGP": ("Málaga", 36.6749, -4.4991, "Spain"), "LIS": ("Lisbonne", 38.7742, -9.1342, "Portugal"),
    "FCO": ("Rome Fiumicino", 41.8003, 12.2389, "Italy"), "AMS": ("Amsterdam Schiphol", 52.3086, 4.7639, "Netherlands"),
    "FRA": ("Francfort", 50.0379, 8.5622, "Germany"), "MUC": ("Munich", 48.3538, 11.7861, "Germany"),
    "LHR": ("Londres Heathrow", 51.4700, -0.4543, "United Kingdom"), "BRU": ("Bruxelles", 50.9014, 4.4844, "Belgium"),
    "ZRH": ("Zurich", 47.4647, 8.5492, "Switzerland"), "IST": ("Istanbul", 41.2753, 28.7519, "Turkey"),
    "DXB": ("Dubaï", 25.2532, 55.3657, "United Arab Emirates"), "DOH": ("Doha Hamad", 25.2731, 51.6081, "Qatar"),
    "CAI": ("Le Caire", 30.1219, 31.4056, "Egypt"), "ALG": ("Alger Houari Boumédiène", 36.6910, 3.2154, "Algeria"),
    "TUN": ("Tunis Carthage", 36.8510, 10.2272, "Tunisia"), "DSS": ("Dakar Blaise Diagne", 14.6700, -17.0730, "Senegal"),
    "ABJ": ("Abidjan", 5.2614, -3.9263, "Ivory Coast"),
    "JFK": ("New York JFK", 40.6413, -73.7781, "United States"), "ATL": ("Atlanta", 33.6407, -84.4277, "United States"),
    "LAX": ("Los Angeles", 33.9416, -118.4085, "United States"), "ORD": ("Chicago O'Hare", 41.9742, -87.9073, "United States"),
    "DFW": ("Dallas Fort Worth", 32.8998, -97.0403, "United States"), "DEN": ("Denver", 39.8561, -104.6737, "United States"),
    "SFO": ("San Francisco", 37.6213, -122.3790, "United States"), "SEA": ("Seattle-Tacoma", 47.4502, -122.3088, "United States"),
    "LAS": ("Las Vegas", 36.0840, -115.1537, "United States"), "MCO": ("Orlando", 28.4312, -81.3081, "United States"),
    "MIA": ("Miami", 25.7959, -80.2870, "United States"), "PHX": ("Phoenix", 33.4342, -112.0116, "United States"),
    "IAH": ("Houston Intercontinental", 29.9902, -95.3368, "United States"), "BOS": ("Boston Logan", 42.3656, -71.0096, "United States"),
    "MSP": ("Minneapolis", 44.8848, -93.2223, "United States"), "DTW": ("Detroit", 42.2162, -83.3554, "United States"),
    "CLT": ("Charlotte", 35.2144, -80.9473, "United States"), "EWR": ("Newark", 40.6895, -74.1745, "United States"),
    "PHL": ("Philadelphie", 39.8744, -75.2424, "United States"), "SLC": ("Salt Lake City", 40.7899, -111.9791, "United States"),
    "YYZ": ("Toronto Pearson", 43.6777, -79.6248, "Canada"), "MEX": ("Mexico", 19.4363, -99.0721, "Mexico"),
    "GRU": ("São Paulo Guarulhos", -23.4356, -46.4731, "Brazil"), "JNB": ("Johannesburg", -26.1337, 28.2420, "South Africa"),
    "NBO": ("Nairobi", -1.3192, 36.9278, "Kenya"), "DEL": ("Delhi", 28.5562, 77.1000, "India"),
    "BOM": ("Mumbai", 19.0896, 72.8656, "India"), "SIN": ("Singapour Changi", 1.3644, 103.9915, "Singapore"),
    "HKG": ("Hong Kong", 22.3080, 113.9185, "Hong Kong"), "NRT": ("Tokyo Narita", 35.7720, 140.3929, "Japan"),
    "SYD": ("Sydney", -33.9399, 151.1753, "Australia"), "PEK": ("Pékin Capitale", 40.0799, 116.5845, "China"),
    "RUH": ("Riyad", 24.9578, 46.6989, "Saudi Arabia"), "JED": ("Djeddah", 21.6796, 39.1565, "Saudi Arabia"),
}

# prefixe ICAO du indicatif d'appel -> (nom, code IATA, pays d'origine)
AIRLINES = {
    "RAM": ("Royal Air Maroc", "AT", "Morocco"), "ABY": ("Air Arabia", "G9", "United Arab Emirates"),
    "AFR": ("Air France", "AF", "France"), "TVF": ("Transavia France", "TO", "France"),
    "RYR": ("Ryanair", "FR", "Ireland"), "EZY": ("easyJet", "U2", "United Kingdom"), "BAW": ("British Airways", "BA", "United Kingdom"),
    "DLH": ("Lufthansa", "LH", "Germany"), "EWG": ("Eurowings", "EW", "Germany"), "KLM": ("KLM", "KL", "Netherlands"),
    "IBE": ("Iberia", "IB", "Spain"), "VLG": ("Vueling", "VY", "Spain"), "TAP": ("TAP Air Portugal", "TP", "Portugal"),
    "ITY": ("ITA Airways", "AZ", "Italy"), "SWR": ("Swiss", "LX", "Switzerland"), "BEL": ("Brussels Airlines", "SN", "Belgium"),
    "THY": ("Turkish Airlines", "TK", "Turkey"), "UAE": ("Emirates", "EK", "United Arab Emirates"),
    "QTR": ("Qatar Airways", "QR", "Qatar"), "ETD": ("Etihad", "EY", "United Arab Emirates"), "MSR": ("EgyptAir", "MS", "Egypt"),
    "DAH": ("Air Algérie", "AH", "Algeria"), "TAR": ("Tunisair", "TU", "Tunisia"), "SVA": ("Saudia", "SV", "Saudi Arabia"),
    "ACA": ("Air Canada", "AC", "Canada"), "FDX": ("FedEx", "FX", "United States"), "UPS": ("UPS", "5X", "United States"),
    "SAA": ("South African Airways", "SA", "South Africa"), "SIA": ("Singapore Airlines", "SQ", "Singapore"),
    # compagnies americaines presentes dans le jeu de donnees historique (code IATA 2015 du dataset)
    "AAL": ("American Airlines", "AA", "United States"), "DAL": ("Delta Air Lines", "DL", "United States"),
    "UAL": ("United Airlines", "UA", "United States"), "SWA": ("Southwest Airlines", "WN", "United States"),
    "JBU": ("JetBlue", "B6", "United States"), "ASA": ("Alaska Airlines", "AS", "United States"),
    "NKS": ("Spirit Airlines", "NK", "United States"), "FFT": ("Frontier Airlines", "F9", "United States"),
    "HAL": ("Hawaiian Airlines", "HA", "United States"), "SKW": ("SkyWest", "OO", "United States"),
    "ENY": ("Envoy (American Eagle)", "MQ", "United States"), "ASQ": ("ExpressJet", "EV", "United States"),
}
DATASET_IATA = {"AA", "DL", "UA", "WN", "B6", "AS", "NK", "F9", "HA", "OO", "MQ", "EV"}

COLUMNS = ["icao24", "callsign", "country", "lon", "lat", "baro_alt_m", "geo_alt_m", "on_ground",
           "velocity_ms", "track", "vrate_ms", "squawk", "last_contact"]


class OpenSkyError(RuntimeError):
    pass


# ----------------------------------------------------------------------------- API reelle
def _token() -> str | None:
    cid, sec = os.environ.get("OPENSKY_CLIENT_ID"), os.environ.get("OPENSKY_CLIENT_SECRET")
    if not (cid and sec):
        return None
    import requests
    r = requests.post(TOKEN_URL, data={"grant_type": "client_credentials", "client_id": cid, "client_secret": sec}, timeout=10)
    r.raise_for_status()
    return r.json().get("access_token")


def fetch_opensky(bbox, timeout: float = 12.0) -> pd.DataFrame:
    import requests
    lamin, lomin, lamax, lomax = bbox
    headers = {}
    try:
        tok = _token()
        if tok:
            headers["Authorization"] = f"Bearer {tok}"
    except Exception:
        pass
    try:
        r = requests.get(OPENSKY_URL, params={"lamin": lamin, "lomin": lomin, "lamax": lamax, "lomax": lomax},
                         headers=headers, timeout=timeout)
    except Exception as e:
        raise OpenSkyError(f"API injoignable ({type(e).__name__})") from e
    if r.status_code == 429:
        raise OpenSkyError("quota OpenSky atteint (HTTP 429) : attends un peu ou utilise un compte")
    if r.status_code != 200:
        raise OpenSkyError(f"OpenSky a repondu HTTP {r.status_code}")
    states = (r.json() or {}).get("states") or []
    rows = []
    for s in states:
        if s[5] is None or s[6] is None:
            continue
        rows.append([s[0], (s[1] or "").strip(), s[2], s[5], s[6], s[7], s[13], bool(s[8]),
                     s[9], s[10], s[11], s[14], s[4]])
    return pd.DataFrame(rows, columns=COLUMNS)


# ----------------------------------------------------------------------------- simulateur
def _gc_point(lat1, lon1, lat2, lon2, f):
    p1, l1, p2, l2 = map(math.radians, (lat1, lon1, lat2, lon2))
    d = 2 * math.asin(math.sqrt(math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin((l2 - l1) / 2) ** 2))
    if d < 1e-9:
        return lat1, lon1, d
    a, b = math.sin((1 - f) * d) / math.sin(d), math.sin(f * d) / math.sin(d)
    x = a * math.cos(p1) * math.cos(l1) + b * math.cos(p2) * math.cos(l2)
    y = a * math.cos(p1) * math.sin(l1) + b * math.cos(p2) * math.sin(l2)
    z = a * math.sin(p1) + b * math.sin(p2)
    return math.degrees(math.atan2(z, math.hypot(x, y))), math.degrees(math.atan2(y, x)), d


def _bearing(lat1, lon1, lat2, lon2):
    p1, p2, dl = math.radians(lat1), math.radians(lat2), math.radians(lon2 - lon1)
    y = math.sin(dl) * math.cos(p2)
    x = math.cos(p1) * math.sin(p2) - math.sin(p1) * math.cos(p2) * math.cos(dl)
    return (math.degrees(math.atan2(y, x)) + 360) % 360


def _in_box(lat, lon, bbox):
    return bbox[0] <= lat <= bbox[2] and bbox[1] <= lon <= bbox[3]


_SIM_CACHE: dict = {}


def _sim_flights(bbox):
    """Cree (une fois par zone) la liste deterministe de vols simules sur de vraies routes."""
    key = tuple(bbox)
    if key in _SIM_CACHE:
        return _SIM_CACHE[key]
    import random
    rng = random.Random(2026)
    inside = [c for c, a in AIRPORTS.items() if _in_box(a[1], a[2], bbox)]
    if len(inside) < 2:
        inside = list(AIRPORTS)
    allc = list(AIRPORTS)
    area = (bbox[2] - bbox[0]) * (bbox[3] - bbox[1])
    n = int(min(900, max(120, area * 0.55)))
    flights, tries = [], 0
    while len(flights) < n and tries < n * 30:
        tries += 1
        o = rng.choice(inside)
        d = rng.choice(inside if rng.random() < 0.75 else allc)
        if o == d:
            continue
        la1, lo1 = AIRPORTS[o][1:3]; la2, lo2 = AIRPORTS[d][1:3]
        _, _, ang = _gc_point(la1, lo1, la2, lo2, 0.5)
        dist_km = ang * 6371
        if dist_km < 250 or dist_km > 9500:
            continue
        home = AIRPORTS[o][3]
        pool = [k for k, v in AIRLINES.items() if v[2] == home] or list(AIRLINES)
        pre = rng.choice(pool)
        speed = rng.uniform(205, 252)
        dur = dist_km * 1000 / speed + 1500  # + montee/descente
        flights.append(dict(
            icao24=f"{rng.randrange(0x100000, 0xFFFFFF):06x}", callsign=f"{pre}{rng.randrange(1, 9999)}",
            country=AIRLINES[pre][2], o=o, d=d, speed=speed, dur=dur,
            phase=rng.random(), cruise=rng.choice([9450, 10050, 10650, 11250, 11900]),
            squawk="7700" if len(flights) % 420 == 7 else ("7600" if len(flights) % 420 == 211 else "1000")))
    _SIM_CACHE[key] = flights
    return flights


def simulate_states(bbox, t: float | None = None) -> pd.DataFrame:
    t = t or time.time()
    rows = []
    for f in _sim_flights(bbox):
        prog = ((t / f["dur"]) + f["phase"]) % 1.0
        la1, lo1 = AIRPORTS[f["o"]][1:3]; la2, lo2 = AIRPORTS[f["d"]][1:3]
        lat, lon, _ = _gc_point(la1, lo1, la2, lo2, prog)
        if not _in_box(lat, lon, bbox):
            continue
        track = _bearing(lat, lon, la2, lo2)
        if prog < 0.012:
            alt, vr, spd, ground = 30.0, 0.0, 12.0, True
        elif prog < 0.11:
            k = (prog - 0.012) / 0.098
            alt, vr, spd, ground = f["cruise"] * k, 11.0, 110 + (f["speed"] - 110) * k, False
        elif prog > 0.86:
            k = max(0.0, (0.985 - prog) / 0.125)
            alt, vr, spd, ground = f["cruise"] * k, -9.5, 85 + (f["speed"] - 85) * k, False
            if prog > 0.985:
                alt, vr, spd, ground = 20.0, 0.0, 8.0, True
        else:
            alt, vr, spd, ground = f["cruise"], 0.0, f["speed"], False
        rows.append([f["icao24"], f["callsign"], f["country"], lon, lat, alt, alt + 40, ground, spd, track, vr,
                     f["squawk"] if not ground else "1000", int(t)])
    return pd.DataFrame(rows, columns=COLUMNS)


# ----------------------------------------------------------------------------- enrichissement
def enrich(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        for c in ("alt_ft", "speed_kmh", "airline_icao", "airline", "airline_iata", "phase", "emergency"):
            df[c] = []
        return df
    df = df.copy()
    df["alt_ft"] = (df["baro_alt_m"].fillna(df["geo_alt_m"]).fillna(0) * 3.28084).round(0)
    df["speed_kmh"] = (df["velocity_ms"].fillna(0) * 3.6).round(0)
    df["track"] = df["track"].fillna(0.0)
    df["vrate_ms"] = df["vrate_ms"].fillna(0.0)
    pre = df["callsign"].fillna("").str.slice(0, 3).str.upper()
    valid = df["callsign"].fillna("").str.match(r"^[A-Z]{3}\d")
    df["airline_icao"] = pre.where(valid, "")
    df["airline"] = df["airline_icao"].map(lambda c: AIRLINES.get(c, ("", "", ""))[0])
    df["airline_iata"] = df["airline_icao"].map(lambda c: AIRLINES.get(c, ("", "", ""))[1])
    df["airline"] = df["airline"].where(df["airline"] != "", "Autre / inconnue")

    def phase(r):
        if r["on_ground"]:
            return "Au sol"
        if r["vrate_ms"] > 2:
            return "Montée"
        if r["vrate_ms"] < -2:
            return "Descente"
        return "Croisière"
    df["phase"] = df.apply(phase, axis=1)
    df["emergency"] = df["squawk"].map({"7500": "Détournement (7500)", "7600": "Panne radio (7600)", "7700": "Urgence générale (7700)"}).fillna("")
    return df


def get_states(bbox, mode: str = "auto"):
    """mode: 'auto' (OpenSky puis simulation), 'opensky' (erreur si indisponible), 'simulation'.
    Retourne (DataFrame enrichi, meta{source, live, message, time})."""
    if mode in ("auto", "opensky"):
        try:
            df = fetch_opensky(bbox)
            return enrich(df), {"source": "OpenSky Network", "live": True, "message": "", "time": time.time()}
        except OpenSkyError as e:
            if mode == "opensky":
                raise
            msg = f"OpenSky indisponible : {e}. Données simulées."
    else:
        msg = "Mode simulation sélectionné."
    return enrich(simulate_states(bbox)), {"source": "Simulation", "live": False, "message": msg, "time": time.time()}
