import json
import re
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from io import StringIO
from pathlib import Path
import pandas as pd
import requests

NCAA_NET_URL = "https://www.ncaa.com/rankings/basketball-women/d1/ncaa-womens-basketball-net-rankings"
ESPN_TEAMS_URL = "https://site.api.espn.com/apis/site/v2/sports/basketball/womens-college-basketball/teams?limit=500"
ESPN_SCHED_TEMPLATE = "https://site.api.espn.com/apis/site/v2/sports/basketball/womens-college-basketball/teams/{team_id}/schedule"

# Comprehensive NCAA.com School -> ESPN location/displayName aliases
NCAA_TO_ESPN_ALIASES = {
    "nc state": ["nc state", "north carolina state"],
    "miami (fl)": ["miami", "miami hurricanes"],
    "miami (oh)": ["miami (oh)", "miami redhawks"],
    "southern california": ["usc", "southern california"],
    "uconn": ["uconn", "connecticut"],
    "ole miss": ["ole miss", "mississippi"],
    "pitt": ["pittsburgh", "pitt"],
    "smu": ["smu", "southern methodist"],
    "unlv": ["unlv", "nevada-las vegas"],
    "ucf": ["ucf", "central florida"],
    "vcu": ["vcu", "virginia commonwealth"],
    "utep": ["utep", "texas-el paso"],
    "utsa": ["utsa", "texas-san antonio"],
    "byu": ["byu", "brigham young"],
    "lsu": ["lsu", "louisiana state"],
    "tcu": ["tcu", "texas christian"],
    "uab": ["uab", "alabama-birmingham"],
    "uic": ["uic", "illinois-chicago"],
    "siue": ["siu edwardsville", "siue"],
    "liu": ["long island university", "liu"],
    "fdu": ["fairleigh dickinson", "fdu"],
    "njit": ["njit"],
    "umbc": ["umbc", "maryland-baltimore county"],
    "uncw": ["unc wilmington", "uncw"],
    "uncg": ["unc greensboro", "uncg"],
    "unca": ["unc asheville"],
    "ut martin": ["tennessee-martin", "ut martin"],
    "ut arlington": ["ut arlington", "texas-arlington"],
    "utrgv": ["ut rio grande valley", "utrgv"],
    "ul monroe": ["ul monroe", "louisiana-monroe"],
    "louisiana": ["louisiana", "louisiana-lafayette"],
    "uni": ["northern iowa", "uni"],
    "st. john's (ny)": ["st. john's", "saint john's"],
    "saint mary's (ca)": ["saint mary's", "st. mary's"],
    "saint joseph's": ["saint joseph's", "st. joseph's"],
    "saint louis": ["saint louis", "st. louis"],
    "st. bonaventure": ["st. bonaventure", "saint bonaventure"],
    "st. thomas (mn)": ["st. thomas-minnesota", "st. thomas (mn)", "st. thomas"],
    "saint peter's": ["saint peter's", "st. peter's"],
    "saint francis (pa)": ["saint francis", "st. francis (pa)"],
    "mount st. mary's": ["mount st. mary's", "mt. st. mary's"],
    "loyola marymount": ["loyola marymount", "lmu"],
    "loyola chicago": ["loyola chicago", "loyola (il)"],
    "loyola maryland": ["loyola maryland", "loyola (md)"],
    "cal poly": ["cal poly", "california polytechnic"],
    "csun": ["cal state northridge", "csun"],
    "cal st. fullerton": ["cal state fullerton"],
    "cal st. bakersfield": ["cal state bakersfield"],
    "uc san diego": ["uc san diego"],
    "uc santa barbara": ["uc santa barbara"],
    "uc davis": ["uc davis"],
    "uc irvine": ["uc irvine"],
    "uc riverside": ["uc riverside"],
    "california baptist": ["california baptist", "cal baptist"],
    "san jose st.": ["san josé state", "san jose state"],
    "fresno st.": ["fresno state"],
    "san diego st.": ["san diego state"],
    "oregon st.": ["oregon state"],
    "washington st.": ["washington state"],
    "florida st.": ["florida state"],
    "michigan st.": ["michigan state"],
    "ohio st.": ["ohio state"],
    "penn st.": ["penn state"],
    "iowa st.": ["iowa state"],
    "kansas st.": ["kansas state"],
    "oklahoma st.": ["oklahoma state"],
    "arizona st.": ["arizona state"],
    "colorado st.": ["colorado state"],
    "boise st.": ["boise state"],
    "utah st.": ["utah state"],
    "mississippi st.": ["mississippi state"],
    "wichita st.": ["wichita state"],
    "murray st.": ["murray state"],
    "missouri st.": ["missouri state"],
    "indiana st.": ["indiana state"],
    "illinois st.": ["illinois state"],
    "kent st.": ["kent state"],
    "ball st.": ["ball state"],
    "georgia st.": ["georgia state"],
    "app state": ["app state", "appalachian state"],
    "texas st.": ["texas state"],
    "arkansas st.": ["arkansas state"],
    "sam houston": ["sam houston", "sam houston state"],
    "stephen f. austin": ["stephen f. austin", "sfa"],
    "a&m-corpus christi": ["texas a&m-corpus christi"],
    "east texas a&m": ["east texas a&m", "texas a&m-commerce"],
    "queens (nc)": ["queens university", "queens (nc)"],
    "west ga.": ["west georgia"],
    "mercyhurst": ["mercyhurst"],
    "le moyne": ["le moyne"],
    "stonehill": ["stonehill"],
    "lindenwood": ["lindenwood"],
    "southern ind.": ["southern indiana"],
    "tarleton st.": ["tarleton state"],
    "utah tech": ["utah tech", "dixie state"],
    "seattle u": ["seattle u", "seattle"],
    "omaha": ["omaha", "nebraska-omaha"],
    "kc": ["kansas city", "umkc"],
    "etsu": ["east tennessee state", "etsu"],
    "fgcu": ["florida gulf coast", "fgcu"],
    "fiu": ["florida international", "fiu"],
    "fau": ["florida atlantic", "fau"],
    "iu indy": ["iu indianapolis", "iupui", "iu indy"],
    "grambling": ["grambling", "grambling state"],
    "prairie view": ["prairie view a&m", "prairie view"],
    "ark.-pine bluff": ["arkansas-pine bluff"],
    "bethune-cookman": ["bethune-cookman"],
    "n.c. a&t": ["north carolina a&t"],
    "n.c. central": ["north carolina central"],
    "south carolina st.": ["south carolina state"],
    "alabama st.": ["alabama state"],
    "alabama a&m": ["alabama a&m"],
    "alcorn": ["alcorn state"],
    "jackson st.": ["jackson state"],
    "mississippi val.": ["mississippi valley state"],
    "southern u.": ["southern", "southern university"],
    "texas southern": ["texas southern"],
    "coppin st.": ["coppin state"],
    "morgan st.": ["morgan state"],
    "norfolk st.": ["norfolk state"],
    "delaware st.": ["delaware state"],
    "umes": ["maryland eastern shore", "umes"],
    "s.c. upstate": ["south carolina upstate", "usc upstate"],
    "charleston so.": ["charleston southern"],
    "gardner-webb": ["gardner-webb"],
    "presbyterian": ["presbyterian"],
    "col. of charleston": ["charleston", "college of charleston"],
    "william & mary": ["william & mary"],
    "stony brook": ["stony brook"],
    "monmouth": ["monmouth"],
    "army west point": ["army", "army west point"],
    "navy": ["navy"],
    "boston u.": ["boston university"],
    "holy cross": ["holy cross"],
    "colgate": ["colgate"],
    "lehigh": ["lehigh"],
    "lafayette": ["lafayette"],
    "bucknell": ["bucknell"],
    "american": ["american", "american university"],
    "george washington": ["george washington"],
    "george mason": ["george mason"],
    "massachusetts": ["massachusetts", "umass"],
    "rhode island": ["rhode island"],
    "la salle": ["la salle"],
    "saint joseph's": ["saint joseph's"],
    "duquesne": ["duquesne"],
    "davidson": ["davidson"],
    "richmond": ["richmond"],
    "fordham": ["fordham"],
    "dayton": ["dayton"],
}

SESSION = requests.Session()
SESSION.headers.update({
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
})


def normalize_name(name: str) -> str:
    s = name.lower().strip()
    s = s.replace("é", "e").replace("&", "and")
    # Convert trailing or standalone "st." -> "state" except for saints
    if not re.match(r"^st\.\s", s):
        s = re.sub(r"\bst\.?\b", "state", s)
    s = re.sub(r"\buniv\.?\b", "university", s)
    s = re.sub(r"[^a-z0-9\s]", "", s)
    return re.sub(r"\s+", " ", s).strip()


def get_quadrant(net_rank: int | None, site: str) -> str:
    if net_rank is None:
        return "Non-D1"
    if site == "H":
        if net_rank <= 25: return "Q1"
        if net_rank <= 55: return "Q2"
        if net_rank <= 90: return "Q3"
        return "Q4"
    elif site == "N":
        if net_rank <= 35: return "Q1"
        if net_rank <= 65: return "Q2"
        if net_rank <= 105: return "Q3"
        return "Q4"
    else:  # Away ("A")
        if net_rank <= 45: return "Q1"
        if net_rank <= 80: return "Q2"
        if net_rank <= 130: return "Q3"
        return "Q4"


def fetch_ncaa_net() -> dict:
    resp = SESSION.get(NCAA_NET_URL, timeout=25)
    resp.raise_for_status()
    tables = pd.read_html(StringIO(resp.text))
    if not tables:
        raise RuntimeError("No tables found on NCAA NET page.")
    df = tables[0]
    df.columns = [str(c).strip() for c in df.columns]

    ncaa_teams = {}
    for _, row in df.iterrows():
        school = str(row.get("School", "")).strip()
        if not school or school.lower() == "nan":
            continue
        rank = int(row["Rank"])
        prev = int(row["Previous"]) if str(row.get("Previous", "")).isdigit() else rank
        entry = {
            "rank": rank,
            "previous": prev,
            "school": school,
            "conference": str(row.get("Conference", "")).strip(),
            "record": str(row.get("Record", "")).strip(),
            "road": str(row.get("Road", "")).strip(),
            "neutral": str(row.get("Neutral", "")).strip(),
            "home": str(row.get("Home", "")).strip(),
            "non_div1": str(row.get("Non-Div I", "0-0")).strip(),
            "q1": str(row.get("Quad 1", "0-0")).strip(),
            "q2": str(row.get("Quad 2", "0-0")).strip(),
            "q3": str(row.get("Quad 3", "0-0")).strip(),
            "q4": str(row.get("Quad 4", "0-0")).strip(),
        }
        ncaa_teams[normalize_name(school)] = entry
    return ncaa_teams


def fetch_espn_teams() -> list[dict]:
    resp = SESSION.get(ESPN_TEAMS_URL, timeout=25)
    resp.raise_for_status()
    data = resp.json()
    raw_teams = (
        data.get("sports", [{}])[0]
        .get("leagues", [{}])[0]
        .get("teams", [])
    )
    espn_list = []
    for item in raw_teams:
        t = item.get("team", {})
        logos = t.get("logos", [])
        espn_list.append({
            "espn_id": str(t["id"]),
            "location": t.get("location", ""),
            "short_name": t.get("shortDisplayName", ""),
            "display_name": t.get("displayName", ""),
            "slug": t.get("slug", str(t["id"])),
            "color": f"#{t['color']}" if t.get("color") else "#003262",
            "alt_color": f"#{t['alternateColor']}" if t.get("alternateColor") else "#FDB515",
            "logo": logos[0]["href"] if logos else "",
        })
    return espn_list


def build_team_crosswalk(ncaa_teams: dict, espn_teams: list[dict]):
    """Map every NCAA NET team to its ESPN metadata and vice versa."""
    espn_by_norm = {}
    for et in espn_teams:
        for field in (et["location"], et["short_name"], et["display_name"]):
            if field:
                espn_by_norm.setdefault(normalize_name(field), et)

    # Disambiguate Miami (FL) vs Miami (OH) explicitly
    for et in espn_teams:
        if et["espn_id"] == "2390":  # Miami Hurricanes
            espn_by_norm["miami fl"] = et
            espn_by_norm["miami"] = et
        elif et["espn_id"] == "193":  # Miami (OH) RedHawks
            espn_by_norm["miami oh"] = et

    matched_teams = []
    espn_id_to_net = {}

    for norm_ncaa, net_entry in ncaa_teams.items():
        school_lower = net_entry["school"].lower().strip()
        espn_match = None

        # 1. Explicit alias check
        if school_lower in NCAA_TO_ESPN_ALIASES:
            for alias in NCAA_TO_ESPN_ALIASES[school_lower]:
                norm_alias = normalize_name(alias)
                if norm_alias in espn_by_norm:
                    espn_match = espn_by_norm[norm_alias]
                    break

        # 2. Direct normalized match
        if not espn_match and norm_ncaa in espn_by_norm:
            espn_match = espn_by_norm[norm_ncaa]

        if espn_match:
            merged = {**net_entry, **espn_match}
            matched_teams.append(merged)
            espn_id_to_net[espn_match["espn_id"]] = net_entry
        else:
            print(f"[WARN] Unmatched NCAA school: {net_entry['school']}")

    matched_teams.sort(key=lambda x: x["rank"])
    return matched_teams, espn_id_to_net


def fetch_team_schedule(team: dict, espn_id_to_net: dict) -> tuple[str, list[dict]]:
    url = ESPN_SCHED_TEMPLATE.format(team_id=team["espn_id"])
    for attempt in range(3):
        try:
            resp = SESSION.get(url, timeout=20)
            resp.raise_for_status()
            data = resp.json()
            break
        except Exception:
            if attempt == 2:
                return team["espn_id"], []
            time.sleep(0.6 * (attempt + 1))

    games = []
    tid = team["espn_id"]

    for event in data.get("events", []):
        comp = event["competitions"][0]
        neutral = bool(comp.get("neutralSite", False))
        competitors = comp.get("competitors", [])

        self_comp = next((c for c in competitors if str(c["team"]["id"]) == tid), None)
        opp_comp = next((c for c in competitors if str(c["team"]["id"]) != tid), None)
        if not self_comp or not opp_comp:
            continue

        if neutral:
            site = "N"
        elif self_comp.get("homeAway") == "home":
            site = "H"
        else:
            site = "A"

        opp_team = opp_comp["team"]
        opp_id = str(opp_team.get("id", ""))
        opp_net_entry = espn_id_to_net.get(opp_id)
        net_rank = opp_net_entry["rank"] if opp_net_entry else None
        quadrant = get_quadrant(net_rank, site)

        status_type = comp.get("status", {}).get("type", {})
        completed = bool(status_type.get("completed", False))

        self_score = self_comp.get("score", {}).get("displayValue") if completed else None
        opp_score = opp_comp.get("score", {}).get("displayValue") if completed else None
        won = self_comp.get("winner") if completed else None

        opp_logos = opp_team.get("logos", [])
        games.append({
            "id": event["id"],
            "date": event["date"],
            "site": site,
            "opponent_id": opp_id,
            "opponent": opp_team.get("location", opp_team.get("shortDisplayName", "")),
            "opponent_full": opp_team.get("displayName", ""),
            "opponent_logo": opp_logos[0]["href"] if opp_logos else "",
            "conference_game": bool(comp.get("conferenceCompetition", False)),
            "net_rank": net_rank,
            "quadrant": quadrant,
            "completed": completed,
            "won": won,
            "team_score": self_score,
            "opp_score": opp_score,
        })

    return tid, games


def main():
    ncaa_teams = fetch_ncaa_net()
    espn_teams = fetch_espn_teams()
    matched_teams, espn_id_to_net = build_team_crosswalk(ncaa_teams, espn_teams)

    updated_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    out_dir = Path("data")
    teams_dir = out_dir / "teams"
    teams_dir.mkdir(parents=True, exist_ok=True)

    # Fetch all schedules concurrently
    schedules = {}
    with ThreadPoolExecutor(max_workers=12) as pool:
        futures = {
            pool.submit(fetch_team_schedule, t, espn_id_to_net): t["espn_id"]
            for t in matched_teams
        }
        for fut in as_completed(futures):
            tid, games = fut.result()
            schedules[tid] = games

    # Write individual team files + compact index
    index_entries = []
    for t in matched_teams:
        tid = t["espn_id"]
        team_payload = {
            "updated_utc": updated_utc,
            "team": t,
            "games": schedules.get(tid, []),
        }
        (teams_dir / f"{tid}.json").write_text(json.dumps(team_payload, separators=(",", ":")))

        index_entries.append({
            "espn_id": tid,
            "rank": t["rank"],
            "previous": t["previous"],
            "school": t["school"],
            "display_name": t["display_name"],
            "conference": t["conference"],
            "record": t["record"],
            "q1": t["q1"],
            "q2": t["q2"],
            "q3": t["q3"],
            "q4": t["q4"],
            "logo": t["logo"],
        })

    index_payload = {
        "updated_utc": updated_utc,
        "count": len(index_entries),
        "teams": index_entries,
    }
    (out_dir / "index.json").write_text(json.dumps(index_payload, separators=(",", ":")))
    print(f"Generated index + {len(index_entries)} team quadrant sheets.")


if __name__ == "__main__":
    main()
