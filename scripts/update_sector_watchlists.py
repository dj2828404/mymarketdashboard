"""Generate docs/data/sectors/watchlist.json for EOD Sector & Sub-Category Watchlists.

Classifies all tracked NSE stocks into Indian Sector -> Sub-Category groups
with curated theme overrides (Defence & Shipbuilding, Battery & BESS Chemicals,
Railways, Precision Engineering, Cables, Transformers, Solar, EMS, ETFs) before
falling back to TradingView sub-industry & NSE sector mappings.
Outputs EOD metrics and clean NSE:SYMBOL support for TradingCharts.co import.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
import numpy as np

ROOT = Path(__file__).resolve().parent.parent
STATE_PATH = ROOT / "data_cache" / "monitor_state.npz"
OUT_PATH = ROOT / "docs" / "data" / "sectors" / "watchlist.json"

SECTOR_ORDER = [
    "Defence, Aerospace & Shipbuilding",
    "Capital Goods & Engineering",
    "Power, Solar & Renewables",
    "Chemicals",
    "IT, Tech & Telecom",
    "Financial Services",
    "Healthcare & Pharma",
    "Auto & Ancillaries",
    "Metals, Mining & Building Materials",
    "Infrastructure, EPC & Realty",
    "Consumer, FMCG & Retail",
    "Oil, Gas & Refining",
    "Paper, Agro & Diversified",
    "ETFs & Index Funds",
]

# Curated Indian market theme overrides: symbol -> (Sector, Sub-Category)
SYMBOL_OVERRIDES: dict[str, tuple[str, str]] = {}

def _add_group(sector: str, sub: str, syms: list[str]) -> None:
    for sym in syms:
        SYMBOL_OVERRIDES[sym] = (sector, sub)

# 1. Defence, Aerospace & Shipbuilding
_add_group("Defence, Aerospace & Shipbuilding", "Aerospace & Defence Electronics", [
    "HAL", "BEL", "BDL", "DATAPATTNS", "PARAS", "SOLARINDS", "ASTRAMICRO",
    "ZENTEC", "MTARTECH", "DCXINDIA", "AVANTEL", "APOLLO", "IDEAFORGE",
    "DRONE", "NIBE", "MIDHANI", "PREMEXPLN", "SIKA", "KRISHNADEF", "TONBO",
    "AEQUS", "ROSSELLIND", "TANAA", "TANEJA", "TAALENT", "HIGHENERGY",
])
_add_group("Defence, Aerospace & Shipbuilding", "Shipbuilding & Naval", [
    "MAZDOCK", "COCHINSHIP", "GRSE", "KNOWLEDGE", "SHREEJISPG",
])

# 2. Chemicals -> Battery & BESS Chemicals (user-requested BESS theme)
_add_group("Chemicals", "Battery & BESS Chemicals", [
    "NEOGEN", "HSCL", "FLUOROCHEM", "TATACHEM", "PCBL", "AETHER", "ACUTAAS",
    "GRAPHITE", "HEGRAPHITE", "CHEMCON", "CLEAN", "GULFOILLUB", "HBLENGINE",
])

# 3. Capital Goods & Engineering sub-themes
_add_group("Capital Goods & Engineering", "Railways, Wagons & Infra Eq.", [
    "TITAGARH", "TEXRAIL", "JWL", "BEML", "RAILTEL", "RVNL", "IRCON",
    "RITES", "IRCTC", "CONCOR", "ORIENTALTL", "KERNEX", "HINDRECT",
    "TWL", "BHEL",
])
_add_group("Capital Goods & Engineering", "Transformers, Switchgear & Power Eq.", [
    "ABB", "SIEMENS", "CGPOWER", "CUMMINSIND", "POWERINDIA", "TARIL",
    "VOLTAMP", "TDPOWERSYS", "THERMAX", "GENUSPOWER", "HPL", "SCHNEIDER",
    "TRITURBINE", "SHILCHAR", "INDOTECH", "MARSONS", "DANISH", "MODISNME",
    "GEVT&D", "GET&D", "GVT&D", "KIRLOSENG", "ISGEC",
])
_add_group("Capital Goods & Engineering", "Cables, Wires & Conductors", [
    "POLYCAB", "KEI", "FINCABLES", "RRKABEL", "APARINDS", "PARAMOUNT",
    "DIAMONDYD", "DIACABS", "PLAZACABLE", "DYNAMIC", "CORD", "VGUARD",
    "HAVELLS",
])
_add_group("Capital Goods & Engineering", "Precision Engg, Bearings & Castings", [
    "TIMKEN", "SKFINDIA", "SCHAEFFLER", "NRBBEARING", "MENONBE", "BIMETAL",
    "AIAENG", "CRAFTSMAN", "PTCIL", "RACLGEAR", "MMFL", "RKFORGE",
    "BHARATFORG", "ELECTCAST", "ROLEXRINGS", "HAPPYFORGE", "BALUFORGE",
    "SHANTIGEAR", "ELECON", "HLEGLAS", "GMRP&UI", "RATNAMANI", "MAHASTEEL",
    "SUNCLAY", "SANSERA", "ENDURANCE", "UNIPARTS", "NELCAST", "STEELCAS",
])
_add_group("Capital Goods & Engineering", "EMS, PCBs & Semiconductors", [
    "DIXON", "KAYNES", "SYRMA", "AMBER", "PGEL", "AVALON", "EPACK",
    "CENTUM", "CYIENTDLM", "ELIN", "VINYAS", "SAHASRA", "SPELS", "MOSCHIP",
    "RIR", "ASMS", "MICEL", "EPACKPEB", "PGIL",
])
_add_group("Capital Goods & Engineering", "Industrial Machinery & Pumps", [
    "ELGIEQUIP", "KIRLOSBROS", "KSB", "SHAKTIPUMP", "ROTO", "PRAJIND",
    "WPIL", "INGERRAND", "DISAINDIA", "TIIL", "KENNAMET", "CARBORUNIV",
    "GRINDWELL", "WENDT", "TEXINFRA", "ACE", "ACTIONCONST",
])

# 4. Power, Solar & Renewables
_add_group("Power, Solar & Renewables", "Solar, Wind & Renewables", [
    "WAAREEENER", "PREMIERENE", "SUZLON", "INOXWIND", "INOXGREEN", "KPIGREEN",
    "SWSOLAR", "ADANIGREEN", "NTPCGREEN", "WAAREERTL", "WAAREEINDO",
    "WEBELSOLAR", "VIKRAMSOLR", "EMMVEE", "SURANASOL", "SAHAJSOLAR", "INA",
    "UTLSOLAR", "ALPA", "ACMESOLAR", "ORIOPWR", "GENSOL", "KPEL", "JNPR",
    "RELTD", "UEL", "BORORENEW", "CLEANMAX",
])

# 5. Auto & Ancillaries -> Tyres, Batteries & EV Components
_add_group("Auto & Ancillaries", "Tyres, Batteries & EV Components", [
    "EXIDEIND", "ARE&M", "EVEREADY", "NIPPOBATRY", "APOLLOTYRE", "MRF",
    "BALKRISIND", "CEATLTD", "JKTYRE", "TVSSRICHAK", "GOODYEAR", "OLECTRA",
    "JBM", "JBMA", "GREAVESCOT", "ATHERENERG", "OLAELEC", "WARDWIZARD",
    "SERVOTECH", "SONACOMS", "MOTHERSON", "MSUMI", "FIEMIND",
])

# TradingView (sector, industry) -> (Main Sector, Sub-Category)
TV_TO_TAXONOMY: dict[tuple[str, str], tuple[str, str]] = {
    # Defence
    ("Electronic Technology", "Aerospace & Defense"): ("Defence, Aerospace & Shipbuilding", "Aerospace & Defence Electronics"),

    # Capital Goods & Engineering
    ("Producer Manufacturing", "Electrical Products"): ("Capital Goods & Engineering", "Transformers, Switchgear & Power Eq."),
    ("Electronic Technology", "Electronic Equipment/Instruments"): ("Capital Goods & Engineering", "Transformers, Switchgear & Power Eq."),
    ("Producer Manufacturing", "Metal Fabrication"): ("Capital Goods & Engineering", "Precision Engg, Bearings & Castings"),
    ("Producer Manufacturing", "Industrial Machinery"): ("Capital Goods & Engineering", "Industrial Machinery & Pumps"),
    ("Producer Manufacturing", "Trucks/Construction/Farm Machinery"): ("Capital Goods & Engineering", "Industrial Machinery & Pumps"),
    ("Electronic Technology", "Electronic Production Equipment"): ("Capital Goods & Engineering", "EMS, PCBs & Semiconductors"),
    ("Electronic Technology", "Electronic Components"): ("Capital Goods & Engineering", "EMS, PCBs & Semiconductors"),
    ("Electronic Technology", "Semiconductors"): ("Capital Goods & Engineering", "EMS, PCBs & Semiconductors"),
    ("Electronic Technology", "Computer Peripherals"): ("Capital Goods & Engineering", "EMS, PCBs & Semiconductors"),
    ("Process Industries", "Containers/Packaging"): ("Capital Goods & Engineering", "Packaging & Containers"),
    ("Producer Manufacturing", "Industrial Conglomerates"): ("Capital Goods & Engineering", "Industrial Equipment & Tools"),
    ("Producer Manufacturing", "Miscellaneous Manufacturing"): ("Capital Goods & Engineering", "Industrial Equipment & Tools"),
    ("Producer Manufacturing", "Office Equipment/Supplies"): ("Capital Goods & Engineering", "Industrial Equipment & Tools"),
    ("Producer Manufacturing", "Building Products"): ("Capital Goods & Engineering", "Industrial Equipment & Tools"),
    ("Consumer Durables", "Tools & Hardware"): ("Capital Goods & Engineering", "Industrial Equipment & Tools"),

    # Power, Solar & Renewables
    ("Utilities", "Alternative Power Generation"): ("Power, Solar & Renewables", "Solar, Wind & Renewables"),
    ("Utilities", "Electric Utilities"): ("Power, Solar & Renewables", "Power Generation & Transmission"),
    ("Utilities", "Gas Distributors"): ("Power, Solar & Renewables", "Gas, Water & City Gas"),
    ("Utilities", "Water Utilities"): ("Power, Solar & Renewables", "Gas, Water & City Gas"),

    # Chemicals
    ("Process Industries", "Chemicals: Specialty"): ("Chemicals", "Specialty & Fluorochemicals"),
    ("Process Industries", "Chemicals: Agricultural"): ("Chemicals", "Agrochemicals & Fertilizers"),
    ("Process Industries", "Chemicals: Major Diversified"): ("Chemicals", "Bulk & Industrial Chemicals"),
    ("Process Industries", "Industrial Specialties"): ("Chemicals", "Bulk & Industrial Chemicals"),

    # IT, Tech & Telecom
    ("Technology Services", "Information Technology Services"): ("IT, Tech & Telecom", "IT Services & Consulting"),
    ("Technology Services", "Packaged Software"): ("IT, Tech & Telecom", "SaaS, Platforms & Fintech Tech"),
    ("Technology Services", "Internet Software/Services"): ("IT, Tech & Telecom", "SaaS, Platforms & Fintech Tech"),
    ("Technology Services", "Data Processing Services"): ("IT, Tech & Telecom", "Data Processing & BPO"),
    ("Communications", "Major Telecommunications"): ("IT, Tech & Telecom", "Telecom & Networking Eq."),
    ("Communications", "Specialty Telecommunications"): ("IT, Tech & Telecom", "Telecom & Networking Eq."),
    ("Communications", "Wireless Telecommunications"): ("IT, Tech & Telecom", "Telecom & Networking Eq."),
    ("Electronic Technology", "Telecommunications Equipment"): ("IT, Tech & Telecom", "Telecom & Networking Eq."),
    ("Electronic Technology", "Computer Communications"): ("IT, Tech & Telecom", "Telecom & Networking Eq."),

    # Financial Services
    ("Finance", "Major Banks"): ("Financial Services", "Private & PSU Banks"),
    ("Finance", "Regional Banks"): ("Financial Services", "Private & PSU Banks"),
    ("Finance", "Finance/Rental/Leasing"): ("Financial Services", "NBFCs, Housing & Microfinance"),
    ("Finance", "Financial Conglomerates"): ("Financial Services", "NBFCs, Housing & Microfinance"),
    ("Finance", "Investment Banks/Brokers"): ("Financial Services", "Capital Markets, Brokers & AMCs"),
    ("Finance", "Investment Managers"): ("Financial Services", "Capital Markets, Brokers & AMCs"),
    ("Finance", "Life/Health Insurance"): ("Financial Services", "Insurance (Life & General)"),
    ("Finance", "Multi-Line Insurance"): ("Financial Services", "Insurance (Life & General)"),
    ("Finance", "Specialty Insurance"): ("Financial Services", "Insurance (Life & General)"),
    ("Finance", "Insurance Brokers/Services"): ("Financial Services", "Insurance (Life & General)"),

    # ETFs & Index Funds
    ("Miscellaneous", "Investment Trusts/Mutual Funds"): ("ETFs & Index Funds", "Nifty, Gold, Silver & Thematic ETFs"),

    # Healthcare & Pharma
    ("Health Technology", "Pharmaceuticals: Major"): ("Healthcare & Pharma", "Pharma Formulations & API"),
    ("Health Technology", "Pharmaceuticals: Generic"): ("Healthcare & Pharma", "Pharma Formulations & API"),
    ("Health Technology", "Pharmaceuticals: Other"): ("Healthcare & Pharma", "Pharma Formulations & API"),
    ("Health Technology", "Biotechnology"): ("Healthcare & Pharma", "Biotech & CRAMS"),
    ("Health Services", "Hospital/Nursing Management"): ("Healthcare & Pharma", "Hospitals & Diagnostics"),
    ("Health Services", "Medical/Nursing Services"): ("Healthcare & Pharma", "Hospitals & Diagnostics"),
    ("Health Technology", "Medical Specialties"): ("Healthcare & Pharma", "Medical Devices & Equipment"),
    ("Distribution Services", "Medical Distributors"): ("Healthcare & Pharma", "Medical Devices & Equipment"),

    # Auto & Ancillaries
    ("Consumer Durables", "Motor Vehicles"): ("Auto & Ancillaries", "OEM Vehicles & Tractors"),
    ("Producer Manufacturing", "Auto Parts: OEM"): ("Auto & Ancillaries", "Auto Components & Forgings"),
    ("Consumer Durables", "Automotive Aftermarket"): ("Auto & Ancillaries", "Tyres, Batteries & EV Components"),

    # Metals, Mining & Building Materials
    ("Non-Energy Minerals", "Steel"): ("Metals, Mining & Building Materials", "Steel & Ferrous Metals"),
    ("Non-Energy Minerals", "Aluminum"): ("Metals, Mining & Building Materials", "Non-Ferrous (Alu, Copper, Zinc)"),
    ("Non-Energy Minerals", "Precious Metals"): ("Metals, Mining & Building Materials", "Non-Ferrous (Alu, Copper, Zinc)"),
    ("Non-Energy Minerals", "Construction Materials"): ("Metals, Mining & Building Materials", "Cement & Construction Materials"),
    ("Non-Energy Minerals", "Other Metals/Minerals"): ("Metals, Mining & Building Materials", "Coal, Minerals & Refractories"),
    ("Energy Minerals", "Coal"): ("Metals, Mining & Building Materials", "Coal, Minerals & Refractories"),

    # Infrastructure, EPC & Realty
    ("Industrial Services", "Engineering & Construction"): ("Infrastructure, EPC & Realty", "EPC & Heavy Construction"),
    ("Industrial Services", "Environmental Services"): ("Infrastructure, EPC & Realty", "EPC & Heavy Construction"),
    ("Finance", "Real Estate Development"): ("Infrastructure, EPC & Realty", "Real Estate & REITs"),
    ("Finance", "Real Estate Investment Trusts"): ("Infrastructure, EPC & Realty", "Real Estate & REITs"),
    ("Consumer Durables", "Homebuilding"): ("Infrastructure, EPC & Realty", "Real Estate & REITs"),
    ("Transportation", "Marine Shipping"): ("Infrastructure, EPC & Realty", "Ports, Shipping & Logistics"),
    ("Transportation", "Air Freight/Couriers"): ("Infrastructure, EPC & Realty", "Ports, Shipping & Logistics"),
    ("Transportation", "Trucking"): ("Infrastructure, EPC & Realty", "Ports, Shipping & Logistics"),
    ("Transportation", "Other Transportation"): ("Infrastructure, EPC & Realty", "Ports, Shipping & Logistics"),
    ("Transportation", "Airlines"): ("Infrastructure, EPC & Realty", "Airlines & Transport"),
    ("Transportation", "Railroads"): ("Infrastructure, EPC & Realty", "Airlines & Transport"),

    # Consumer, FMCG & Retail
    ("Consumer Non-Durables", "Food: Major Diversified"): ("Consumer, FMCG & Retail", "FMCG, Food & Beverages"),
    ("Consumer Non-Durables", "Food: Specialty/Candy"): ("Consumer, FMCG & Retail", "FMCG, Food & Beverages"),
    ("Consumer Non-Durables", "Food: Meat/Fish/Dairy"): ("Consumer, FMCG & Retail", "FMCG, Food & Beverages"),
    ("Consumer Non-Durables", "Beverages: Alcoholic"): ("Consumer, FMCG & Retail", "FMCG, Food & Beverages"),
    ("Consumer Non-Durables", "Beverages: Non-Alcoholic"): ("Consumer, FMCG & Retail", "FMCG, Food & Beverages"),
    ("Consumer Non-Durables", "Household/Personal Care"): ("Consumer, FMCG & Retail", "FMCG, Food & Beverages"),
    ("Consumer Non-Durables", "Tobacco"): ("Consumer, FMCG & Retail", "FMCG, Food & Beverages"),
    ("Consumer Non-Durables", "Consumer Sundries"): ("Consumer, FMCG & Retail", "FMCG, Food & Beverages"),
    ("Consumer Non-Durables", "Apparel/Footwear"): ("Consumer, FMCG & Retail", "Apparel, Footwear & Textiles"),
    ("Process Industries", "Textiles"): ("Consumer, FMCG & Retail", "Apparel, Footwear & Textiles"),
    ("Retail Trade", "Apparel/Footwear Retail"): ("Consumer, FMCG & Retail", "Apparel, Footwear & Textiles"),
    ("Consumer Durables", "Electronics/Appliances"): ("Consumer, FMCG & Retail", "Consumer Durables & Appliances"),
    ("Consumer Durables", "Home Furnishings"): ("Consumer, FMCG & Retail", "Consumer Durables & Appliances"),
    ("Consumer Durables", "Other Consumer Specialties"): ("Consumer, FMCG & Retail", "Consumer Durables & Appliances"),
    ("Consumer Durables", "Recreational Products"): ("Consumer, FMCG & Retail", "Consumer Durables & Appliances"),
    ("Retail Trade", "Specialty Stores"): ("Consumer, FMCG & Retail", "Retail, E-Commerce & QSR"),
    ("Retail Trade", "Electronics/Appliance Stores"): ("Consumer, FMCG & Retail", "Retail, E-Commerce & QSR"),
    ("Retail Trade", "Food Retail"): ("Consumer, FMCG & Retail", "Retail, E-Commerce & QSR"),
    ("Retail Trade", "Internet Retail"): ("Consumer, FMCG & Retail", "Retail, E-Commerce & QSR"),
    ("Retail Trade", "Department Stores"): ("Consumer, FMCG & Retail", "Retail, E-Commerce & QSR"),
    ("Retail Trade", "Drugstore Chains"): ("Consumer, FMCG & Retail", "Retail, E-Commerce & QSR"),
    ("Retail Trade", "Home Improvement Chains"): ("Consumer, FMCG & Retail", "Retail, E-Commerce & QSR"),
    ("Retail Trade", "Catalog/Specialty Distribution"): ("Consumer, FMCG & Retail", "Retail, E-Commerce & QSR"),
    ("Consumer Services", "Restaurants"): ("Consumer, FMCG & Retail", "Retail, E-Commerce & QSR"),
    ("Consumer Services", "Hotels/Resorts/Cruise lines"): ("Consumer, FMCG & Retail", "Hotels, Travel, Media & Misc Services"),
    ("Consumer Services", "Movies/Entertainment"): ("Consumer, FMCG & Retail", "Hotels, Travel, Media & Misc Services"),
    ("Consumer Services", "Broadcasting"): ("Consumer, FMCG & Retail", "Hotels, Travel, Media & Misc Services"),
    ("Consumer Services", "Cable/Satellite TV"): ("Consumer, FMCG & Retail", "Hotels, Travel, Media & Misc Services"),
    ("Consumer Services", "Publishing: Books/Magazines"): ("Consumer, FMCG & Retail", "Hotels, Travel, Media & Misc Services"),
    ("Consumer Services", "Publishing: Newspapers"): ("Consumer, FMCG & Retail", "Hotels, Travel, Media & Misc Services"),
    ("Consumer Services", "Other Consumer Services"): ("Consumer, FMCG & Retail", "Hotels, Travel, Media & Misc Services"),

    # Oil, Gas & Refining
    ("Energy Minerals", "Oil Refining/Marketing"): ("Oil, Gas & Refining", "Refining, Marketing & Upstream"),
    ("Energy Minerals", "Integrated Oil"): ("Oil, Gas & Refining", "Refining, Marketing & Upstream"),
    ("Energy Minerals", "Oil & Gas Production"): ("Oil, Gas & Refining", "Refining, Marketing & Upstream"),
    ("Industrial Services", "Oilfield Services/Equipment"): ("Oil, Gas & Refining", "Oilfield Drilling & Pipelines"),
    ("Industrial Services", "Contract Drilling"): ("Oil, Gas & Refining", "Oilfield Drilling & Pipelines"),
    ("Industrial Services", "Oil & Gas Pipelines"): ("Oil, Gas & Refining", "Oilfield Drilling & Pipelines"),

    # Paper, Agro & Diversified
    ("Process Industries", "Agricultural Commodities/Milling"): ("Paper, Agro & Diversified", "Sugar, Agri Milling & Forestry"),
    ("Non-Energy Minerals", "Forest Products"): ("Paper, Agro & Diversified", "Sugar, Agri Milling & Forestry"),
    ("Distribution Services", "Food Distributors"): ("Paper, Agro & Diversified", "Sugar, Agri Milling & Forestry"),
    ("Process Industries", "Pulp & Paper"): ("Paper, Agro & Diversified", "Pulp, Paper & Commercial Services"),
    ("Commercial Services", "Miscellaneous Commercial Services"): ("Paper, Agro & Diversified", "Pulp, Paper & Commercial Services"),
    ("Commercial Services", "Advertising/Marketing Services"): ("Paper, Agro & Diversified", "Pulp, Paper & Commercial Services"),
    ("Commercial Services", "Personnel Services"): ("Paper, Agro & Diversified", "Pulp, Paper & Commercial Services"),
    ("Commercial Services", "Commercial Printing/Forms"): ("Paper, Agro & Diversified", "Pulp, Paper & Commercial Services"),
    ("Commercial Services", "Financial Publishing/Services"): ("Paper, Agro & Diversified", "Pulp, Paper & Commercial Services"),
    ("Distribution Services", "Wholesale Distributors"): ("Paper, Agro & Diversified", "Pulp, Paper & Commercial Services"),
    ("Distribution Services", "Electronics Distributors"): ("Paper, Agro & Diversified", "Pulp, Paper & Commercial Services"),
    ("Miscellaneous", "Miscellaneous"): ("Paper, Agro & Diversified", "Pulp, Paper & Commercial Services"),
}

NSE_FALLBACK: dict[str, tuple[str, str]] = {
    "Financial Services": ("Financial Services", "NBFCs, Housing & Microfinance"),
    "Capital Goods": ("Capital Goods & Engineering", "Industrial Equipment & Tools"),
    "Information Technology": ("IT, Tech & Telecom", "IT Services & Consulting"),
    "Healthcare": ("Healthcare & Pharma", "Pharma Formulations & API"),
    "Chemicals": ("Chemicals", "Specialty & Fluorochemicals"),
    "Automobile and Auto Components": ("Auto & Ancillaries", "Auto Components & Forgings"),
    "Consumer Durables": ("Consumer, FMCG & Retail", "Consumer Durables & Appliances"),
    "Fast Moving Consumer Goods": ("Consumer, FMCG & Retail", "FMCG, Food & Beverages"),
    "Consumer Services": ("Consumer, FMCG & Retail", "Hotels, Travel, Media & Misc Services"),
    "Media Entertainment & Publication": ("Consumer, FMCG & Retail", "Hotels, Travel, Media & Misc Services"),
    "Textiles": ("Consumer, FMCG & Retail", "Apparel, Footwear & Textiles"),
    "Construction": ("Infrastructure, EPC & Realty", "EPC & Heavy Construction"),
    "Realty": ("Infrastructure, EPC & Realty", "Real Estate & REITs"),
    "Services": ("Infrastructure, EPC & Realty", "Ports, Shipping & Logistics"),
    "Metals & Mining": ("Metals, Mining & Building Materials", "Steel & Ferrous Metals"),
    "Construction Materials": ("Metals, Mining & Building Materials", "Cement & Construction Materials"),
    "Power": ("Power, Solar & Renewables", "Power Generation & Transmission"),
    "Oil Gas & Consumable Fuels": ("Oil, Gas & Refining", "Refining, Marketing & Upstream"),
    "Telecommunication": ("IT, Tech & Telecom", "Telecom & Networking Eq."),
    "Forest Materials": ("Paper, Agro & Diversified", "Pulp, Paper & Commercial Services"),
}

ETF_TOKENS = ("ETF", "BEES", "IETF", "CASE", "GOLD1", "SILVER1", "NIFTY1", "MID150", "LIQUID", "ALPHA", "MOMENTUM", "SETFNIF", "NV20", "CONSUMP", "PHARMABEES", "BANKBEES", "ITBEES", "JUNIORBEES", "CPSEETF", "PSUBNKBEES", "MON100", "MAFANG", "MAHKTECH", "HNGSNGBEES")


def classify_stock(sym: str, tv_map: dict, nse_map: dict) -> tuple[str, str]:
    if sym in SYMBOL_OVERRIDES:
        return SYMBOL_OVERRIDES[sym]
    # Heuristic safety net for NSE ETFs missing TV metadata
    if any(tok in sym for tok in ("BEES", "IETF")) or sym.endswith("ETF"):
        return ("ETFs & Index Funds", "Nifty, Gold, Silver & Thematic ETFs")
    tv = tv_map.get(sym)
    if isinstance(tv, list) and len(tv) >= 2:
        mapped = TV_TO_TAXONOMY.get((tv[0], tv[1]))
        if mapped:
            return mapped
    nse_sec = nse_map.get(sym, "")
    if nse_sec in NSE_FALLBACK:
        return NSE_FALLBACK[nse_sec]
    return ("Paper, Agro & Diversified", "Pulp, Paper & Commercial Services")


def _load_json(path: Path) -> dict | list:
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}


def main() -> None:
    if not STATE_PATH.exists():
        print("monitor_state.npz missing — skipping EOD sector watchlists.")
        return

    s = np.load(STATE_PATH, allow_pickle=True)
    syms = [str(x) for x in s["symbols"]]
    dates = [str(x) for x in s["dates"]]
    C = s["C"].astype(np.float64)
    T = s["T"].astype(np.float64)
    O = s["O"].astype(np.float64)
    raw_last = s["raw_last_close"].astype(np.float64)

    n_dates, n_syms = C.shape
    if n_dates == 0 or n_syms == 0:
        print("Empty monitor_state — skipping.")
        return

    last_idx = n_dates - 1
    prev_idx = n_dates - 2 if n_dates >= 2 else 0
    base_date = dates[last_idx]

    tv_map = _load_json(ROOT / "data_cache" / "tv_sectors.json")
    nse_map = _load_json(ROOT / "data_cache" / "nse_sectors.json")
    fno_raw = _load_json(ROOT / "data_cache" / "fno_symbols.json")
    fno_set = set(fno_raw) if isinstance(fno_raw, list) else set()
    mcap_map = _load_json(ROOT / "data_cache" / "nse_mcap.json")
    if not isinstance(mcap_map, dict):
        mcap_map = {}

    stocks: list[dict] = []
    sec_counts: dict[str, int] = {}

    for j, sym in enumerate(syms):
        c = float(C[last_idx, j])
        if not np.isfinite(c) or c <= 0:
            continue
        pc = float(C[prev_idx, j]) if np.isfinite(C[prev_idx, j]) and C[prev_idx, j] > 0 else c
        pct = round(((c - pc) / pc) * 100.0, 2) if pc > 0 else 0.0

        # Active & Turnover 20D in Cr (monitor_state T is stored in Lakhs: 100 Lakhs = 1 Cr)
        t_win = T[max(0, n_dates - 20):n_dates, j]
        t_valid = t_win[np.isfinite(t_win) & (t_win > 0)]
        at20 = round(float(np.mean(t_valid)) / 100.0, 2) if len(t_valid) > 0 else 0.0

        # Simple Moving Averages on split-adjusted C
        col = C[:, j]
        def _sma(win: int) -> float | None:
            if n_dates < win:
                return None
            seg = col[n_dates - win:n_dates]
            if not np.all(np.isfinite(seg)):
                return None
            return float(np.mean(seg))

        sma10 = _sma(10)
        sma20 = _sma(20)
        sma50 = _sma(50)
        sma200 = _sma(200)

        a10 = 1 if (sma10 is not None and c > sma10) else 0
        a20 = 1 if (sma20 is not None and c > sma20) else 0
        a50 = 1 if (sma50 is not None and c > sma50) else 0
        a200 = 1 if (sma200 is not None and c > sma200) else 0
        vs20 = round(((c - sma20) / sma20) * 100.0, 2) if (sma20 is not None and sma20 > 0) else None

        # Minervini/Stockbee TI65 trend intensity (SMA7 / SMA65)
        sma7 = _sma(7)
        sma65 = _sma(65)
        ti65 = round(sma7 / sma65, 3) if (sma7 is not None and sma65 is not None and sma65 > 0) else None

        sec, sub = classify_stock(sym, tv_map if isinstance(tv_map, dict) else {}, nse_map if isinstance(nse_map, dict) else {})
        sec_counts[sec] = sec_counts.get(sec, 0) + 1

        raw_px = float(raw_last[j]) if np.isfinite(raw_last[j]) and raw_last[j] > 0 else c
        mc = mcap_map.get(sym)
        mc_val = round(float(mc), 1) if isinstance(mc, (int, float)) else None

        stocks.append({
            "s": sym,
            "sec": sec,
            "sub": sub,
            "f": 1 if sym in fno_set else 0,
            "mc": mc_val,
            "c": round(raw_px, 2),
            "pct": pct,
            "at20": at20,
            "a10": a10,
            "a20": a20,
            "a50": a50,
            "a200": a200,
            "vs20": vs20,
            "ti65": ti65,
        })

    # Sort stocks deterministically: 20D avg turnover descending, then symbol
    stocks.sort(key=lambda x: (-x["at20"], x["s"]))

    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "base_date": base_date,
        "count": len(stocks),
        "sectors_order": SECTOR_ORDER,
        "stocks": stocks,
    }
    OUT_PATH.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
    print(f"Wrote {OUT_PATH.name}: {len(stocks)} stocks across {len(sec_counts)} sectors (base_date={base_date}).")


if __name__ == "__main__":
    main()
