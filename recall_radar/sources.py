"""The public NHTSA files this project reads, and their published column layouts.

Layouts follow NHTSA's own documents (CMPL.txt and RCL.txt). Files are tab-delimited,
have no header row and use YYYYMMDD dates.
"""
from dataclasses import dataclass, field

BASE = 'https://static.nhtsa.gov/odi/ffdd'

COMPLAINT_COLUMNS = [
    'cmplid', 'odino', 'mfr_name', 'maketxt', 'modeltxt', 'yeartxt', 'crash', 'faildate', 'fire', 'injured',
    'deaths', 'compdesc', 'city', 'state', 'vin', 'datea', 'ldate', 'miles', 'occurences', 'cdescr',
    'cmpl_type', 'police_rpt_yn', 'purch_dt', 'orig_owner_yn', 'anti_brakes_yn', 'cruise_cont_yn', 'num_cyls',
    'drive_train', 'fuel_sys', 'fuel_type', 'trans_type', 'veh_speed', 'dot', 'tire_size', 'loc_of_tire',
    'tire_fail_type', 'orig_equip_yn', 'manuf_dt', 'seat_type', 'restraint_type', 'dealer_name', 'dealer_tel',
    'dealer_city', 'dealer_state', 'dealer_zip', 'prod_type', 'repaired_yn', 'medical_attn', 'vehicles_towed_yn',
    'state_of_incident', 'vehicle_operator']

RECALL_COLUMNS = [
    'record_id', 'campno', 'maketxt', 'modeltxt', 'yeartxt', 'mfgcampno', 'compname', 'mfgname', 'bgman', 'endman',
    'rcltypecd', 'potaff', 'odate', 'influenced_by', 'mfgtxt', 'rcdate', 'datea', 'rpno', 'fmvss', 'desc_defect',
    'conequence_defect', 'corrective_action', 'notes', 'rcl_cmpt_id', 'mfr_comp_name', 'mfr_comp_desc',
    'mfr_comp_ptno', 'do_not_drive', 'park_outside']

# Kept out of the warehouse: the analysis never needs them, and they describe people or
# single vehicles (consumer city, partial VIN, dealer contact details, operator name).
COMPLAINT_DROPPED = ['city', 'vin', 'dealer_name', 'dealer_tel', 'dealer_city', 'dealer_state', 'dealer_zip',
                     'vehicle_operator', 'dot']


@dataclass(frozen=True)
class Source:
    name: str            # raw table name
    url: str
    columns: list
    dropped: list = field(default_factory=list)


SOURCES = [
    Source('complaints_2020_2024', f'{BASE}/cmpl/COMPLAINTS_RECEIVED_2020-2024.zip', COMPLAINT_COLUMNS, COMPLAINT_DROPPED),
    Source('complaints_2025_2026', f'{BASE}/cmpl/COMPLAINTS_RECEIVED_2025-2026.zip', COMPLAINT_COLUMNS, COMPLAINT_DROPPED),
    Source('recalls_post_2010', f'{BASE}/rcl/FLAT_RCL_POST_2010.zip', RECALL_COLUMNS),
]
BY_NAME = {s.name: s for s in SOURCES}
