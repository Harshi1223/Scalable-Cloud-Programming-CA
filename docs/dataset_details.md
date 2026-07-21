# RouteWatch Dataset Details

## Confirmed from GTFS_Realtime.zip downloaded 28 June 2026

Feed publisher: National Transport Authority
Valid from: 28 June 2026
Valid to: 28 June 2027
Licence: CC BY 4.0

## Operators Confirmed from agency.txt

Dublin Bus agency_id 1 — 114 routes — IN SCOPE
Go-Ahead Ireland agency_id 03C — 38 routes — IN SCOPE
Luas agency_id 10000 — 2 routes — IN SCOPE
Irish Rail agency_id IR — 15 Dublin routes — IN SCOPE
Bus Eireann agency_id 2 — 219 routes — NOT IN SCOPE
Waterford city agency_id WFRD — 5 routes — NOT IN SCOPE

Total Dublin routes in scope: 169

## Irish Rail Routes Included

BRAY-HOWTH-I — DART Bray to Howth
DUB-BFT-I — Belfast to Dublin Connolly
DUB-BFT-O — Dublin Connolly to Belfast
DUB-CORK-O — Dublin Heuston to Cork
DUB-DRO/DUN-O — Dublin Connolly to Drogheda and Dundalk
DUB-EUROPORT-I — Dublin Connolly to Rosslare Europort
DUB-GALWAY-O — Dublin Heuston to Galway
DUB-LIMERICK-I — Dublin Heuston to Limerick
DUB-MAYNOOTH-O — Dublin Connolly to Maynooth
DUB-NEN-LIM-I — Dublin Heuston to Limerick via Nenagh
DUB-PORTLAOIS-O — Dublin to Portlaoise commuter
DUB-SLIGO-O — Dublin Connolly to Sligo
DUB-TRALEE-O — Dublin Heuston to Tralee
DUB-WATERFORD-I — Dublin Heuston to Waterford
DUB-WESTPORT-I — Dublin Heuston to Westport

## Irish Rail Routes Excluded — No Dublin Stop

GALWAY-LIM-I, LIM-BALLYBROP-I, LIMERICK-WAT-O, MAL-COBH-O

## Key Irish Rail Stop IDs Confirmed

8220IR0007 — Dublin Connolly — 1246 daily trips
8220IR0132 — Dublin Heuston — 268 daily trips
8220IR0135 — Grand Canal Dock — 615 daily trips
8220IR0134 — Dublin Pearse — 662 daily trips
8220IR0025 — Tara Street — 662 daily trips
8260IR0054 — Newbridge — 119 daily trips
8260IR0063 — Hazelhatch and Celbridge — 123 daily trips

## API Details

Endpoint: https://api.nationaltransport.ie/gtfsr/v2/TripUpdates
Auth: x-api-key header
Format: Binary protobuf
Update frequency: Every 60 seconds
Rate limit: 1 call per 60 seconds per key
Registration: https://developer.nationaltransport.ie
Cost: Free
Licence: CC BY 4.0

## Data Volume Estimates for Dublin Scope

Peak hours 7am to 9am and 4pm to 7pm: roughly 8000 records per poll
Off peak daytime: roughly 4000 records per poll
Evening: roughly 2500 records per poll
Night: roughly 500 records per poll
Daily total: approximately 3.5 million records
Daily storage compressed: approximately 350MB
Over 5 weeks: approximately 12GB total in S3