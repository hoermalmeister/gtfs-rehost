# rapska_vozidba – zastávky z OSM

Generuje build (`osm_platforms.py`) z `osm/osm_dump.json`. Ruční párování: `osm_match.json`.


## Párování zastávek jízdního řádu na relace

| linka | jízdní řád | OSM (ref bez přípony) | zastávky navíc (časy dopočítané) |
|---|---|---|---|
| Barbat | 7 spárováno | – | – |
| Kampor | 7 spárováno | – | – |
| Lopar | 11 spárováno | – | – |
| Rijeka | 1 spárováno | SMRIKA → `ŠMRIKA` | – |

## Chybějící relace

- linka Rijeka: v OSM není relace

## Zastávky jízdního řádu, které chybí v relaci linky

Feed je bere podle ref z ostatních relací / sítě, ale do relace patří.

- linka Lopar: SUP_DRAGA_SKOLA, VIDASI, DUMICI

## Označník vybraný bez silnice

Označník pro směr se vybírá podle strany silnice, na které stojí (nejbližší silnice do 40 m). U těchto zastávek to nešlo (silnice chybí, oba označníky na stejné straně, křižovatka), takže rozhodla přípona _TAM/_ZPET podle ostatních zastávek linky nebo poloha dvojice.

- linka Lopar: GULICI
- linka Rijeka: BAKAR, BAKARAC, DRAMALJ, JADRANOVO, KRALJEVICA, SELCE, ŠMRIKA
