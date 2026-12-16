# velika_gorica – zastávky z OSM

Generuje build (`osm_platforms.py`) z `osm/osm_dump.json`. Ruční párování: `osm_match.json`.

## Chyby v OSM

- `ref=SISACKA_MRACLINSKA_B` je na 2 uzlech: [4013155938](https://www.openstreetmap.org/node/4013155938), [8043039705](https://www.openstreetmap.org/node/8043039705) – v GTFS dostanou přípony _A, _B
- `ref=CICKA_POLJANA_BRACO_A` je na 2 uzlech: [8442403322](https://www.openstreetmap.org/node/8442403322), [8442403323](https://www.openstreetmap.org/node/8442403323) – v GTFS dostanou přípony _A, _B
- `ref=SISACKA_MRACLINSKA_A` je na 2 uzlech: [8454377596](https://www.openstreetmap.org/node/8454377596), [14497389095](https://www.openstreetmap.org/node/14497389095) – v GTFS dostanou přípony _A, _B

## Párování zastávek jízdního řádu na relace

| linka | jízdní řád | OSM (ref bez přípony) | zastávky navíc (časy dopočítané) |
|---|---|---|---|
| 1 | 0 spárováno | – | – |
| 2 | 0 spárováno | – | – |
| 3 | 0 spárováno | – | – |
| 4 | 0 spárováno | – | – |
| 5 | 0 spárováno | – | – |
| 6 | 0 spárováno | – | – |
| 7 | 0 spárováno | – | – |
| 8 | 0 spárováno | – | – |
| 9 | 0 spárováno | – | – |
| 10 | 0 spárováno | – | – |
| 11 | 0 spárováno | – | – |
| 12 | 0 spárováno | – | – |
| 13 | 0 spárováno | – | – |
| 14 | 0 spárováno | – | – |
| 15 | 0 spárováno | – | – |
| 16 | 0 spárováno | – | – |

## Chybějící relace

- linka 1: v OSM není relace
- linka 2: v OSM není relace
- linka 3: v OSM není relace
- linka 4: v OSM není relace
- linka 5: v OSM není relace
- linka 6: v OSM není relace
- linka 7: v OSM není relace
- linka 8: v OSM není relace
- linka 9: v OSM není relace
- linka 10: v OSM není relace
- linka 11: v OSM není relace
- linka 12: v OSM není relace
- linka 13: v OSM není relace
- linka 14: v OSM není relace
- linka 15: v OSM není relace
- linka 16: v OSM není relace

## Označník vybraný bez silnice

Označník pro směr se vybírá podle strany silnice, na které stojí (nejbližší silnice do 40 m). U těchto zastávek to nešlo (silnice chybí, oba označníky na stejné straně, křižovatka), takže rozhodla přípona _TAM/_ZPET podle ostatních zastávek linky nebo poloha dvojice.

- linka 4: KUSANEC_OKUJSKI_PUT, PUT_ZA_KLJUCIC_BRDO
- linka 5: KUSANEC_OKUJSKI_PUT, SILJAKOVINA_II, SILJAKOVINA_III_VETER_STANICA
- linka 6: KUSANEC_OKUJSKI_PUT, VUKOVINA
- linka 7: VUKOVINA
- linka 8: LOMNICA_DOM_ZDRAVLJA, LOMNICA_STEPANSKA_6_OKRETISTE
- linka 9: BRODEC_MLJEKARA, NOVO_CICE_SKOLA
- linka 10: POLJANA_ZELIN
- linka 11: SISACKA_MRACLINSKA, VINOGRADSKA_ULICA_BREZA, VUKOVINA
- linka 12: DUBRANEC_SPOMENIK
- linka 13: VELIKA_MLAKA_NADVOZNJAK
