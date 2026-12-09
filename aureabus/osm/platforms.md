# AureaBus – zastávky z OSM

Generuje build (`osm_platforms.py`) z `osm/osm_dump.json`. Ruční párování: `osm_match.json`.

## Chyby v OSM

- node [1421419721](https://www.openstreetmap.org/node/1421419721) Nova Lipa: `network=hr:Aureabus;hr:Slavonija_Bus` (má být `hr:Aureabus`)
- node [9001873583](https://www.openstreetmap.org/node/9001873583) Stjepana Radića 1 (Vidovci): `network=hr:Aureabus;hr:Slavonija_Bus` (má být `hr:Aureabus`)
- node [14469127873](https://www.openstreetmap.org/node/14469127873) Mihaljevci, Stjepana Radića 26: `network=hr:Aureabus;hr:Slavonija_Bus` (má být `hr:Aureabus`)
- node [14469127874](https://www.openstreetmap.org/node/14469127874) Mihaljevci, Stjepana Radića 34: `network=hr:Aureabus;hr:Slavonija_Bus` (má být `hr:Aureabus`)
- `ref=BUCJE` je na 2 uzlech: [3151342098](https://www.openstreetmap.org/node/3151342098), [14466017873](https://www.openstreetmap.org/node/14466017873) – v GTFS dostanou přípony _A, _B

## Párování zastávek jízdního řádu na relace

| linka | jízdní řád | OSM (ref bez přípony) | zastávky navíc (časy dopočítané) |
|---|---|---|---|
| 1 | 11 spárováno | – | BATINJANI_2, DONJA_OBRIJEZ_2, PREKOPAKRA, TOKANJ_2, VELIKI_BANOVAC_2 |
| 2 | 15 spárováno | LIPIK_CENTAR → `LIPIK`, ANTUNOVAC_I → `ANTUNOVAC_1` | FILIPOVAC_II, PAKRAC_BOLNICA |
| 3 | 7 spárováno | LIPIK_CENTAR → `LIPIK` | BENKOVAC, BIJELA_STIJENA, CAGE, FILIPOVAC_II, PAKRAC_BOLNICA, RADENOVCI, TRNAKOVAC |
| 4 | 8 spárováno | LIPIK_CENTAR → `LIPIK`, DOBROVAC → `DOBROVAC_I` | FILIPOVAC_II, PAKRAC_BOLNICA |
| 5 | 6 spárováno | – | – |
| 6 | 8 spárováno | LIPIK_CENTAR → `LIPIK`, DOBROVAC → `DOBROVAC_I`, LIPIK_BOLNICA → `LIPNIK_BOLNICA` | FILIPOVAC_II, PAKRAC_BOLNICA |
| 7 | 29 spárováno | LIPIK_CENTAR → `LIPIK`, BUCJE_PAKRAC → `BUCJE_A`, POZEGA_SIJACKA_CESTA → `SIJACKA_CESTA` | FILIPOVAC_II, PAKRAC_BOLNICA, PAKRAC_IVANA_GUNDULICA |
| 8 | 13 spárováno | POZEGA_SIJACKA_CESTA → `SIJACKA_CESTA` | BRESTOVAC_II |
| 9 | 15 spárováno | POZEGA_SIJACKA_CESTA → `SIJACKA_CESTA` | – |
| 10 | 9 spárováno | – | – |
| 11 | 14 spárováno | – | – |
| 12 | 14 spárováno | POZEGA_ULICA_PAVLA_RADICA → `POZEGA_PAVLA_RADICA` | – |
| 13 | 15 spárováno | – | – |
| 14 | 10 spárováno | – | – |
| 15 | 19 spárováno | POZEGA_SSC → `SSC`, KUTJEVO_UL_VINKOMIR → `KUTJEVO_VINKOMIR`, POZEGA_BOLNICA → `BOLNICA` | – |
| 15A | 21 spárováno | POZEGA_SSC → `SSC`, KUTJEVO_UL_VINKOMIR → `KUTJEVO_VINKOMIR`, POZEGA_BOLNICA → `BOLNICA` | – |
| 16 | 22 spárováno | POZEGA_SSC → `SSC`, KUTJEVO_UL_VINKOMIR → `KUTJEVO_VINKOMIR`, POZEGA_BOLNICA → `BOLNICA` | – |
| 17 | 28 spárováno | POZEGA_SSC → `SSC`, POZEGA_BOLNICA → `BOLNICA` | – |
| 18 | 5 spárováno | – | – |
| 19 | 6 spárováno | – | – |
| 20 | 10 spárováno | PLETERNICA → `PLETERNICA_II`, PLETERNICA_IVANINDVORSKA_UL → `IVANODVORSKA_ULICA` | – |
| 21 | 11 spárováno | PLETERNICA → `PLETERNICA_II` | – |
| 22 | 13 spárováno | PLETERNICA → `PLETERNICA_II` | – |
| 23 | 14 spárováno | – | – |
| 24 | 18 spárováno | – | – |
| 25 | 28 spárováno | POZEGA_SSC → `SSC`, BUCJE → `BUCJE_B`, POZEGA_BOLNICA → `BOLNICA` | – |
| 26 | 8 spárováno | PLETERNICA → `PLETERNICA_II` | – |
| 27 | 14 spárováno | – | – |
| 28 | 5 spárováno | – | – |
| 29 | 6 spárováno | – | ANTUNOVAC_1 |
| 30 | 7 spárováno | LIPIK_CENTAR → `LIPIK`, DOBROVAC → `DOBROVAC_I` | PAKRAC_BOLNICA |

## Zastávky navíc, které spoj přeskočil (vynechal i spárovanou zastávku mezi nimi)

- linka 1: BATINJANI → MALI_BANOVAC, nevložené: TOKANJ_2
- linka 1: GORNJA_OBRIJEZ → BATINJANI, nevložené: BATINJANI_2, TOKANJ_2
- linka 1: MALI_BANOVAC → BATINJANI, nevložené: TOKANJ_2
- linka 2: ANTUNOVAC_1 → MARINO_SELO, nevložené: ANTUNOVAC_III
- linka 2: MARINO_SELO → ANTUNOVAC_1, nevložené: ANTUNOVAC_III

## Označník vybraný bez silnice

Označník pro směr se vybírá podle strany silnice, na které stojí (nejbližší silnice do 40 m). U těchto zastávek to nešlo (silnice chybí, oba označníky na stejné straně, křižovatka), takže rozhodla přípona _TAM/_ZPET podle ostatních zastávek linky nebo poloha dvojice.

- linka 5: PAKRAC_I
- linka 12: KANTROVCI_R
- linka 14: KAPTOL
- linka 15: KUTJEVO_GROBLJE
- linka 20: BUK
- linka 26: RATKOVICA
